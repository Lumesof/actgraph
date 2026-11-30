"""Hermetic tests for the rebuilt `StandaloneOperatorTestDriver`.

**Only Docker is faked.** Everything the driver does that is not `docker run` is
done for real here: a real `InProcessOperatorSidecar` binding a real Unix socket,
a real `FileBackedOpNetProxy` loaded from a real ingress file, a real
`SimpleOperatorSidecar` served over real gRPC, and -- in place of the container
-- the *same* `EvenOddSyncSorterOperator` class the operator image runs,
connected over that same socket. Every ack hop is the production one; what the
fake stands in for is the daemon, and it stands in for the bind mount by
translating the container-side socket path through the run spec's own `binds`.

That is deliberate and it is what makes the suite worth running. A fake that
merely recorded `docker run` would prove the driver calls Docker; this proves a
message put in an ingress file reaches an operator through the socket the driver
rendered, and that its ack comes back through the in-process sink to the
driver's own completion rule.

What no fake can show is on the other side of the line and lives in
`standalone_operator_driver_docker_test`: the directory and socket modes a real
kernel produces, `--group-add` against a real container's supplementary groups,
and an exit code read off a real daemon.
"""

from __future__ import annotations

import asyncio
import importlib.util
import logging
import os
import shutil
import stat
import tempfile
import unittest
from pathlib import Path
from typing import Mapping, Optional, Sequence

from google.protobuf.any_pb2 import Any as AnyMessage

from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    ContainerRunSpec,
    DockerApiError,
    DockerApiTimeoutError,
    ObservedContainer,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_failure import (
    DockerFailureDetails,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    EXPECTED_OPNET_MOUNT_PATH,
    INSTANCE_DIR_MODE,
    INSTANCE_DIR_MODE_WORLD_WRITABLE,
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    FakeDockerApi,
)
from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.operator.tests.even_odd_sync_sorter_operator import (
    EvenOddSyncSorterOperator,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.test_utils.in_process_operator_sidecar import (
    WORLD_WRITABLE_SOCKET_MODE,
)
from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
    _decodeDelimitedDeliverRequests,
    _encodeDelimitedMessage,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_test_driver import (
    EgressVerifier,
    IngressGenerator,
    StandaloneOperatorTestDriver,
    _AckEvent,
)

_TYPE_URL = even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name
_IMAGE = "localhost/lumeflow-even-odd-sync-sorter:latest"


def _buildPort(*, portName: str, portType: int) -> opnet_types_pb2.OpNetPort:
    return opnet_types_pb2.OpNetPort(
        port_name=portName,
        port_type=portType,
        payload_type=opnet_types_pb2.OpNetPayloadType(
            type_url=_TYPE_URL,
            serialization_format=opnet_types_pb2.OpNetPayloadType.SerializationFormat.PROTO,
        ),
    )


class _ParityIngressGenerator(IngressGenerator):
    def __init__(self, numbers: Sequence[int]) -> None:
        self._numbers = list(numbers)

    def generate(self, *, writableFilePath: Path) -> Sequence[tuple[str, str]]:
        payloadBytes = bytearray()
        expected: list[tuple[str, str]] = []
        for number in self._numbers:
            packed = AnyMessage()
            packed.Pack(even_odd_operator_pb2.NumberMessage(number=number))
            messageId = f"msg-{number}"
            deliver = operator_pb2.DeliverRequest(port="input", message_id=messageId)
            deliver.payload.CopyFrom(packed)
            payloadBytes.extend(_encodeDelimitedMessage(deliver.SerializeToString()))
            expected.append((messageId, "ack"))
        writableFilePath.write_bytes(bytes(payloadBytes))
        return expected


class _ParityEgressVerifier(EgressVerifier):
    def __init__(self, *, portName: str, expectedNumbers: Sequence[int]) -> None:
        self._portName = portName
        self._expectedNumbers = list(expectedNumbers)
        #: What the verifier last read out of the egress file. Recorded because
        #: the egress files live in a temp directory the driver deletes, and a
        #: round-trip test that only asserted "async_run returned" would be
        #: asserting the completion rule rather than the routing.
        self.observedNumbers: list[int] = []

    def verify(self, *, readableFilePath: Path) -> None:
        payload = readableFilePath.read_bytes() if readableFilePath.exists() else b""
        if len(payload) == 0:
            raise AssertionError(f"waiting for data on port={self._portName}")
        deliveries = _decodeDelimitedDeliverRequests(
            payload=payload,
            filePath=str(readableFilePath),
            portName=self._portName,
        )
        numbers: list[int] = []
        for delivery in deliveries:
            numberMessage = even_odd_operator_pb2.NumberMessage()
            if not delivery.payload.Unpack(numberMessage):
                raise RuntimeError(f"could not unpack port={delivery.port}")
            numbers.append(numberMessage.number)
        self.observedNumbers = list(numbers)
        if numbers != self._expectedNumbers:
            raise AssertionError(
                f"port={self._portName} expected={self._expectedNumbers} actual={numbers}"
            )


class _OperatorRunningDockerApi:
    """A `FakeDockerApi` whose `startContainer` runs the real operator here.

    The stand-in for the container, and for the bind mount that is the only
    thing crossing into it. On start it reads the run spec the driver actually
    rendered -- `binds` and the `--sidecar-uri` token in `command` -- translates
    the container-side socket path back to the host path through that mount, and
    connects a real `EvenOddSyncSorterOperator` to it. If the driver rendered the
    wrong mount, the wrong socket name or the wrong uri, no operator connects and
    the run times out; there is no path by which this passes on a spec the
    container could not have used.

    Composition rather than subclassing `FakeDockerApi`: every delegated method
    is written out, so this class cannot silently acquire a behaviour the fake
    grows later, and the two additions -- running the operator, and probing the
    sidecar socket at stop time -- are visible in one place.
    """

    def __init__(
        self,
        *,
        delegate: FakeDockerApi,
        runOperator: bool = True,
        exitImmediatelyWithCode: Optional[int] = None,
    ) -> None:
        self._delegate = delegate
        self._runOperator = runOperator
        self._exitImmediatelyWithCode = exitImmediatelyWithCode
        self._operatorsByContainerId: dict[str, Operator] = {}
        self._nameByContainerId: dict[str, str] = {}
        #: Whether the sidecar's socket was still bound when the container was
        #: told to stop. `True` is the container-then-sidecar ordering; `False`
        #: means the sidecar was closed first and the socket unlinked under a
        #: container that was still running.
        self.sidecarSocketAliveAtStop: list[bool] = []
        self.observedRunSpecs: list[ContainerRunSpec] = []
        self.resolvedHostSocketPaths: list[str] = []
        #: The socket's and the instance directory's permission bits, sampled at
        #: the instant the container is started -- the only instant they exist.
        #: A fake cannot prove what those modes *mean* (its operator runs in this
        #: process as this uid and would open the socket whatever the mode); it
        #: can prove they are what the driver claims, which is what keeps the
        #: world-writable fallback from silently going inert again.
        self.socketModesAtStart: list[int] = []
        self.instanceDirModesAtStart: list[int] = []

    # ------------------------------------------------------------- inspection

    def getOperations(self) -> list[str]:
        return self._delegate.getOperations()

    def getCalls(self) -> list[tuple[str, str]]:
        return list(self._delegate.calls)

    # ---------------------------------------------------------------- helpers

    @staticmethod
    def _resolveHostSocketPath(spec: ContainerRunSpec) -> str:
        """The host path of the socket the container was pointed at.

        Exactly the translation the Docker daemon performs for a bind mount, and
        nothing more: find the `--sidecar-uri` the driver rendered into `command`,
        find the mount whose container path is a prefix of it, and rebase.
        """
        sidecarUri = ""
        for token in spec.command:
            if token.startswith("--sidecar-uri="):
                sidecarUri = token.split("=", 1)[1]
        if not sidecarUri:
            raise AssertionError(
                f"the rendered command carries no --sidecar-uri: {list(spec.command)}"
            )
        containerSocketPath = sidecarUri.replace("unix://", "", 1)
        for hostPath, containerPath in spec.binds.items():
            prefix = containerPath.rstrip("/") + "/"
            if containerSocketPath.startswith(prefix):
                return os.path.join(hostPath, containerSocketPath[len(prefix):])
        raise AssertionError(
            f"no bind mount publishes {containerSocketPath}: binds={dict(spec.binds)}"
        )

    # -------------------------------------------------------------- DockerApi

    async def async_imageExists(self, *, image: str) -> bool:
        return await self._delegate.async_imageExists(image=image)

    async def async_pullImage(self, *, image: str) -> None:
        await self._delegate.async_pullImage(image=image)

    async def async_createContainer(self, *, spec: ContainerRunSpec) -> str:
        containerId = await self._delegate.async_createContainer(spec=spec)
        self.observedRunSpecs.append(spec)
        self._nameByContainerId[containerId] = spec.name
        return containerId

    async def async_startContainer(self, *, containerId: str) -> None:
        await self._delegate.async_startContainer(containerId=containerId)
        spec = self._delegate.containersByName[self._nameByContainerId[containerId]].spec
        hostSocketPath = self._resolveHostSocketPath(spec)
        self.resolvedHostSocketPaths.append(hostSocketPath)
        self.socketModesAtStart.append(
            stat.S_IMODE(os.stat(hostSocketPath).st_mode) & 0o777
        )
        self.instanceDirModesAtStart.append(
            stat.S_IMODE(os.stat(os.path.dirname(hostSocketPath)).st_mode) & 0o777
        )
        if self._exitImmediatelyWithCode is not None:
            self._delegate.setContainerState(
                spec.name,
                status="exited",
                running=False,
                exitCode=self._exitImmediatelyWithCode,
            )
            return
        if not self._runOperator:
            return
        operator = EvenOddSyncSorterOperator()
        await operator.async_connect(f"unix://{hostSocketPath}")
        self._operatorsByContainerId[containerId] = operator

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
        for hostSocketPath in self.resolvedHostSocketPaths:
            try:
                mode = os.lstat(hostSocketPath).st_mode
            except OSError:
                self.sidecarSocketAliveAtStop.append(False)
            else:
                self.sidecarSocketAliveAtStop.append(bool(stat.S_ISSOCK(mode)))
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
        # A real follower writes; the driver's dump path and its
        # retain-the-evidence rule both key off this file's size, so a fake that
        # never created it would leave both unexercised.
        with open(logPath, "a", encoding="utf-8") as logFile:
            logFile.write(f"operator container {containerId} started\n")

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
        await self._delegate.async_close()


class StandaloneOperatorDriverTests(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        # `/tmp` and never `TEST_TMPDIR`: the instance directory is what the
        # Docker daemon bind-mounts, and a Unix socket path is capped near 108
        # bytes, which Bazel's TMPDIR alone can exhaust.
        self._instanceRoot = tempfile.mkdtemp(prefix="sotd_")
        self.addCleanup(shutil.rmtree, self._instanceRoot, True)

    # ---------------------------------------------------------------- fixture

    def _buildDriver(
        self,
        *,
        api: Optional[object] = None,
        numbers: Sequence[int] = (2, 7, 4),
        timeoutSeconds: float = 60.0,
        instanceRoot: str = "",
        config: Optional[LocalExecutorConfig] = None,
    ) -> StandaloneOperatorTestDriver:
        driver = StandaloneOperatorTestDriver(
            operatorDockerImage=_IMAGE,
            operatorName="even-odd-sync-sorter",
            opnetNodeId="even-odd-sorter-node",
            timeoutSeconds=timeoutSeconds,
            statusPollSeconds=0.1,
            logDumpSeconds=0.1,
            instanceRoot=instanceRoot or self._instanceRoot,
            config=config,
            dockerApi=api,
        )
        driver.addIngressGenerator(
            port=_buildPort(
                portName="input",
                portType=opnet_types_pb2.OpNetPort.PortType.INGRESS,
            ),
            generator=_ParityIngressGenerator(numbers),
        )
        driver.addEgressVerifier(
            port=_buildPort(
                portName="even_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ParityEgressVerifier(
                portName="even_out",
                expectedNumbers=[number for number in numbers if number % 2 == 0],
            ),
        )
        driver.addEgressVerifier(
            port=_buildPort(
                portName="odd_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ParityEgressVerifier(
                portName="odd_out",
                expectedNumbers=[number for number in numbers if number % 2 == 1],
            ),
        )
        return driver

    def _buildApi(self, **overrides) -> _OperatorRunningDockerApi:
        delegate = FakeDockerApi(locallyPresentImages={_IMAGE})
        return _OperatorRunningDockerApi(delegate=delegate, **overrides)

    def _makeSetgidInstanceRoot(self) -> tuple[str, int]:
        """An instance root owned by a group that is *not* `os.getgid()`.

        The case requirement 5 exists for, and the one a plain `mkdtemp` cannot
        express: the kernel takes a new file's gid from its directory when the
        directory is setgid, so the driver's socket comes out owned by a group
        this process's `os.getgid()` never names. Every bail-out skips with a
        reason, because a silent pass here is indistinguishable from the
        assertion holding.
        """
        candidateGids = [gid for gid in os.getgroups() if gid != os.getgid()]
        if not candidateGids:
            self.skipTest(
                "this runner has no supplementary group other than "
                f"os.getgid()={os.getgid()} (groups={os.getgroups()}), so a "
                "setgid directory owned by a different group cannot be created"
            )
        otherGid = candidateGids[0]
        directory = tempfile.mkdtemp(prefix="sotdsg_")
        self.addCleanup(shutil.rmtree, directory, True)
        try:
            os.chown(directory, -1, otherGid)
            os.chmod(directory, 0o2770)
        except OSError as exc:
            self.skipTest(
                f"cannot create a setgid directory owned by gid={otherGid} here: "
                f"{type(exc).__name__}: {exc}"
            )
        if not os.stat(directory).st_mode & stat.S_ISGID:
            self.skipTest(
                f"the setgid bit did not stick on {directory}: this filesystem or "
                "mount option does not support setgid directories, so the case "
                "cannot be exercised on this runner"
            )
        return directory, otherGid

    # ------------------------------------------------------------- round trip

    async def test_theDriverRoutesEveryMessageAndCollectsEveryAck(self) -> None:
        api = self._buildApi()
        driver = self._buildDriver(api=api)

        await driver.async_run()

        operations = api.getOperations()
        self.assertIn("create_container", operations)
        self.assertIn("start_container", operations)
        self.assertEqual(operations.count("create_container"), 1)
        # Every hop was real: the numbers below travelled from an ingress file
        # through the in-process proxy, over a Unix socket, into the operator's
        # handler, back out through `async_emit`, into the egress files, and the
        # three acks came back through the in-process sink. `async_run` returning
        # is the completion rule agreeing; these are the payloads it agreed about.
        self.assertEqual(
            driver._egressByName["even_out"].verifier.observedNumbers, [2, 4]
        )
        self.assertEqual(driver._egressByName["odd_out"].verifier.observedNumbers, [7])

    async def test_onlyTheInstanceDirectoryCrossesIntoTheContainer(self) -> None:
        api = self._buildApi()
        driver = self._buildDriver(api=api)
        await driver.async_run()

        spec = api.observedRunSpecs[0]
        self.assertEqual(len(spec.binds), 1)
        hostDir, containerDir = next(iter(spec.binds.items()))
        self.assertEqual(containerDir, EXPECTED_OPNET_MOUNT_PATH)
        self.assertTrue(hostDir.startswith(self._instanceRoot), hostDir)
        # The ingress and egress files are in a different tree entirely and are
        # not mounted: they were never a transport.
        self.assertNotIn("ingress", hostDir)
        self.assertEqual(
            api.resolvedHostSocketPaths[0],
            os.path.join(hostDir, "sidecar.sock"),
        )

    async def test_theOperatorConnectFlagsReachTheContainerEnvironment(self) -> None:
        api = self._buildApi()
        driver = StandaloneOperatorTestDriver(
            operatorDockerImage=_IMAGE,
            operatorName="even-odd-sync-sorter",
            opnetNodeId="node",
            timeoutSeconds=60.0,
            statusPollSeconds=0.1,
            operatorConnectMaxAttempts=11,
            operatorConnectBackoffMs=13,
            instanceRoot=self._instanceRoot,
            dockerApi=api,
        )
        driver.addIngressGenerator(
            port=_buildPort(
                portName="input",
                portType=opnet_types_pb2.OpNetPort.PortType.INGRESS,
            ),
            generator=_ParityIngressGenerator([]),
        )
        await driver.async_run()

        env = dict(api.observedRunSpecs[0].env)
        self.assertEqual(env["LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS"], "11")
        self.assertEqual(env["LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS"], "13")

    # ------------------------------------------------------- the gid contract

    async def test_theRenderedGroupAddComesFromTheBoundSocketNotThisProcess(
        self,
    ) -> None:
        """Requirement 5, driven through the kernel rather than asserted.

        The instance root is a real setgid directory owned by a real
        supplementary group, so the socket the driver binds is genuinely owned by
        a gid that is not `os.getgid()`. A driver that rendered `os.getgid()`
        would add a group with no access to a 0660 socket, and the operator would
        fail `connect()` with EACCES inside the container. Nothing in the type
        system distinguishes the two integers; this is what does.
        """
        setgidRoot, otherGid = self._makeSetgidInstanceRoot()
        api = self._buildApi()
        driver = self._buildDriver(api=api, instanceRoot=setgidRoot)

        await driver.async_run()

        spec = api.observedRunSpecs[0]
        instanceDir = next(iter(spec.binds.keys()))
        self.assertTrue(instanceDir.startswith(setgidRoot), instanceDir)
        self.assertEqual(tuple(spec.groupAdd), (str(otherGid),))
        self.assertNotEqual(tuple(spec.groupAdd), (str(os.getgid()),))

    async def test_theInstanceDirectoryKeepsAnInheritedSetgidBit(self) -> None:
        """Why the assertion above is reachable at all.

        `chmod 0750` clears the setgid bit a new directory inherits from a setgid
        parent, and a driver that cleared it would make every socket underneath
        take *this process's* gid -- which would leave the gid rule true by
        accident and untestable on purpose. The mode's rwx bits are still exactly
        the local executor's.
        """
        setgidRoot, otherGid = self._makeSetgidInstanceRoot()
        api = self._buildApi()
        driver = self._buildDriver(api=api, instanceRoot=setgidRoot)
        await driver.async_run()

        instanceDir = next(iter(api.observedRunSpecs[0].binds.keys()))
        mode = os.stat(instanceDir).st_mode
        self.assertEqual(stat.S_IMODE(mode) & 0o777, INSTANCE_DIR_MODE)
        self.assertTrue(stat.S_IMODE(mode) & stat.S_ISGID)
        self.assertEqual(os.stat(instanceDir).st_gid, otherGid)

    async def test_theDefaultBindsAZeroSixSixZeroSocketInAZeroSevenFiveZeroDir(
        self,
    ) -> None:
        """The two modes, sampled while the container is up.

        Hermetic and therefore only half the claim: this pins that the modes are
        what the driver says they are. Whether a foreign uid can *use* them is
        `standalone_operator_driver_docker_test`, because the operator here runs
        in this process as this uid and would open the socket at any mode.
        """
        api = self._buildApi()
        driver = self._buildDriver(api=api)
        await driver.async_run()

        self.assertEqual(api.socketModesAtStart, [0o660])
        self.assertEqual(api.instanceDirModesAtStart, [INSTANCE_DIR_MODE])

    async def test_theWorldWritableFallbackWidensTheSocketAndDropsGroupAdd(
        self,
    ) -> None:
        """All three halves of the fallback, not just the one that is free.

        Dropping `--group-add` and widening the *directory* are what the
        renderer and the directory setup do. Widening the **socket** is the one
        that has to be threaded into the bind, and without it the fallback is
        inert: a `0777` directory holding a `0660` socket still denies
        `connect()` to every uid that is neither the owner nor in the owning
        group -- which is every operator image that declares its own `USER`.
        `LocalExecutor._applySocketPermissions` carries the same widening.
        """
        api = self._buildApi()
        driver = self._buildDriver(
            api=api,
            config=LocalExecutorConfig(
                instanceRoot=self._instanceRoot,
                worldWritableSocketDir=True,
            ),
        )
        await driver.async_run()

        self.assertEqual(tuple(api.observedRunSpecs[0].groupAdd), ())
        self.assertEqual(api.instanceDirModesAtStart, [INSTANCE_DIR_MODE_WORLD_WRITABLE])
        self.assertEqual(api.socketModesAtStart, [WORLD_WRITABLE_SOCKET_MODE])
        # The bit that actually decides it for a foreign uid.
        self.assertEqual(api.socketModesAtStart[0] & 0o006, 0o006)

    # ---------------------------------------------------------------- imaging

    async def test_aLocallyPresentImageIsNotPulled(self) -> None:
        """The reason `async_imageExists` was added one PR below this one.

        A Bazel `oci_load` tag is on the daemon and in no registry, so an
        unconditional pull fails every single time on the driver's ordinary
        input.
        """
        api = self._buildApi()
        # No registry serves it: a pull here would fail outright.
        api._delegate.availableImages = set()
        driver = self._buildDriver(api=api)

        await driver.async_run()

        operations = api.getOperations()
        self.assertIn("image_exists", operations)
        self.assertNotIn("pull_image", operations)
        self.assertLess(
            operations.index("image_exists"),
            operations.index("create_container"),
        )

    async def test_anAbsentImageIsPulledBeforeTheContainerIsCreated(self) -> None:
        api = self._buildApi()
        api._delegate.locallyPresentImages = set()
        api._delegate.availableImages = {_IMAGE}
        driver = self._buildDriver(api=api)

        await driver.async_run()

        operations = api.getOperations()
        self.assertLess(operations.index("image_exists"), operations.index("pull_image"))
        self.assertLess(operations.index("pull_image"), operations.index("create_container"))

    async def test_anUndeterminableImageCheckRaisesRatherThanPulling(self) -> None:
        """The third outcome, kept distinct from `False`.

        A daemon that could not be asked must not be read as "the image is
        absent": the pull would fail for the same underlying reason and the
        original cause would reach the caller disguised as a registry error.
        """
        api = self._buildApi()
        api._delegate.failNext(
            "image_exists",
            DockerApiError(
                DockerFailureDetails(
                    phase="image_exists",
                    category="unknown",
                    retryable=False,
                    message="Cannot connect to the Docker daemon at unix:///var/run/docker.sock",
                )
            ),
        )
        driver = self._buildDriver(api=api)

        with self.assertRaises(DockerApiError) as caught:
            await driver.async_run()

        self.assertIn("Cannot connect to the Docker daemon", str(caught.exception))
        self.assertNotIn("pull_image", api.getOperations())
        self.assertNotIn("create_container", api.getOperations())

    # ------------------------------------------------------------ launch retry

    async def test_aDockerTimeoutIsNotRetried(self) -> None:
        """A create the daemon never answered ends the launch on the first try.

        One-shot injection: a driver that retried the timeout would succeed on
        its second create and `async_run` would return, so this fails both on
        the missing raise and on the create count.
        """
        api = self._buildApi()
        api._delegate.failNext(
            "create_container",
            DockerApiTimeoutError(operation="create_container", timeoutSeconds=180.0),
        )
        driver = self._buildDriver(api=api)

        with self.assertRaises(RuntimeError) as caught:
            await driver.async_run()

        message = str(caught.exception)
        self.assertIn("create_container timed out after 180.0s", message)
        self.assertIn("the Docker daemon did not answer", message)
        self.assertIsInstance(caught.exception.__cause__, DockerApiTimeoutError)
        self.assertEqual(api.getOperations().count("create_container"), 1)

    async def test_aDockerApiErrorIsRetried(self) -> None:
        """A classified Docker failure keeps its retries; only timeouts lost them."""
        api = self._buildApi()
        api._delegate.failNext(
            "create_container",
            DockerApiError(
                DockerFailureDetails(
                    phase="create_container",
                    category="unknown",
                    retryable=True,
                    message="Error response from daemon: transient failure",
                )
            ),
        )
        driver = self._buildDriver(api=api)

        await driver.async_run()

        self.assertEqual(api.getOperations().count("create_container"), 2)
        self.assertEqual(
            driver._egressByName["even_out"].verifier.observedNumbers, [2, 4]
        )

    # ------------------------------------------------------- lazy construction

    def test_constructingTheDriverBuildsNoDockerClient(self) -> None:
        """Requirement 3, checked against a runtime with no Docker wheel at all.

        This test target carries no `pip_install`, so `docker` is genuinely not
        importable here -- which is the whole point. Constructing the driver, and
        everything it validates, works anyway; the first Docker *operation* is
        where the missing wheel surfaces. A driver that built its adapter in
        `__init__` would raise on the constructor line below instead.

        The absence is asserted rather than assumed: a target that quietly gained
        the wheel would otherwise turn this into a test that cannot fail.
        """
        self.assertIsNone(
            importlib.util.find_spec("docker"),
            "this target must not carry the docker wheel, or the lazy-construction "
            "claim below is unfalsifiable here",
        )
        driver = self._buildDriver()
        with self.assertRaises(RuntimeError) as caught:
            driver._requireDockerApi()
        self.assertIn("docker package is required", str(caught.exception))

    # -------------------------------------------------------------- diagnosis

    async def test_anOperatorThatNeverConnectsIsDiagnosedWithTheSocketGid(self) -> None:
        """Requirement 6: what `OperatorStatusTracker` buys over a bare timeout."""
        api = self._buildApi(runOperator=False)
        driver = self._buildDriver(api=api, timeoutSeconds=1.0)

        with self.assertRaises(TimeoutError) as caught:
            await driver.async_run()

        message = str(caught.exception)
        self.assertIn("The operator NEVER reached the sidecar", message)
        self.assertIn("operator_status=NOT_STARTED", message)
        self.assertIn(f"gid={os.getgid()}", message)
        self.assertIn("mode 0660", message)
        self.assertIn("worldWritableSocketDir=True", message)
        self.assertIn("EACCES", message)
        self.assertIn(EXPECTED_OPNET_MOUNT_PATH, message)

    async def test_theDiagnosticDoesNotRecommendAFallbackAlreadyInForce(
        self,
    ) -> None:
        """The remedy is derived from the socket's settled mode, not the request.

        A reader who already set `worldWritableSocketDir=True` must not be told
        to set it, and -- more importantly -- must be told when it did not take.
        """
        api = self._buildApi(runOperator=False)
        driver = self._buildDriver(
            api=api,
            timeoutSeconds=1.0,
            config=LocalExecutorConfig(
                instanceRoot=self._instanceRoot,
                worldWritableSocketDir=True,
            ),
        )

        with self.assertRaises(TimeoutError) as caught:
            await driver.async_run()

        message = str(caught.exception)
        self.assertIn("mode 0666", message)
        self.assertIn("The world-writable fallback is ON and it took", message)
        self.assertNotIn("the fallback is LocalExecutorConfig", message)
        self.assertNotIn("EACCES", message)

    async def test_anOperatorThatConnectedIsNotDiagnosedAsAPermissionProblem(
        self,
    ) -> None:
        """The other half of the same diagnostic, and the reason it is worth
        having: a run where the operator did connect must not send the reader
        hunting for a gid mismatch that is not there."""
        api = self._buildApi()
        # The operator connects and routes, but a verifier that can never pass
        # keeps the completion rule from returning.
        driver = self._buildDriver(api=api, timeoutSeconds=2.0)
        driver.addEgressVerifier(
            port=_buildPort(
                portName="even_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ParityEgressVerifier(
                portName="even_out",
                expectedNumbers=[999],
            ),
        )

        with self.assertRaises(TimeoutError) as caught:
            await driver.async_run()

        message = str(caught.exception)
        self.assertIn("The operator DID reach the sidecar", message)
        self.assertIn("operator_status=RUNNING", message)
        self.assertNotIn("EACCES", message)

    async def test_aContainerThatExitsEarlyIsReportedWithItsExitCode(self) -> None:
        api = self._buildApi(exitImmediatelyWithCode=7)
        driver = self._buildDriver(api=api, timeoutSeconds=30.0)

        with self.assertRaises(RuntimeError) as caught:
            await driver.async_run()

        message = str(caught.exception)
        self.assertIn("Operator container exited before checks passed", message)
        self.assertIn("exit_code=7", message)
        self.assertNotIsInstance(caught.exception, TimeoutError)

    # --------------------------------------------------------------- teardown

    async def test_theContainerIsTornDownBeforeTheSidecar(self) -> None:
        """Requirement 7, observed through the socket rather than through a flag.

        The fake probes the socket's inode at the moment it is told to stop. The
        container-then-sidecar ordering leaves a live socket there; closing the
        sidecar first unlinks it, so an inverted teardown would be stopping a
        container whose transport had already been pulled out from under it --
        exactly what cuts off an in-flight ack.
        """
        api = self._buildApi()
        driver = self._buildDriver(api=api)

        await driver.async_run()

        self.assertEqual(api.sidecarSocketAliveAtStop, [True])
        # And the socket really is gone afterwards, so the probe above was not
        # measuring a path that never had a socket at all.
        self.assertFalse(os.path.exists(api.resolvedHostSocketPaths[0]))

    async def test_theContainerIsRemovedOnlyAfterItsExitCodeWasRead(self) -> None:
        api = self._buildApi()
        driver = self._buildDriver(api=api)
        await driver.async_run()

        operations = api.getOperations()
        stopIndex = operations.index("stop_container")
        removeIndex = operations.index("remove_container")
        inspectIndices = [
            index for index, operation in enumerate(operations) if operation == "inspect_container"
        ]
        self.assertTrue(any(stopIndex < index < removeIndex for index in inspectIndices))
        self.assertLess(operations.index("drain_container_logs"), removeIndex)

    async def test_theDriverClosesTheClientItBuiltButNotAnInjectedOne(self) -> None:
        api = self._buildApi()
        driver = self._buildDriver(api=api)
        await driver.async_run()
        # An injected api belongs to its injector: closing it would break a
        # caller that shares one client across runs.
        self.assertNotIn("close", api.getOperations())

    async def test_aRunWithNothingConfiguredIsRefused(self) -> None:
        driver = StandaloneOperatorTestDriver(
            operatorDockerImage=_IMAGE,
            operatorName="op",
            opnetNodeId="node",
        )
        with self.assertRaises(RuntimeError) as caught:
            await driver.async_run()
        self.assertEqual(
            str(caught.exception),
            "No ingress generators or egress verifiers were configured.",
        )

    # ----------------------------------------------- the ack-report contract

    def _drain(self, events: Sequence[_AckEvent], expected: dict) -> dict:
        queue: asyncio.Queue[_AckEvent] = asyncio.Queue()
        for event in events:
            queue.put_nowait(event)
        observed: dict[tuple[str, str], str] = {}
        driver = StandaloneOperatorTestDriver(
            operatorDockerImage=_IMAGE,
            operatorName="op",
            opnetNodeId="node",
        )
        driver._drainAckReports(
            ackReportQueue=queue,
            expectedAckByMessage=expected,
            observedAckByMessage=observed,
        )
        return observed

    def test_anUnexpectedAckReportKeepsItsExactMessage(self) -> None:
        with self.assertRaises(RuntimeError) as caught:
            self._drain([_AckEvent(port="input", messageId="m1", status="ack")], {})
        self.assertEqual(
            str(caught.exception),
            "Received unexpected ack report port=input message_id=m1 status=ack",
        )

    def test_conflictingAckReportsKeepTheirExactMessage(self) -> None:
        with self.assertRaises(RuntimeError) as caught:
            self._drain(
                [
                    _AckEvent(port="input", messageId="m1", status="ack"),
                    _AckEvent(port="input", messageId="m1", status="nack"),
                ],
                {("input", "m1"): "ack"},
            )
        self.assertEqual(
            str(caught.exception),
            "Received conflicting ack reports port=input message_id=m1 statuses=ack,nack",
        )

    def test_anAckStatusMismatchKeepsItsExactMessage(self) -> None:
        with self.assertRaises(RuntimeError) as caught:
            self._drain(
                [_AckEvent(port="input", messageId="m1", status="nack")],
                {("input", "m1"): "ack"},
            )
        self.assertEqual(
            str(caught.exception),
            "Ack status mismatch port=input message_id=m1 expected=ack actual=nack",
        )

    def test_matchingAckReportsAreRecorded(self) -> None:
        observed = self._drain(
            [_AckEvent(port="input", messageId="m1", status="ack")],
            {("input", "m1"): "ack"},
        )
        self.assertEqual(observed, {("input", "m1"): "ack"})


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
