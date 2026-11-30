"""Requires a real Docker daemon. `bazel test --test_tag_filters=docker`.

The claims `standalone_operator_driver_test` cannot make, because a fake making
them would be verifying its own assumptions:

1. the instance directory is `0750` and the socket inside it is `0660` -- modes
   produced by a real kernel through a real umask, not asserted from the
   arguments that were passed to `chmod` and `bind`;
2. the gid rendered into `docker run --group-add` is the gid that owns that
   socket, and it is on the *running container's* `HostConfig.GroupAdd`;
3. no uid is forced: `ContainerRunSpec` has no `user` field and the driver never
   passes `--user`, so the container runs as whatever the operator image
   declares -- and reaches the socket anyway, by supplementary group alone. That
   is the local analogue of a Pod's `fsGroup`, and getting it wrong means an
   image that works in one place and fails in the other;
4. an operator that exits leaves a readable exit code, because `ContainerRunSpec`
   has no `autoRemove` and the driver inspects between stopping and removing. A
   container that removed itself would 404 that inspect instead;
5. the `worldWritableSocketDir` fallback actually works. It has to widen the
   **socket** and not merely the directory, and this is the only place that can
   tell: the fake's operator runs in the driver's own process as the driver's own
   uid, so it opens a `0660` socket whichever mode is set. Here the operator is a
   foreign uid in a container with **no** `--group-add` at all, so `other` is the
   only permission bit left that can let it through.

Points 1-3 are sampled from inside an `EgressVerifier`, which the driver calls
on its own polling loop *while the container is running*. That is the only
moment they exist: after the run the socket is unlinked and the container is
gone. The verifier's parity check is unchanged and still has to pass, so the
probe cannot make a broken run look healthy -- and the fact that it passes is
itself the proof that the operator connected through the bind-mounted socket.

The operator image is the repo's own `even_odd_sync_sorter`, loaded from Bazel
with `oci_load` -- which is exactly the input `async_imageExists` exists for: it
is on the local daemon and **no registry serves it**, so a driver that pulled
unconditionally would fail here every time.

Marked `manual`: it needs a daemon, the loaded image, and a machine whose Docker
shares the host's group namespace.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Sequence

from google.protobuf.any_pb2 import Any as AnyMessage
from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    EXPECTED_OPNET_MOUNT_PATH,
    INSTANCE_DIR_MODE_WORLD_WRITABLE,
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
    _decodeDelimitedDeliverRequests,
    _encodeDelimitedMessage,
)
from lumecode.actgraph.runtime.v1.test_utils.test_registry import loadImageForThisRun, removeRunImages
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_test_driver import (
    EgressVerifier,
    IngressGenerator,
    StandaloneOperatorTestDriver,
)

# The loader's image repository. The image is loaded under a tag unique to the
# run (`loadImageForThisRun`), never the loader's fixed `:latest`, which the CI
# slots sharing one Docker daemon would move and remove under each other.
_IMAGE_REPOSITORY = "localhost/lumeflow-even-odd-sync-sorter"
_TYPE_URL = even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name
_SORTER_LOAD_RUNFILES_PATHS = (
    "_main/lumecode/actgraph/runtime/v1/operator/even_odd_sync_sorter_operator_test_load.sh",
    "_main/lumecode/actgraph/runtime/v1/operator/even_odd_sync_sorter_operator_test_load/load.sh",
    "lumecode/actgraph/runtime/v1/operator/even_odd_sync_sorter_operator_test_load.sh",
    "lumecode/actgraph/runtime/v1/operator/even_odd_sync_sorter_operator_test_load/load.sh",
)



def _resolveRunfilePath(candidates: Sequence[str]) -> str:
    runfiles = Runfiles.Create()
    checked: list[str] = []
    for runfilePath in candidates:
        if runfiles is not None:
            resolved = runfiles.Rlocation(runfilePath) or ""
            if resolved:
                checked.append(resolved)
        checked.append(runfilePath)
    for candidate in checked:
        if os.path.isfile(candidate):
            return candidate
    raise RuntimeError(f"runfile not found: checked={checked}")


def _runCommand(argv: Sequence[str], *, timeoutSeconds: float = 240.0) -> str:
    result = subprocess.run(
        list(argv),
        check=False,
        capture_output=True,
        text=True,
        timeout=timeoutSeconds,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"command failed exit={result.returncode} argv={list(argv)} "
            f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
        )
    return result.stdout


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


class _LivePermissionProbe:
    """One sample of the permission model, taken while the container is up."""

    def __init__(self, *, instanceRoot: str) -> None:
        self._instanceRoot = instanceRoot
        self.instanceDirModes: list[int] = []
        self.socketModes: list[int] = []
        self.socketGids: list[int] = []
        self.groupAdds: list[list[str]] = []
        self.containerUsers: list[str] = []
        self.containerNames: list[str] = []
        #: (source, destination) for every bind mount on the running container.
        self.mounts: list[list[tuple[str, str]]] = []

    def sample(self) -> None:
        entries = [
            entry
            for entry in os.listdir(self._instanceRoot)
            if os.path.isdir(os.path.join(self._instanceRoot, entry))
        ]
        if len(entries) != 1:
            return
        containerName = entries[0]
        instanceDir = os.path.join(self._instanceRoot, containerName)
        socketPath = os.path.join(instanceDir, "sidecar.sock")
        if not os.path.exists(socketPath):
            return
        self.containerNames.append(containerName)
        self.instanceDirModes.append(stat.S_IMODE(os.stat(instanceDir).st_mode) & 0o777)
        socketStat = os.stat(socketPath)
        self.socketModes.append(stat.S_IMODE(socketStat.st_mode) & 0o777)
        self.socketGids.append(socketStat.st_gid)
        inspected = subprocess.run(
            ["docker", "inspect", containerName],
            check=False,
            capture_output=True,
            text=True,
            timeout=60.0,
        )
        if inspected.returncode != 0:
            return
        payload = json.loads(inspected.stdout)[0]
        self.groupAdds.append(list(payload["HostConfig"].get("GroupAdd") or []))
        self.containerUsers.append(str(payload["Config"].get("User") or ""))
        self.mounts.append(
            [
                (str(mount.get("Source") or ""), str(mount.get("Destination") or ""))
                for mount in (payload.get("Mounts") or [])
            ]
        )


class _ProbingParityEgressVerifier(EgressVerifier):
    """The parity verifier, with a live permission sample on every attempt.

    The sample runs first and the parity check still has to pass, so this cannot
    turn a failing run green -- it only records facts that exist exclusively
    while the container is alive.
    """

    def __init__(
        self,
        *,
        portName: str,
        expectedNumbers: Sequence[int],
        probe: _LivePermissionProbe,
    ) -> None:
        self._portName = portName
        self._expectedNumbers = list(expectedNumbers)
        self._probe = probe

    def verify(self, *, readableFilePath: Path) -> None:
        self._probe.sample()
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
        if numbers != self._expectedNumbers:
            raise AssertionError(
                f"port={self._portName} expected={self._expectedNumbers} actual={numbers}"
            )


class StandaloneOperatorDriverDockerTests(unittest.IsolatedAsyncioTestCase):

    _image = ""

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)
        cls._image = loadImageForThisRun(
            loaderPath=_resolveRunfilePath(_SORTER_LOAD_RUNFILES_PATHS), repository=_IMAGE_REPOSITORY
        )

    @classmethod
    def tearDownClass(cls) -> None:
        # Only the image tag this run created; another slot's are its own.
        removeRunImages([cls._image] if cls._image else [])
        cls._image = ""

    def setUp(self) -> None:
        # `/tmp` and never `TEST_TMPDIR`: the Docker daemon bind-mounts this and
        # does not run inside the Bazel sandbox.
        self.instanceRoot = tempfile.mkdtemp(prefix="sotd_docker_")
        self.addCleanup(shutil.rmtree, self.instanceRoot, True)
        self.addCleanup(self._removeStrayContainers)

    def _removeStrayContainers(self) -> None:
        names = [
            entry
            for entry in os.listdir(self.instanceRoot)
            if os.path.isdir(os.path.join(self.instanceRoot, entry))
        ]
        if not names:
            return
        subprocess.run(
            ["docker", "rm", "-f", "--", *names],
            check=False,
            capture_output=True,
            text=True,
            timeout=120.0,
        )

    async def test_theOperatorReachesTheSocketByGroupAloneWithNoForcedUid(
        self,
    ) -> None:
        probe = _LivePermissionProbe(instanceRoot=self.instanceRoot)
        driver = StandaloneOperatorTestDriver(
            operatorDockerImage=self.__class__._image,
            operatorName="even-odd-sync-sorter",
            opnetNodeId="even-odd-sorter-node",
            timeoutSeconds=180.0,
            statusPollSeconds=0.5,
            instanceRoot=self.instanceRoot,
        )
        driver.addIngressGenerator(
            port=_buildPort(
                portName="input",
                portType=opnet_types_pb2.OpNetPort.PortType.INGRESS,
            ),
            generator=_ParityIngressGenerator([2, 7, 4]),
        )
        driver.addEgressVerifier(
            port=_buildPort(
                portName="even_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ProbingParityEgressVerifier(
                portName="even_out",
                expectedNumbers=[2, 4],
                probe=probe,
            ),
        )
        driver.addEgressVerifier(
            port=_buildPort(
                portName="odd_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ProbingParityEgressVerifier(
                portName="odd_out",
                expectedNumbers=[7],
                probe=probe,
            ),
        )

        # The image is a Bazel `oci_load` tag that no registry serves. Reaching
        # the end of this run at all means the driver checked before it pulled.
        with self.assertLogs(
            "lumecode.actgraph.runtime.v1.test_utils.standalone_operator_test_driver",
            level="INFO",
        ) as captured:
            await driver.async_run()

        self.assertTrue(probe.socketModes, "the probe never saw a bound socket")
        self.assertEqual(set(probe.instanceDirModes), {0o750})
        self.assertEqual(set(probe.socketModes), {0o660})
        # The gid the container was told to join is the gid that owns the socket
        # -- read off the running container, not off the rendered spec.
        self.assertTrue(probe.groupAdds, "docker inspect never answered")
        for groupAdd, socketGid in zip(probe.groupAdds, probe.socketGids):
            self.assertEqual(groupAdd, [str(socketGid)])
        # And no uid was forced. `docker run --user` is never passed, so
        # `Config.User` is whatever the image itself declares.
        imageUser = str(
            json.loads(_runCommand(["docker", "image", "inspect", self.__class__._image]))[0][
                "Config"
            ].get("User")
            or ""
        )
        # The claim is "reaches it by group alone", and root reaches everything.
        # If this image ever lost its `USER` the container would run as uid 0,
        # the `0660` socket would be readable regardless of `--group-add`, and
        # the assertion below would keep passing while proving nothing.
        self.assertNotIn(
            imageUser,
            ("", "0", "root"),
            "the operator image must declare a non-root USER, or this test "
            "cannot distinguish group membership from root's bypass",
        )
        self.assertEqual(set(probe.containerUsers), {imageUser})

        # Exactly one bind mount, and it publishes the instance directory at the
        # Pod-contract path. Read off the running container, so this is Docker's
        # account of the mount rather than the driver's.
        for mounts in probe.mounts:
            self.assertEqual(len(mounts), 1, mounts)
            source, destination = mounts[0]
            self.assertEqual(destination, EXPECTED_OPNET_MOUNT_PATH)
            self.assertTrue(source.startswith(self.instanceRoot), source)

        messages = "\n".join(captured.output)
        self.assertIn("already present on the local daemon; not pulling", messages)
        # The pull branch logs this exact clause, and it must not appear. A
        # substring of "not pulling image=" would match either way, which is why
        # the whole clause is asserted.
        self.assertNotIn("is not present on the local daemon; pulling", messages)

    async def test_theWorldWritableFallbackLetsAForeignUidReachTheSocket(
        self,
    ) -> None:
        """The escape hatch, exercised where it can actually fail.

        `worldWritableSocketDir=True` drops `--group-add` entirely, so the
        container joins no group of ours at all. The operator still runs as the
        image's own non-root `USER`. The *only* thing that can let its
        `connect()` through is the socket's `other` bit -- so a fallback that
        widened the directory to `0777` and left the socket at `0660`, which is
        what this driver shipped with before the widening was threaded into the
        bind, fails here and cannot fail anywhere else.
        """
        probe = _LivePermissionProbe(instanceRoot=self.instanceRoot)
        driver = StandaloneOperatorTestDriver(
            operatorDockerImage=self.__class__._image,
            operatorName="even-odd-sync-sorter",
            opnetNodeId="even-odd-sorter-node",
            timeoutSeconds=120.0,
            statusPollSeconds=0.5,
            config=LocalExecutorConfig(
                instanceRoot=self.instanceRoot,
                worldWritableSocketDir=True,
            ),
        )
        driver.addIngressGenerator(
            port=_buildPort(
                portName="input",
                portType=opnet_types_pb2.OpNetPort.PortType.INGRESS,
            ),
            generator=_ParityIngressGenerator([2, 7, 4]),
        )
        driver.addEgressVerifier(
            port=_buildPort(
                portName="even_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ProbingParityEgressVerifier(
                portName="even_out",
                expectedNumbers=[2, 4],
                probe=probe,
            ),
        )
        driver.addEgressVerifier(
            port=_buildPort(
                portName="odd_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ProbingParityEgressVerifier(
                portName="odd_out",
                expectedNumbers=[7],
                probe=probe,
            ),
        )

        # Reaching the end means the operator connected, routed and acked --
        # with no group in common with the socket.
        await driver.async_run()

        self.assertTrue(probe.socketModes, "the probe never saw a bound socket")
        self.assertEqual(set(probe.instanceDirModes), {INSTANCE_DIR_MODE_WORLD_WRITABLE})
        self.assertEqual(set(probe.socketModes), {0o666})
        # No group was added: `other` is what carried it.
        self.assertEqual(set(tuple(entry) for entry in probe.groupAdds), {()})
        imageUser = str(
            json.loads(_runCommand(["docker", "image", "inspect", self.__class__._image]))[0][
                "Config"
            ].get("User")
            or ""
        )
        self.assertNotIn(imageUser, ("", "0", "root"))
        self.assertEqual(set(probe.containerUsers), {imageUser})

    async def test_anOperatorThatExitsLeavesAReadableExitCode(self) -> None:
        """`ContainerRunSpec` has no `autoRemove`, and this is why it matters.

        `--threshold` is the sorter's own init arg and is `type=int`, so a
        non-numeric value makes argparse exit 2 inside the container before the
        operator ever connects. The driver's completion loop then inspects a
        container that is *still on the daemon* and reports the code. Had the
        container removed itself on exit, that inspect would have 404-ed and the
        run would have failed with a not-found error carrying no exit code at
        all.
        """
        driver = StandaloneOperatorTestDriver(
            operatorDockerImage=self.__class__._image,
            operatorName="even-odd-sync-sorter",
            opnetNodeId="even-odd-sorter-node",
            timeoutSeconds=120.0,
            statusPollSeconds=0.5,
            instanceRoot=self.instanceRoot,
            operatorInitArgs=["--threshold=not-an-integer"],
        )
        driver.addIngressGenerator(
            port=_buildPort(
                portName="input",
                portType=opnet_types_pb2.OpNetPort.PortType.INGRESS,
            ),
            generator=_ParityIngressGenerator([2]),
        )
        driver.addEgressVerifier(
            port=_buildPort(
                portName="even_out",
                portType=opnet_types_pb2.OpNetPort.PortType.EGRESS,
            ),
            verifier=_ProbingParityEgressVerifier(
                portName="even_out",
                expectedNumbers=[2],
                probe=_LivePermissionProbe(instanceRoot=self.instanceRoot),
            ),
        )

        with self.assertRaises(RuntimeError) as caught:
            await driver.async_run()

        message = str(caught.exception)
        self.assertIn("Operator container exited before checks passed", message)
        self.assertIn("exit_code=2", message)
        # And the diagnostic points at the operator rather than at the socket.
        self.assertIn("The operator NEVER reached the sidecar", message)


if __name__ == "__main__":
    unittest.main()
