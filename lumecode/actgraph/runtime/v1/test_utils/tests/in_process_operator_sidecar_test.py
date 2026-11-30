"""Tests for `InProcessOperatorSidecar`.

Hermetic and daemon-free, but not fake: a real `FileBackedOpNetProxy` loaded
from a real ingress file, a real `SimpleOperatorSidecar`, a real Unix socket,
and -- for the round trip -- a real `Operator` subclass connected over that
socket, which is the exact client the operator container runs. Nothing here is a
`unittest.mock`: the permission, the ack, and the lifecycle are each driven
through the mechanism that carries them in production, because a fixture that
cannot express the bug proves nothing about it.

Docker is not needed because nothing in this host talks to Docker. The operator
container is the only thing that ever did, and rendering its launch parameters
belongs to `standalone_operator_launch_spec`, which is pure.
"""

from __future__ import annotations

import asyncio
import gc
import logging
import os
import shutil
import stat
import tempfile
import unittest
import uuid
from pathlib import Path

from google.protobuf import any_pb2, empty_pb2
from google.protobuf.message import Message

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
    AckReport,
    _decodeDelimitedDeliverRequests,
    _encodeDelimitedMessage,
)
from lumecode.actgraph.runtime.v1.test_utils.in_process_operator_sidecar import (
    OPERATOR_SOCKET_MODE,
    WORLD_WRITABLE_SOCKET_MODE,
    InProcessOperatorSidecar,
    InProcessOperatorSidecarError,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_launch_spec import (
    buildStandaloneOperatorLaunchSpec,
)

_EMPTY_TYPE = empty_pb2.Empty.DESCRIPTOR.full_name
_PORT_SPEC = {
    "name": "",
    "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
    "type_url": _EMPTY_TYPE,
}


def _portSpec(name: str) -> dict:
    spec = dict(_PORT_SPEC)
    spec["name"] = name
    return spec


@operator_ports(
    {
        "ingress": [_portSpec("in")],
        "egress": [_portSpec("out")],
    }
)
class _EchoOperator(Operator):
    """The real operator client, minimised to one ingress and one egress port.

    A real `Operator` rather than a hand-written gRPC client: the ack this test
    asserts on is produced by `OperatorRelay` from the handler's result, and a
    hand-rolled client would be asserting that the test can send an `AckRequest`
    rather than that the operator does.
    """

    def __init__(self) -> None:
        super().__init__()
        self.handledMessageIds: list[str] = []
        self.handled = asyncio.Event()

    @Operator.on_ingress("in")
    async def async_handleIn(self, *, input_port: str, message: Message) -> Message:
        del input_port
        self.handledMessageIds.append(Operator.currentMessageId() or "")
        await self.async_emit(output_port="out", message=empty_pb2.Empty())
        self.handled.set()
        return message


class _RecordingSink:
    """A real async callable recording every `AckReport` handed to it."""

    def __init__(self) -> None:
        self.reports: list[AckReport] = []
        self.received = asyncio.Event()

    async def __call__(self, report: AckReport) -> None:
        self.reports.append(report)
        self.received.set()


def _deliverRequest(*, port: str, messageId: str) -> operator_pb2.DeliverRequest:
    payload = any_pb2.Any()
    payload.Pack(empty_pb2.Empty())
    return operator_pb2.DeliverRequest(
        port=port,
        message_id=messageId,
        payload=payload,
    )


class InProcessOperatorSidecarTests(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory(prefix="in_process_sidecar_test_")
        self.addCleanup(self._tempDir.cleanup)
        self._root = Path(self._tempDir.name)
        self._ingressPath = self._root / "ingress.bin"
        self._egressPath = self._root / "egress.bin"
        self.messageId = f"msg-{uuid.uuid4().hex}"
        self._ingressPath.write_bytes(
            _encodeDelimitedMessage(
                _deliverRequest(port="in", messageId=self.messageId).SerializeToString()
            )
        )
        # A short path: a Unix socket path is capped near 108 bytes by the
        # kernel, and Bazel's TMPDIR is long enough to matter.
        self._socketDir = tempfile.TemporaryDirectory(prefix="ipsc_")
        self.addCleanup(self._socketDir.cleanup)
        self.socketPath = os.path.join(self._socketDir.name, "sidecar.sock")
        self.bindTarget = f"unix://{self.socketPath}"
        self.sink = _RecordingSink()

    def _buildHost(self, **overrides) -> InProcessOperatorSidecar:
        kwargs = {
            "bindTarget": self.bindTarget,
            "ingressFilesByPort": {"in": str(self._ingressPath)},
            "egressFilesByPort": {"out": str(self._egressPath)},
            "ingressPortOrder": ["in"],
            "ackReportSink": self.sink,
        }
        kwargs.update(overrides)
        return InProcessOperatorSidecar(**kwargs)

    async def _async_startHost(self, **overrides) -> InProcessOperatorSidecar:
        host = self._buildHost(**overrides)
        await host.async_start()
        return host

    def _makeSetgidDir(self) -> tuple[str, int]:
        """A setgid directory owned by a group that is *not* `os.getgid()`.

        This is the case the launch spec's gid rule exists for, and the one a
        `mkdtemp` under `/tmp` cannot express: the kernel takes a new file's gid
        from its directory when the directory is setgid, so the socket comes out
        owned by a group the creating process's `os.getgid()` never names.

        Every bail-out below skips with the reason rather than passing quietly,
        because a silent pass here is indistinguishable from the assertion
        holding.
        """
        candidateGids = [gid for gid in os.getgroups() if gid != os.getgid()]
        if not candidateGids:
            self.skipTest(
                "this runner has no supplementary group other than "
                f"os.getgid()={os.getgid()} (groups={os.getgroups()}), so a "
                "setgid directory owned by a different group cannot be created"
            )
        otherGid = candidateGids[0]
        directory = tempfile.mkdtemp(prefix="ipscsg_")
        self.addCleanup(shutil.rmtree, directory, True)
        try:
            os.chown(directory, -1, otherGid)
            os.chmod(directory, 0o2770)
        except OSError as exc:
            self.skipTest(
                f"cannot create a setgid directory owned by gid={otherGid} "
                f"here: {type(exc).__name__}: {exc}"
            )
        if not os.stat(directory).st_mode & stat.S_ISGID:
            self.skipTest(
                f"the setgid bit did not stick on {directory}: this filesystem "
                "or mount option does not support setgid directories, so the "
                "case cannot be exercised on this runner"
            )
        return directory, otherGid

    async def _async_closeQuietly(self, host: InProcessOperatorSidecar) -> None:
        """Close, absorbing the failure `async_close` re-raises by design."""
        try:
            await host.async_close()
        except InProcessOperatorSidecarError:
            pass

    # ------------------------------------------------------------ permissions

    async def test_socketIsBoundAtModeSixSixZero(self) -> None:
        host = await self._async_startHost()
        try:
            mode = os.stat(self.socketPath).st_mode
            # Stat the socket the server actually created, never the argument
            # that was passed to the bind call.
            self.assertTrue(stat.S_ISSOCK(mode))
            self.assertEqual(stat.S_IMODE(mode), 0o660)
            self.assertEqual(stat.S_IMODE(mode) & 0o007, 0)
            self.assertEqual(OPERATOR_SOCKET_MODE, 0o660)
        finally:
            await self._async_closeQuietly(host)

    async def test_socketGroupIdIsReadOffTheBoundSocket(self) -> None:
        host = await self._async_startHost()
        try:
            self.assertEqual(host.getSocketGroupId(), os.stat(self.socketPath).st_gid)
        finally:
            await self._async_closeQuietly(host)

    async def test_theWorldWritableFallbackModeIsBoundAndObserved(self) -> None:
        """`0666`, threaded into the bind rather than chmod-ed afterwards.

        The mode is stat-ed off the socket the server created, never read back
        from the argument. `getObservedSocketMode` must agree with that stat, so
        a `withUdsMode` that silently did not take cannot be reported as if it
        had.
        """
        host = await self._async_startHost(socketMode=WORLD_WRITABLE_SOCKET_MODE)
        try:
            mode = stat.S_IMODE(os.stat(self.socketPath).st_mode)
            self.assertEqual(mode, 0o666)
            self.assertEqual(mode & 0o006, 0o006)
            self.assertEqual(host.getObservedSocketMode(), mode)
            self.assertEqual(host.getSocketMode(), WORLD_WRITABLE_SOCKET_MODE)
        finally:
            await self._async_closeQuietly(host)

    async def test_theObservedSocketModeIsReadOffTheBoundSocket(self) -> None:
        host = await self._async_startHost()
        try:
            self.assertEqual(
                host.getObservedSocketMode(),
                stat.S_IMODE(os.stat(self.socketPath).st_mode),
            )
            self.assertEqual(host.getObservedSocketMode(), OPERATOR_SOCKET_MODE)
        finally:
            await self._async_closeQuietly(host)

    async def test_anInvalidSocketModeIsRefused(self) -> None:
        for badMode in (-1, 0o1000, 0o7777):
            with self.subTest(socketMode=badMode):
                with self.assertRaises(InProcessOperatorSidecarError) as caught:
                    self._buildHost(socketMode=badMode)
                self.assertIn("socketMode", str(caught.exception))

    async def test_observedSocketModeRequiresAStartedServer(self) -> None:
        host = self._buildHost()
        with self.assertRaises(InProcessOperatorSidecarError) as caught:
            host.getObservedSocketMode()
        self.assertIn("started", str(caught.exception))

    async def test_socketGroupIdRequiresAStartedServer(self) -> None:
        host = self._buildHost()
        with self.assertRaises(InProcessOperatorSidecarError) as caught:
            host.getSocketGroupId()
        self.assertIn("started", str(caught.exception))

    async def test_underASetgidDirTheSocketGidIsNotThisProcessGid(self) -> None:
        """The counterexample the launch spec's gid rule is written around."""
        directory, otherGid = self._makeSetgidDir()
        socketPath = os.path.join(directory, "sidecar.sock")
        host = self._buildHost(bindTarget=f"unix://{socketPath}")
        await host.async_start()
        try:
            actualGid = os.stat(socketPath).st_gid
            self.assertEqual(actualGid, otherGid)
            self.assertNotEqual(actualGid, os.getgid())
            self.assertEqual(host.getSocketGroupId(), actualGid)
        finally:
            await self._async_closeQuietly(host)

    async def test_theRenderedGroupAddMatchesTheSocketUnderASetgidDir(self) -> None:
        """The end-to-end version: what the container is actually told to join.

        Driven through the real mechanism -- a real bind under a real setgid
        directory, then the real renderer -- because a hand-built gid could not
        reproduce the divergence at all.
        """
        directory, otherGid = self._makeSetgidDir()
        socketPath = os.path.join(directory, "sidecar.sock")
        host = self._buildHost(bindTarget=f"unix://{socketPath}")
        await host.async_start()
        try:
            spec = buildStandaloneOperatorLaunchSpec(
                image="registry.example.com/operators/sorter:v9",
                containerName="lf-standalone-sorter",
                instanceDir=directory,
                socketOwnerGid=host.getSocketGroupId(),
            )
            self.assertEqual(spec.hostSocketPath, socketPath)
            self.assertEqual(
                tuple(spec.operatorRunSpec.groupAdd),
                (str(os.stat(socketPath).st_gid),),
            )
            self.assertEqual(tuple(spec.operatorRunSpec.groupAdd), (str(otherGid),))
            # And `os.getgid()` really would have been wrong here: the container
            # would join a group with no access to a 0660 socket and fail
            # connect() with EACCES from inside the container.
            self.assertNotEqual(
                tuple(spec.operatorRunSpec.groupAdd), (str(os.getgid()),)
            )
        finally:
            await self._async_closeQuietly(host)

    async def test_rejectsATcpBindTarget(self) -> None:
        with self.assertRaises(InProcessOperatorSidecarError) as caught:
            self._buildHost(bindTarget="tcp://127.0.0.1:50051")
        self.assertIn("unix:///", str(caught.exception))

    async def test_aMalformedBindTargetRaisesThisModulesError(self) -> None:
        # `NetTarget.parseTarget` raises a bare `ValueError`, which shares no
        # ancestor with `InProcessOperatorSidecarError`; a caller guarding
        # construction with the latter would not catch these.
        for badTarget in ("", "unix:relative", "tcp://host:notaport"):
            with self.subTest(bindTarget=badTarget):
                with self.assertRaises(InProcessOperatorSidecarError):
                    self._buildHost(bindTarget=badTarget)

    # ------------------------------------------------------------- round trip

    async def test_deliveryReachesTheOperatorAndItsAckReturnsThroughTheSink(
        self,
    ) -> None:
        host = await self._async_startHost()
        operator = _EchoOperator()
        try:
            await operator.async_connect(self.bindTarget)
            await asyncio.wait_for(operator.handled.wait(), timeout=20)
            await asyncio.wait_for(self.sink.received.wait(), timeout=20)
        finally:
            await operator.async_shutdown()
            await self._async_closeQuietly(host)

        self.assertEqual(operator.handledMessageIds, [self.messageId])
        self.assertEqual(len(self.sink.reports), 1)
        report = self.sink.reports[0]
        self.assertIsInstance(report, AckReport)
        self.assertEqual(report.port, "in")
        self.assertEqual(report.messageId, self.messageId)
        self.assertEqual(report.status, "ack")

    async def test_operatorPublishLandsInTheEgressFile(self) -> None:
        host = await self._async_startHost()
        operator = _EchoOperator()
        try:
            await operator.async_connect(self.bindTarget)
            await asyncio.wait_for(self.sink.received.wait(), timeout=20)
        finally:
            await operator.async_shutdown()
            await self._async_closeQuietly(host)

        published = _decodeDelimitedDeliverRequests(
            payload=self._egressPath.read_bytes(),
            filePath=str(self._egressPath),
            portName="out",
        )
        self.assertEqual([entry.port for entry in published], ["out"])

    # ------------------------------------------------------------ supervision

    async def test_serverStoppingUnexpectedlyIsReportedPromptlyAndAttributably(
        self,
    ) -> None:
        # Recording the loop's exception handler is the only way to assert the
        # headline property of `_onServerTaskDone`: not that the failure is
        # *recorded* (a supervisor that synthesized its own error would record
        # one just as well) but that the task's exception is **retrieved**.
        # Without retrieval the loop reports `Task exception was never
        # retrieved` when the task is collected -- after the test that needed to
        # know has already timed out, with no test name attached to it.
        loopErrors: list[str] = []
        loop = asyncio.get_running_loop()
        previousHandler = loop.get_exception_handler()
        self.addCleanup(loop.set_exception_handler, previousHandler)
        loop.set_exception_handler(
            lambda eventLoop, context: loopErrors.append(context.get("message", ""))
        )

        host = await self._async_startHost()
        serverTask = host._serverTask
        self.assertIsNone(host.getFailure())
        # The server dies underneath the host.
        host._server.close()
        failure = await asyncio.wait_for(host.async_waitForFailure(), timeout=5)
        self.assertIsInstance(failure, InProcessOperatorSidecarError)
        self.assertIn("stopped serving", str(failure))
        self.assertIn(self.socketPath, str(failure))
        self.assertIs(host.getFailure(), failure)
        with self.assertRaises(InProcessOperatorSidecarError):
            host.raiseIfFailed()
        with self.assertRaises(InProcessOperatorSidecarError):
            await host.async_close()

        self.assertTrue(serverTask.done())
        del failure
        del serverTask
        del host
        gc.collect()
        await asyncio.sleep(0)
        self.assertEqual(loopErrors, [])

    async def test_serverTaskCancellationIsReportedRatherThanSwallowed(self) -> None:
        host = await self._async_startHost()
        try:
            host._serverTask.cancel()
            failure = await asyncio.wait_for(host.async_waitForFailure(), timeout=5)
            self.assertIsInstance(failure, InProcessOperatorSidecarError)
            self.assertIn("cancelled", str(failure))
            self.assertIn(self.socketPath, str(failure))
        finally:
            await self._async_closeQuietly(host)

    async def test_aHealthyRunRecordsNoFailure(self) -> None:
        # The counterpart to the two above: supervision that reported a failure
        # on an ordinary close would make them pass for the wrong reason.
        host = await self._async_startHost()
        await host.async_close()
        self.assertIsNone(host.getFailure())

    # -------------------------------------------------------------- lifecycle

    async def test_closeRemovesTheSocketAndLeavesNoPendingTask(self) -> None:
        host = await self._async_startHost()
        serverTask = host._serverTask
        self.assertFalse(serverTask.done())
        self.assertTrue(Path(self.socketPath).exists())

        await host.async_close()

        self.assertTrue(serverTask.done())
        self.assertNotIn(serverTask, asyncio.all_tasks())
        self.assertFalse(Path(self.socketPath).exists())
        remaining = [
            task
            for task in asyncio.all_tasks()
            if (task.get_name() or "").startswith("in-process-operator-sidecar")
        ]
        self.assertEqual(remaining, [])

    async def test_startingTwiceIsRefused(self) -> None:
        host = await self._async_startHost()
        try:
            with self.assertRaises(InProcessOperatorSidecarError):
                await host.async_start()
        finally:
            await self._async_closeQuietly(host)

    # There is deliberately no "a stale socket is removed" test. CPython's
    # `create_unix_server` already performs the identical stat-and-unlink before
    # it binds, so such a test stays green with `_removeStaleSocket` deleted
    # outright -- it would assert the stdlib's behaviour, not this module's.
    # What this module adds is the two tests below: a *named* refusal for a
    # non-socket, where the stdlib gives `OSError: [Errno 98] Address already in
    # use`, and not destroying the file it just refused to touch.

    async def test_refusesToRemoveANonSocketAtTheBindPath(self) -> None:
        Path(self.socketPath).write_text("not a socket", encoding="utf-8")
        host = self._buildHost()
        with self.assertRaises(InProcessOperatorSidecarError) as caught:
            await host.async_start()
        self.assertIn("is not a socket", str(caught.exception))
        self.assertEqual(
            Path(self.socketPath).read_text(encoding="utf-8"), "not a socket"
        )

    async def test_closingAfterARefusedStartDoesNotDeleteTheRefusedFile(self) -> None:
        # The natural caller shape is `start()` inside a `try` with `close()` in
        # the `finally`. An unconditional unlink there would delete exactly the
        # file the refusal above exists to preserve.
        Path(self.socketPath).write_text("not a socket", encoding="utf-8")
        host = self._buildHost()
        with self.assertRaises(InProcessOperatorSidecarError):
            await host.async_start()
        await host.async_close()
        self.assertEqual(
            Path(self.socketPath).read_text(encoding="utf-8"), "not a socket"
        )

    # --------------------------------------------------------------- wiring

    async def test_theProxyIsWiredToTheInProcessSinkNotAUdsHop(self) -> None:
        host = self._buildHost()
        proxy = host.getProxy()
        result = await proxy.async_ack(
            operator_pb2.AckRequest(port="in", message_id="direct")
        )
        self.assertTrue(result.ok)
        self.assertEqual(
            [(report.port, report.messageId) for report in self.sink.reports],
            [("in", "direct")],
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
