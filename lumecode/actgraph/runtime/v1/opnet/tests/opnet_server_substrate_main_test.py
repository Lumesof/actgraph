import argparse
import asyncio
import io
import json
import logging
import os
import socket
from contextlib import ExitStack, redirect_stderr
import uuid
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from grpclib import GRPCError, Status
from grpclib.client import Channel

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_grpc, opnet_controller_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig
import lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate_main as opnet_server_main


def _freeTcpPort() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class _FakeServer:
    def __init__(self) -> None:
        self.closed = False
        self.waitClosedCalls = 0
        self.startHost = ""
        self.startPort: int | None = None
        self.startPath: str | None = None

    async def start(
        self,
        host: str | None = None,
        port: int | None = None,
        path: str | None = None,
        ssl=None,
    ) -> None:
        self.startHost = host or ""
        self.startPort = port
        self.startPath = path

    async def wait_closed(self) -> None:
        self.waitClosedCalls += 1

    def close(self) -> None:
        self.closed = True


class OpNetServerMainTests(unittest.IsolatedAsyncioTestCase):
    def _buildArgs(self, **overrides) -> argparse.Namespace:
        values = {
            "db_url": "cockroachdb+asyncpg://",
            "cluster_id": str(uuid.uuid4()),
            "usecase": "OPERATORS",
            "bind": "127.0.0.1:50052",
            "config_service_target": "",
            "opnet_substrate_manager_target": "tcp://opnet-substrate-manager:50061",
            "opnet_substrate_node_target": "tcp://opnet-substrate-node:50062",
            "opnet_substrate_raft_group_id": "opnet-substrate",
            "pending_ack_max_duration_millis": 60000,
            "tls_cert_path": "",
            "tls_key_path": "",
            "tls_ca_cert_path": "",
        }
        values.update(overrides)
        return argparse.Namespace(**values)

    def test_parseSubstrateManagerTargetAcceptsParseTargetValues(self) -> None:
        self.assertEqual(
            opnet_server_main._parseSubstrateManagerTarget("tcp://127.0.0.1:50061"),
            "tcp://127.0.0.1:50061",
        )
        self.assertEqual(
            opnet_server_main._parseSubstrateManagerTarget("unix:///tmp/opnet-substrate.sock"),
            "unix:///tmp/opnet-substrate.sock",
        )

    def test_parseSubstrateManagerTargetRejectsInvalidValues(self) -> None:
        with self.assertRaisesRegex(
            SystemExit,
            "--opnet-substrate-manager-target must be provided.",
        ):
            opnet_server_main._parseSubstrateManagerTarget("")

        with self.assertRaisesRegex(
            SystemExit,
            "--opnet-substrate-manager-target must be a valid parseTarget string.",
        ):
            opnet_server_main._parseSubstrateManagerTarget("127.0.0.1:50061")

    def test_parsePendingAckMaxDurationMillisRejectsNonPositiveValues(self) -> None:
        with self.assertRaisesRegex(
            SystemExit,
            "--pending-ack-max-duration-millis must be > 0.",
        ):
            opnet_server_main._parsePendingAckMaxDurationMillis(0, raftElectionTimeoutMillis=1000)
        with self.assertRaisesRegex(
            SystemExit,
            "--pending-ack-max-duration-millis must be > 0.",
        ):
            opnet_server_main._parsePendingAckMaxDurationMillis(-100, raftElectionTimeoutMillis=1000)
        self.assertEqual(
            opnet_server_main._parsePendingAckMaxDurationMillis(3000, raftElectionTimeoutMillis=1000), 3000
        )

    def test_aLeaseUnderThreeElectionTimeoutsStopsStartup(self) -> None:
        # A lease an ordinary election outlasts would expire deliveries whose
        # holders are still renewing.
        with self.assertRaisesRegex(SystemExit, "must be at least 3 x"):
            opnet_server_main._parsePendingAckMaxDurationMillis(2999, raftElectionTimeoutMillis=1000)
        with self.assertRaisesRegex(SystemExit, "must be at least 3 x"):
            opnet_server_main._buildSubstrateConfig(
                self._buildArgs(
                    pending_ack_max_duration_millis=10000,
                    opnet_substrate_raft_election_timeout_millis=4000,
                )
            )
        self.assertEqual(
            opnet_server_main._buildSubstrateConfig(
                self._buildArgs(pending_ack_max_duration_millis=10000)
            ).pendingAckMaxDurationMillis,
            10000,
        )

    def test_eachShapeDeliveryLeasePassesTheStartupCheck(self) -> None:
        # The built-in shapes' `spec.opnet.timing.deliveryLease` (test 15 s,
        # small 15 s, standard 10 s), as the cluster renders them into
        # `--pending-ack-max-duration-millis` beside the 1000 ms election
        # timeout every replica runs (runtime_service_components_test checks
        # the render).
        for leaseMillis in (15000, 10000):
            with self.subTest(leaseMillis=leaseMillis):
                self.assertEqual(
                    opnet_server_main._buildSubstrateConfig(
                        self._buildArgs(
                            pending_ack_max_duration_millis=leaseMillis,
                            opnet_substrate_raft_election_timeout_millis=1000,
                        )
                    ).pendingAckMaxDurationMillis,
                    leaseMillis,
                )

    def test_theDefaultLeaseIsTenSeconds(self) -> None:
        self.assertEqual(opnet_server_main.DEFAULT_PENDING_ACK_MAX_DURATION_MILLIS, 10000)
        self.assertGreaterEqual(
            opnet_server_main.DEFAULT_PENDING_ACK_MAX_DURATION_MILLIS,
            3 * opnet_server_main.DEFAULT_RAFT_ELECTION_TIMEOUT_MILLIS,
        )

    def test_parseSubstrateNodeTargetAcceptsParseTargetValues(self) -> None:
        self.assertEqual(
            opnet_server_main._parseSubstrateNodeTarget("tcp://127.0.0.1:50062"),
            "tcp://127.0.0.1:50062",
        )
        self.assertEqual(
            opnet_server_main._parseSubstrateNodeTarget("unix:///tmp/opnet-substrate-node.sock"),
            "unix:///tmp/opnet-substrate-node.sock",
        )

    def test_parseSubstrateNodeTargetRejectsInvalidValues(self) -> None:
        with self.assertRaisesRegex(
            SystemExit,
            "--opnet-substrate-node-target must be provided.",
        ):
            opnet_server_main._parseSubstrateNodeTarget("")

        with self.assertRaisesRegex(
            SystemExit,
            "--opnet-substrate-node-target must be a valid parseTarget string.",
        ):
            opnet_server_main._parseSubstrateNodeTarget("127.0.0.1:50062")

    def test_parseSubstrateReplicaNodeTargetsKeepsReplicaOrder(self) -> None:
        self.assertEqual(
            opnet_server_main._parseSubstrateReplicaNodeTargets(
                "tls://opnet-substrate-replica0:50062, tls://opnet-substrate-replica1:50062,"
                "unix:///tmp/replica2-node.sock"
            ),
            (
                "tls://opnet-substrate-replica0:50062",
                "tls://opnet-substrate-replica1:50062",
                "unix:///tmp/replica2-node.sock",
            ),
        )
        # Absent: the Manager starts; only the hibernation RPCs refuse.
        self.assertEqual(opnet_server_main._parseSubstrateReplicaNodeTargets(""), ())

    def test_parseSubstrateReplicaNodeTargetsRejectsInvalidAndRepeatedTargets(self) -> None:
        with self.assertRaisesRegex(SystemExit, "comma-separated list of parseTarget strings"):
            opnet_server_main._parseSubstrateReplicaNodeTargets(
                "tcp://opnet-substrate-replica0:50062,opnet-substrate-replica1:50062"
            )
        with self.assertRaisesRegex(SystemExit, "comma-separated list of parseTarget strings"):
            opnet_server_main._parseSubstrateReplicaNodeTargets("tcp://opnet-substrate-replica0:50062,")
        with self.assertRaisesRegex(SystemExit, "lists tcp://opnet-substrate-replica0:50062 twice"):
            opnet_server_main._parseSubstrateReplicaNodeTargets(
                "tcp://opnet-substrate-replica0:50062,tcp://opnet-substrate-replica0:50062"
            )

    def test_argumentParserAcceptsTheReplicaFlagsTheClusterRenders(self) -> None:
        # The spellings `OpnetServerComponent` renders.
        parsed = opnet_server_main._buildArgumentParser().parse_args(
            [
                f"--cluster-id={uuid.uuid4()}",
                "--opnet-substrate-replica-node-targets="
                "tls://opnet-substrate-replica0:50062,tls://opnet-substrate-replica1:50062,"
                "tls://opnet-substrate-replica2:50062",
                "--opnet-substrate-replica-count=3",
            ]
        )
        self.assertEqual(
            opnet_server_main._parseSubstrateReplicaNodeTargets(
                parsed.opnet_substrate_replica_node_targets
            ),
            (
                "tls://opnet-substrate-replica0:50062",
                "tls://opnet-substrate-replica1:50062",
                "tls://opnet-substrate-replica2:50062",
            ),
        )
        self.assertEqual(parsed.opnet_substrate_replica_count, 3)
        defaults = opnet_server_main._buildArgumentParser().parse_args([f"--cluster-id={uuid.uuid4()}"])
        self.assertEqual(defaults.opnet_substrate_replica_node_targets, "")
        self.assertEqual(defaults.opnet_substrate_replica_count, 0)

    def test_buildSubstrateConfigCarriesTheRenderedReplicaTargets(self) -> None:
        args = opnet_server_main._buildArgumentParser().parse_args(
            [
                f"--cluster-id={uuid.uuid4()}",
                "--opnet-substrate-manager-target=tls://opnet-substrate-manager:50061",
                "--opnet-substrate-node-target=tls://opnet-substrate-node:50062",
                "--opnet-substrate-raft-group-id=opnet-substrate",
                "--tls-ca-cert-path=/etc/lumeflow/tls/ca/ca.crt",
                "--opnet-substrate-replica-node-targets="
                "tls://opnet-substrate-replica0:50062,tls://opnet-substrate-replica1:50062,"
                "tls://opnet-substrate-replica2:50062",
                "--opnet-substrate-replica-count=3",
            ]
        )

        self.assertEqual(
            opnet_server_main._buildSubstrateConfig(args),
            SubstrateConfig(
                groupId="opnet-substrate",
                managerTarget="tls://opnet-substrate-manager:50061",
                nodeTarget="tls://opnet-substrate-node:50062",
                pendingAckMaxDurationMillis=10000,
                managerTargets=("tls://opnet-substrate-manager:50061",),
                nodeTargets=("tls://opnet-substrate-node:50062",),
                caCertPath="/etc/lumeflow/tls/ca/ca.crt",
                replicaNodeTargets=(
                    "tls://opnet-substrate-replica0:50062",
                    "tls://opnet-substrate-replica1:50062",
                    "tls://opnet-substrate-replica2:50062",
                ),
                replicaCount=3,
            ),
        )

    def test_buildHibernationBindTargetKeepsTheBindHostAndScheme(self) -> None:
        tlsTarget = opnet_server_main._buildHibernationBindTarget(
            NetTarget.parseTarget("tls://0.0.0.0:50052"), 50054
        )
        self.assertEqual(
            (tlsTarget.getHost(), tlsTarget.getPort(), tlsTarget.isTls()), ("0.0.0.0", 50054, True)
        )
        tcpTarget = opnet_server_main._buildHibernationBindTarget(
            NetTarget.parseTarget("tcp://127.0.0.1:50052"), 50054
        )
        self.assertEqual(
            (tcpTarget.getHost(), tcpTarget.getPort(), tcpTarget.isTls()), ("127.0.0.1", 50054, False)
        )
        with self.assertRaisesRegex(SystemExit, "--bind must be a tcp:// or tls:// target"):
            opnet_server_main._buildHibernationBindTarget(
                NetTarget.parseTarget("unix:///tmp/opnet.sock"), 50054
            )
        with self.assertRaisesRegex(SystemExit, "must differ from the --bind port"):
            opnet_server_main._buildHibernationBindTarget(
                NetTarget.parseTarget("tcp://127.0.0.1:50052"), 50052
            )
        with self.assertRaisesRegex(SystemExit, "must be in 1..65535"):
            opnet_server_main._buildHibernationBindTarget(
                NetTarget.parseTarget("tcp://127.0.0.1:50052"), 0
            )

    def test_buildManagerBindTargetKeepsTheBindHostAndScheme(self) -> None:
        tlsTarget = opnet_server_main._buildManagerBindTarget(
            NetTarget.parseTarget("tls://0.0.0.0:50052"), 50053, hibernationPort=50054
        )
        self.assertEqual(
            (tlsTarget.getHost(), tlsTarget.getPort(), tlsTarget.isTls()), ("0.0.0.0", 50053, True)
        )
        tcpTarget = opnet_server_main._buildManagerBindTarget(
            NetTarget.parseTarget("tcp://127.0.0.1:50052"), 50053, hibernationPort=50054
        )
        self.assertEqual(
            (tcpTarget.getHost(), tcpTarget.getPort(), tcpTarget.isTls()), ("127.0.0.1", 50053, False)
        )

    def test_buildManagerBindTargetRefusesAUnixBindAndAPortItWouldShare(self) -> None:
        with self.assertRaisesRegex(SystemExit, "--bind must be a tcp:// or tls:// target"):
            opnet_server_main._buildManagerBindTarget(
                NetTarget.parseTarget("unix:///tmp/opnet.sock"), 50053, hibernationPort=50054
            )
        with self.assertRaisesRegex(SystemExit, "--opnet-manager-port must differ from the --bind port"):
            opnet_server_main._buildManagerBindTarget(
                NetTarget.parseTarget("tcp://127.0.0.1:50052"), 50052, hibernationPort=50054
            )
        with self.assertRaisesRegex(
            SystemExit, "--opnet-manager-port must differ from --opnet-hibernation-port"
        ):
            opnet_server_main._buildManagerBindTarget(
                NetTarget.parseTarget("tcp://127.0.0.1:50052"), 50054, hibernationPort=50054
            )
        for port in (0, -1, 65536):
            with self.subTest(port=port):
                with self.assertRaisesRegex(SystemExit, "--opnet-manager-port must be in 1..65535"):
                    opnet_server_main._buildManagerBindTarget(
                        NetTarget.parseTarget("tcp://127.0.0.1:50052"), port, hibernationPort=50054
                    )

    def test_argumentParserDefaultsTheManagerPortTo50053(self) -> None:
        defaults = opnet_server_main._buildArgumentParser().parse_args([f"--cluster-id={uuid.uuid4()}"])
        self.assertEqual(defaults.opnet_manager_port, 50053)
        # The token check is unconditional; the flag that turned it on is gone.
        self.assertFalse(hasattr(defaults, "require_node_bind_token"))
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            opnet_server_main._buildArgumentParser().parse_args(
                [f"--cluster-id={uuid.uuid4()}", "--require-node-bind-token"]
            )
        parsed = opnet_server_main._buildArgumentParser().parse_args(
            [f"--cluster-id={uuid.uuid4()}", "--opnet-manager-port=51053"]
        )
        self.assertEqual(parsed.opnet_manager_port, 51053)

    async def test_runServerRefusesAManagerPortEqualToTheBindOrHibernationPort(self) -> None:
        """The real `async_runServer`: the refusal comes before any listener,
        database or substrate is touched."""
        for flag in ("--bind=tcp://127.0.0.1:50052", "--opnet-hibernation-port=50053"):
            with self.subTest(flag=flag):
                args = opnet_server_main._buildArgumentParser().parse_args(
                    [
                        f"--cluster-id={uuid.uuid4()}",
                        "--bind=tcp://127.0.0.1:50053" if flag.startswith("--bind") else flag,
                        "--opnet-manager-port=50053",
                        "--db-url=postgresql+asyncpg://nobody@127.0.0.1:1/unused",
                        "--opnet-substrate-manager-target=tcp://127.0.0.1:1",
                        "--opnet-substrate-node-target=tcp://127.0.0.1:1",
                    ]
                )
                with self.assertRaisesRegex(SystemExit, "--opnet-manager-port must differ"):
                    await opnet_server_main.async_runServer(args)

    async def test_managerRpcsAreServedOnlyOnTheManagerListenerAndTheControllerOnlyOnTheMain(self) -> None:
        """The real `async_runServer` on three loopback TCP listeners (ports,
        not sockets: NetworkPolicy restricts a port). No database or substrate
        answers; each RPC that reaches its service is refused by that service
        before either is dialled, which proves where it was served:

        - `GetNodeBindToken` for another cluster: INVALID_ARGUMENT from the
          manager on 50053's stand-in; UNIMPLEMENTED on the main and
          hibernation listeners, so an operator Pod on the controller port
          cannot obtain a token.
        - `Connect` without a token: PERMISSION_DENIED from the controller on
          the main listener; UNIMPLEMENTED on the manager listener.
        """
        mainPort = _freeTcpPort()
        managerPort = _freeTcpPort()
        hibernationPort = _freeTcpPort()
        args = opnet_server_main._buildArgumentParser().parse_args(
            [
                f"--cluster-id={uuid.uuid4()}",
                f"--bind=tcp://127.0.0.1:{mainPort}",
                f"--opnet-manager-port={managerPort}",
                f"--opnet-hibernation-port={hibernationPort}",
                "--db-url=postgresql+asyncpg://nobody@127.0.0.1:1/unused",
                "--opnet-substrate-manager-target=tcp://127.0.0.1:1",
                "--opnet-substrate-node-target=tcp://127.0.0.1:1",
            ]
        )
        serverTask = asyncio.create_task(opnet_server_main.async_runServer(args))
        channels: dict[str, Channel] = {}
        try:
            for name, port in (("main", mainPort), ("manager", managerPort), ("hibernation", hibernationPort)):
                channels[name] = Channel("127.0.0.1", port)
                await self._async_waitForListener(port, serverTask)

            tokenRequest = opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
                cluster_id=str(uuid.uuid4()), usecase="OPERATORS", node_id=str(uuid.uuid4())
            )
            for name in ("main", "hibernation"):
                with self.subTest(listener=name, rpc="GetNodeBindToken"):
                    self.assertEqual(
                        await self._async_trailersOnlyGrpcStatus(
                            opnet_controller_grpc.OpNetManagerServiceStub(channels[name]).GetNodeBindToken,
                            tokenRequest,
                        ),
                        str(Status.UNIMPLEMENTED.value),
                    )
            with self.subTest(listener="manager", rpc="GetNodeBindToken"):
                with self.assertRaises(GRPCError) as raised:
                    await opnet_controller_grpc.OpNetManagerServiceStub(channels["manager"]).GetNodeBindToken(
                        tokenRequest, timeout=10.0
                    )
                self.assertEqual(raised.exception.status, Status.INVALID_ARGUMENT)
                self.assertEqual(raised.exception.message, "cluster_id does not match the service collection.")

            connectRequest = opnet_controller_pb2.OpNetConnectionRequest(node_id=str(uuid.uuid4()))
            with self.subTest(listener="manager", rpc="Connect"):
                self.assertEqual(
                    await self._async_trailersOnlyGrpcStatus(
                        opnet_controller_grpc.OpNetControllerStub(channels["manager"]).Connect,
                        connectRequest,
                    ),
                    str(Status.UNIMPLEMENTED.value),
                )
            with self.subTest(listener="main", rpc="Connect"):
                with self.assertRaises(GRPCError) as raised:
                    await opnet_controller_grpc.OpNetControllerStub(channels["main"]).Connect(
                        connectRequest, timeout=10.0
                    )
                self.assertEqual(raised.exception.status, Status.PERMISSION_DENIED)
                self.assertEqual(raised.exception.message, "node_bind_token is required.")
        finally:
            for channel in channels.values():
                channel.close()
            serverTask.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await serverTask

    async def test_hibernationRpcsAreServedOnlyOnTheHibernationListener(self) -> None:
        """The real `async_runServer`, both listeners on loopback TCP: the
        hibernation listener is port-only by design (NetworkPolicy restricts a
        port), so this test cannot use a Unix socket. No database or substrate
        answers; the hibernation RPCs refuse before reaching either, on the
        missing voting replica targets, which proves the call reached the
        Manager."""
        mainPort = _freeTcpPort()
        hibernationPort = _freeTcpPort()
        args = opnet_server_main._buildArgumentParser().parse_args(
            [
                f"--cluster-id={uuid.uuid4()}",
                f"--bind=tcp://127.0.0.1:{mainPort}",
                # Its own free port, not the 50053 default another process
                # on the host may hold.
                f"--opnet-manager-port={_freeTcpPort()}",
                f"--opnet-hibernation-port={hibernationPort}",
                "--db-url=postgresql+asyncpg://nobody@127.0.0.1:1/unused",
                "--opnet-substrate-manager-target=tcp://127.0.0.1:1",
                "--opnet-substrate-node-target=tcp://127.0.0.1:1",
            ]
        )
        serverTask = asyncio.create_task(opnet_server_main.async_runServer(args))
        channels: list[Channel] = []
        try:
            stubs = {}
            for name, port in (("main", mainPort), ("hibernation", hibernationPort)):
                channel = Channel("127.0.0.1", port)
                channels.append(channel)
                stubs[name] = opnet_controller_grpc.OpNetHibernationServiceStub(channel)
            clusterId = str(args.cluster_id)

            def _calls(stub):
                return (
                    (
                        stub.PrepareForHibernation,
                        opnet_controller_pb2.OpNetPrepareForHibernationRequest(
                            cluster_id=clusterId, hibernation_id=str(uuid.uuid4()), generation=1
                        ),
                    ),
                    (
                        stub.ResumeAfterHibernation,
                        opnet_controller_pb2.OpNetResumeAfterHibernationRequest(
                            cluster_id=clusterId, hibernation_id=str(uuid.uuid4()), generation=1
                        ),
                    ),
                    (
                        stub.CheckpointOpNet,
                        opnet_controller_pb2.OpNetCheckpointOpNetRequest(cluster_id=clusterId),
                    ),
                )

            await self._async_waitForListener(mainPort, serverTask)
            await self._async_waitForListener(hibernationPort, serverTask)
            for method, request in _calls(stubs["main"]):
                with self.subTest(listener="main", rpc=method.name):
                    self.assertEqual(
                        await self._async_trailersOnlyGrpcStatus(method, request),
                        str(Status.UNIMPLEMENTED.value),
                    )
            for method, request in _calls(stubs["hibernation"]):
                with self.subTest(listener="hibernation", rpc=method.name):
                    with self.assertRaises(GRPCError) as raised:
                        await method(request, timeout=10.0)
                    self.assertEqual(raised.exception.status, Status.FAILED_PRECONDITION)
                    self.assertTrue(
                        raised.exception.message.startswith("voting replica targets not configured"),
                        raised.exception.message,
                    )
        finally:
            for channel in channels:
                channel.close()
            serverTask.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await serverTask

    async def _async_trailersOnlyGrpcStatus(self, method, request) -> str | None:
        """The `grpc-status` a server sent in a trailers-only answer.

        grpclib's server answers an unknown method with a trailers-only
        `grpc-status: 12` (UNIMPLEMENTED) and no content-type, and grpclib
        0.4.8's client checks the content-type first and reports UNKNOWN
        "Missing content-type header". So the status is read from the
        answer's headers as the server sent them.
        """
        headers: dict[str, str] = {}
        with self.assertRaises(GRPCError) as raised:
            async with method.open(timeout=10.0) as stream:
                await stream.send_message(request, end=True)
                try:
                    await stream.recv_initial_metadata()
                finally:
                    headers = dict(stream._stream.headers or [])
        self.assertEqual(raised.exception.message, "Missing content-type header")
        return headers.get("grpc-status")

    async def _async_waitForListener(self, port: int, serverTask: asyncio.Task) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 30.0
        while loop.time() < deadline:
            if serverTask.done():
                serverTask.result()
                raise AssertionError("async_runServer returned before listening")
            try:
                _, writer = await asyncio.open_connection("127.0.0.1", port)
            except OSError:
                await asyncio.sleep(0.05)
                continue
            writer.close()
            await writer.wait_closed()
            return
        raise AssertionError(f"nothing listened on port {port}")

    def test_parseSubstrateReplicaCountRejectsNegative(self) -> None:
        self.assertEqual(opnet_server_main._parseSubstrateReplicaCount(3), 3)
        self.assertEqual(opnet_server_main._parseSubstrateReplicaCount(0), 0)
        with self.assertRaisesRegex(SystemExit, "--opnet-substrate-replica-count must be >= 0."):
            opnet_server_main._parseSubstrateReplicaCount(-1)

    def test_parseSubstrateGroupIdRejectsEmpty(self) -> None:
        with self.assertRaisesRegex(
            SystemExit,
            "--opnet-substrate-raft-group-id must be provided.",
        ):
            opnet_server_main._parseSubstrateGroupId("")

    async def _async_runServerWithMocks(
        self,
        args: argparse.Namespace,
    ) -> dict[str, object]:
        fakeEngine = MagicMock()
        fakeEngine.dispose = AsyncMock()
        fakeSessionMaker = MagicMock()
        fakeSubstrateConfig = MagicMock()
        fakeControllerCollection = MagicMock()
        fakeControllerCollection.async_close = AsyncMock()
        fakeControllerService = MagicMock()
        fakeManagerService = MagicMock()
        fakeHealthService = MagicMock()
        fakeHealthService.async_setLive = AsyncMock()
        fakeHealthService.async_markShutdown = AsyncMock()
        fakeMonitor = MagicMock()
        fakeMonitor.start = MagicMock()
        fakeMonitor.async_close = AsyncMock()
        fakeServer = _FakeServer()
        fakeManagerServer = _FakeServer()
        fakeHibernationServer = _FakeServer()
        # Made to raise rather than recorded: the OpNet server ships its logs as
        # JSON on stdout now, and an OTLP export configured during startup would
        # be a dial to a collector the cluster no longer runs.
        configureOtelLogExport = MagicMock(
            side_effect=AssertionError(
                "async_runServer must not configure an OTLP log export."
            )
        )
        controllerCollectionCtor = MagicMock()
        controllerServiceCtor = MagicMock()
        managerServiceCtor = MagicMock()

        patches = [
            patch.object(opnet_server_main, "createAsyncEngine", return_value=fakeEngine),
            patch.object(opnet_server_main, "async_sessionmaker", return_value=fakeSessionMaker),
            patch.object(
                opnet_server_main.lumesof_logging,
                "configureOtelLogExport",
                configureOtelLogExport,
            ),
            patch.object(
                opnet_server_main,
                "SubstrateConfig",
                return_value=fakeSubstrateConfig,
            ),
            patch.object(
                opnet_server_main,
                "OpNetControllerCollection",
                return_value=fakeControllerCollection,
            ),
            patch.object(
                opnet_server_main,
                "OpNetControllerService",
                return_value=fakeControllerService,
            ),
            patch.object(
                opnet_server_main,
                "OpNetManagerService",
                return_value=fakeManagerService,
            ),
            patch.object(
                opnet_server_main,
                "StandardGrpcHealthService",
                return_value=fakeHealthService,
            ),
            patch.object(
                opnet_server_main,
                "ReadinessMonitor",
                return_value=fakeMonitor,
            ),
            patch.object(
                opnet_server_main,
                "Server",
                side_effect=[fakeServer, fakeManagerServer, fakeHibernationServer],
            ),
        ]

        with ExitStack() as stack:
            stack.enter_context(patches[0])
            stack.enter_context(patches[1])
            stack.enter_context(patches[2])
            substrateConfigCtor = stack.enter_context(patches[3])
            controllerCollectionCtor = stack.enter_context(patches[4])
            controllerServiceCtor = stack.enter_context(patches[5])
            managerServiceCtor = stack.enter_context(patches[6])
            healthServiceCtor = stack.enter_context(patches[7])
            readinessMonitorCtor = stack.enter_context(patches[8])
            serverCtor = stack.enter_context(patches[9])
            await opnet_server_main.async_runServer(args)

        return {
            "fakeSubstrateConfig": fakeSubstrateConfig,
            "fakeControllerService": fakeControllerService,
            "fakeManagerService": fakeManagerService,
            "fakeServer": fakeServer,
            "fakeManagerServer": fakeManagerServer,
            "fakeHibernationServer": fakeHibernationServer,
            "fakeHealthService": fakeHealthService,
            "fakeMonitor": fakeMonitor,
            "fakeControllerCollection": fakeControllerCollection,
            "fakeEngine": fakeEngine,
            "fakeSessionMaker": fakeSessionMaker,
            "configureOtelLogExport": configureOtelLogExport,
            "substrateConfigCtor": substrateConfigCtor,
            "controllerCollectionCtor": controllerCollectionCtor,
            "controllerServiceCtor": controllerServiceCtor,
            "managerServiceCtor": managerServiceCtor,
            "healthServiceCtor": healthServiceCtor,
            "readinessMonitorCtor": readinessMonitorCtor,
            "serverCtor": serverCtor,
        }

    async def test_asyncRunServerWiresServices(self) -> None:
        args = self._buildArgs(
            bind="0.0.0.0:50052",
            opnet_substrate_replica_node_targets=(
                "tcp://opnet-substrate-replica0:50062,tcp://opnet-substrate-replica1:50062"
            ),
            opnet_substrate_replica_count=2,
        )

        result = await self._async_runServerWithMocks(args)

        result["substrateConfigCtor"].assert_called_once_with(
            groupId="opnet-substrate",
            managerTarget="tcp://opnet-substrate-manager:50061",
            nodeTarget="tcp://opnet-substrate-node:50062",
            pendingAckMaxDurationMillis=60000,
            managerTargets=("tcp://opnet-substrate-manager:50061",),
            nodeTargets=("tcp://opnet-substrate-node:50062",),
            caCertPath="",
            replicaNodeTargets=(
                "tcp://opnet-substrate-replica0:50062",
                "tcp://opnet-substrate-replica1:50062",
            ),
            replicaCount=2,
        )
        result["controllerCollectionCtor"].assert_called_once_with(
            cluster_id=uuid.UUID(args.cluster_id),
            usecase="OPERATORS",
            substrateConfig=result["fakeSubstrateConfig"],
            node_session_maker=result["fakeSessionMaker"],
        )
        result["controllerServiceCtor"].assert_called_once_with(
            controller_collection=result["fakeControllerCollection"],
            link_collection=result["fakeControllerCollection"].getLinkCollection(),
            node_session_maker=result["fakeSessionMaker"],
            manager_service=result["fakeManagerService"],
        )
        result["managerServiceCtor"].assert_called_once_with(
            controller_collection=result["fakeControllerCollection"],
            controller_session_maker=result["fakeSessionMaker"],
        )
        result["healthServiceCtor"].assert_called_once_with()
        # Which service each listener serves is proven without mocks by
        # `test_managerRpcsAreServedOnlyOnTheManagerListenerAndTheControllerOnlyOnTheMain`
        # and `test_hibernationRpcsAreServedOnlyOnTheHibernationListener`.
        self.assertEqual(result["fakeHibernationServer"].startHost, "0.0.0.0")
        self.assertEqual(result["fakeHibernationServer"].startPort, 50054)
        self.assertTrue(result["fakeHibernationServer"].closed)
        result["readinessMonitorCtor"].assert_called_once()
        readinessMonitorKwargs = result["readinessMonitorCtor"].call_args.kwargs
        self.assertEqual(readinessMonitorKwargs["componentName"], "opnet-server")
        self.assertIs(readinessMonitorKwargs["healthService"], result["fakeHealthService"])
        self.assertTrue(callable(readinessMonitorKwargs["readinessCheck"]))
        self.assertEqual(result["fakeServer"].startHost, "0.0.0.0")
        self.assertEqual(result["fakeServer"].startPort, 50052)
        self.assertIsNone(result["fakeServer"].startPath)
        self.assertTrue(result["fakeServer"].closed)
        self.assertEqual(result["fakeServer"].waitClosedCalls, 2)
        result["fakeHealthService"].async_setLive.assert_awaited_once_with()
        result["fakeHealthService"].async_markShutdown.assert_awaited_once_with()
        result["fakeMonitor"].start.assert_called_once_with()
        result["fakeMonitor"].async_close.assert_awaited_once_with()
        result["fakeControllerCollection"].async_close.assert_awaited_once_with()
        result["fakeEngine"].dispose.assert_awaited_once_with()
        result["configureOtelLogExport"].assert_not_called()

    async def test_startupReadsNothingFromConfigService(self) -> None:
        # The OpNet server resolved exactly one config key --
        # otel.lumeflow_logs_target -- and it resolved it as *required*, so a
        # config service that could not answer took the process down. Nothing
        # is read now: the flag is still accepted because the cluster manifests
        # still pass it, but startup never dials it.
        args = self._buildArgs(
            config_service_target="tcp://config-service.example:50074",
        )

        result = await self._async_runServerWithMocks(args)

        result["configureOtelLogExport"].assert_not_called()
        # Asserted on the module rather than on a patched call: the config
        # query client is not imported here at all any more, so there is no
        # read left for an unreachable config service to fail.
        self.assertFalse(
            hasattr(opnet_server_main, "async_getRequiredStringConfigValue")
        )
        self.assertFalse(hasattr(opnet_server_main, "_async_resolveRequiredTarget"))

    async def test_startupSucceedsWithoutConfigServiceTarget(self) -> None:
        # This used to raise SystemExit: with no --config-service-target there
        # was nowhere to resolve the required otel.lumeflow_logs_target from.
        args = self._buildArgs(config_service_target="")

        result = await self._async_runServerWithMocks(args)

        result["controllerServiceCtor"].assert_called_once()
        self.assertTrue(result["fakeServer"].closed)

    def _saveRootLogger(self) -> None:
        """Restore the root logger's level and handlers after the test.

        main() configures process-wide logging, so a test that calls it leaks a
        stdout handler and a level into every test that runs after it.
        """
        rootLogger = logging.getLogger()
        savedLevel = rootLogger.level
        savedHandlers = list(rootLogger.handlers)
        self.addCleanup(rootLogger.setLevel, savedLevel)
        self.addCleanup(setattr, rootLogger, "handlers", savedHandlers)

    def test_mainParsesArgsAndRunsServer(self) -> None:
        args = self._buildArgs()

        # configureServiceLogging mutates the process-wide root logger; restore
        # both the level and the handler list so this test cannot change what
        # any other test sees.
        self._saveRootLogger()

        with (
            patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "DEBUG"}),
            patch.object(opnet_server_main.argparse.ArgumentParser, "parse_args", return_value=args),
            patch.object(
                opnet_server_main,
                "async_runServer",
                new=AsyncMock(),
            ) as asyncRunServer,
        ):
            opnet_server_main.main([])

        # Root logging is configured from the environment rather than a flag,
        # because argparse cannot run before the imports and module-level
        # loggers that have already emitted by the time main() is entered.
        # Asserting the resolved level rather than the call keeps this honest
        # if the helper is swapped again.
        self.assertEqual(logging.getLogger().level, logging.DEBUG)
        asyncRunServer.assert_awaited_once_with(args)

    def test_mainInstallsJsonStdoutLoggingWithServiceIdentity(self) -> None:
        # Asserted through the installed handler rather than through a mocked
        # configureServiceLogging call: what matters downstream is that a real
        # record carries service.name, not that a keyword was passed.
        args = self._buildArgs()
        self._saveRootLogger()
        logging.getLogger().handlers = []

        stream = io.StringIO()
        with (
            patch("sys.stdout", stream),
            patch.dict("os.environ", {}, clear=True),
            patch.object(
                opnet_server_main.argparse.ArgumentParser,
                "parse_args",
                return_value=args,
            ),
            patch.object(opnet_server_main, "async_runServer", new=AsyncMock()),
        ):
            opnet_server_main.main([])
            logging.getLogger("lumeflow.opnet_server_substrate_main_test").info("hello")
            lumesof_logging.flushRootLogHandlers()

        payloads = [
            json.loads(line)
            for line in stream.getvalue().splitlines()
            if line.strip()
            and json.loads(line).get("logger")
            == "lumeflow.opnet_server_substrate_main_test"
        ]
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]["severity"], "INFO")
        self.assertEqual(payloads[0]["message"], "hello")
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "opnet-server")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            f"opnet-server:{os.getpid()}",
        )


if __name__ == "__main__":
    unittest.main()
