from __future__ import annotations

import os
import signal
import socket
import tempfile
import threading
import unittest
from types import ModuleType
from unittest import mock

from bazel.sql.inmemory_db_server import (
    ATLAS_RUNFILES,
    COCKROACH_RUNFILE,
    InmemoryDbServerRuntime,
)


class _FakeRunfiles:
    def __init__(self, root: str) -> None:
        self._root = root

    def Rlocation(self, relPath: str) -> str:
        return os.path.join(self._root, relPath)


class _FakeGeneratedModule(ModuleType):
    pass


class _FakeDb:
    def __init__(
        self,
        *,
        database: str,
        socket_dir: str | None = None,
        internal_socket_dir: str | None = None,
        sql_port: int | None,
        store_size: str,
        cockroach_bin: str | None,
        atlas_bin: str,
        postgres_root: str | None = None,
    ) -> None:
        self.database = database
        self.socketDir = socket_dir
        self.internalSocketDir = internal_socket_dir
        self.sqlPort = sql_port
        self.storeSize = store_size
        self.cockroachBin = cockroach_bin
        self.atlasBin = atlas_bin
        self.postgresRoot = postgres_root
        self.close = mock.Mock()
        self._proc = mock.Mock()
        self._proc.poll.return_value = None
        self._proc.returncode = 0

    def getSocketPath(self) -> str:
        if self.internalSocketDir is None:
            return ""
        if self.sqlPort is not None:
            return os.path.join(self.internalSocketDir, f".s.PGSQL.{self.sqlPort}")
        try:
            for name in os.listdir(self.internalSocketDir):
                if name.startswith(".s.PGSQL."):
                    return os.path.join(self.internalSocketDir, name)
        except FileNotFoundError:
            return ""
        return ""


class InmemoryDbServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory(prefix="inmemory_db_server_test_")
        self._root = self._tempDir.name

        atlasPath = os.path.join(self._root, ATLAS_RUNFILES[0])
        cockroachPath = os.path.join(self._root, COCKROACH_RUNFILE)
        os.makedirs(os.path.dirname(atlasPath), exist_ok=True)
        os.makedirs(os.path.dirname(cockroachPath), exist_ok=True)

        with open(atlasPath, "w", encoding="utf-8") as atlasFile:
            atlasFile.write("#!/usr/bin/env bash\n")
        with open(cockroachPath, "w", encoding="utf-8") as cockroachFile:
            cockroachFile.write("#!/usr/bin/env bash\n")

        os.chmod(atlasPath, 0o755)
        os.chmod(cockroachPath, 0o755)

        self._socketDir = os.path.join(self._root, "sock")

    def tearDown(self) -> None:
        self._tempDir.cleanup()

    def _makeServer(
        self,
        *,
        generatedModule: ModuleType | None = None,
        sleepFn=lambda _seconds: None,
        internalSocketDir: str | None = None,
        bindTarget: str | None = None,
        dbClass: type[object] = _FakeDb,
    ) -> InmemoryDbServerRuntime:
        if bindTarget is None:
            bindTarget = f"unix://{self._socketDir}"
        return InmemoryDbServerRuntime(
            bindTarget=bindTarget,
            internalSocketDir=internalSocketDir,
            database="flow",
            sqlPort=26257,
            storeSize="1GiB",
            generatedModule=generatedModule or _FakeGeneratedModule("fake_generated_module"),
            generatedClassName="InmemoryDb",
            runfilesInstance=_FakeRunfiles(self._root),
            sleepFn=sleepFn,
            dbClass=dbClass,
        )

    def test_runtimeToolsAreResolvedFromRunfiles(self) -> None:
        server = self._makeServer()
        initArgs = server._buildDbInitArgs()

        self.assertEqual(initArgs["cockroach_bin"], os.path.join(self._root, COCKROACH_RUNFILE))
        self.assertEqual(initArgs["atlas_bin"], os.path.join(self._root, ATLAS_RUNFILES[0]))

    def test_runServerPassesConfiguredSocketAndPort(self) -> None:
        serverRef: InmemoryDbServerRuntime | None = None

        def _stopAfterFirstSleep(_seconds: float) -> None:
            if serverRef is not None:
                serverRef._stopRequested = True

        server = self._makeServer(sleepFn=_stopAfterFirstSleep)
        serverRef = server

        result = server.runServer()

        self.assertEqual(result, 0)
        self.assertIsNotNone(server._dbInstance)
        self.assertEqual(server._dbInstance.database, "flow")
        self.assertEqual(server._dbInstance.socketDir, self._socketDir)
        self.assertIsNotNone(server._dbInstance.internalSocketDir)
        self.assertEqual(server._dbInstance.sqlPort, 26257)
        self.assertEqual(server._dbInstance.storeSize, "1GiB")
        self.assertEqual(server._dbInstance.cockroachBin, os.path.join(self._root, COCKROACH_RUNFILE))
        self.assertEqual(server._dbInstance.atlasBin, os.path.join(self._root, ATLAS_RUNFILES[0]))
        server._dbInstance.close.assert_called_once()

    def test_runServerUsesProvidedInternalSocketDir(self) -> None:
        serverRef: InmemoryDbServerRuntime | None = None

        def _stopAfterFirstSleep(_seconds: float) -> None:
            if serverRef is not None:
                serverRef._stopRequested = True

        explicitInternalSocketDir = os.path.join(self._root, "internal_sock")
        server = self._makeServer(
            sleepFn=_stopAfterFirstSleep,
            internalSocketDir=explicitInternalSocketDir,
        )
        serverRef = server

        result = server.runServer()

        self.assertEqual(result, 0)
        self.assertIsNotNone(server._dbInstance)
        self.assertEqual(server._dbInstance.internalSocketDir, explicitInternalSocketDir)

    def test_handleSignalRequestsShutdown(self) -> None:
        server = self._makeServer()

        server.handleSignal(signal.SIGTERM, None)

        self.assertTrue(server._stopRequested)

    def test_invalidDatabaseNameFailsFast(self) -> None:
        with self.assertRaises(RuntimeError):
            InmemoryDbServerRuntime(
                bindTarget=f"unix://{self._socketDir}",
                internalSocketDir=None,
                database="flow-invalid-name",
                sqlPort=26257,
                storeSize="1GiB",
                generatedModule=_FakeGeneratedModule("fake_generated_module"),
                generatedClassName="InmemoryDb",
                runfilesInstance=_FakeRunfiles(self._root),
            )

    def test_udsBindTargetSetsSocketDir(self) -> None:
        server = self._makeServer(bindTarget=f"unix://{self._socketDir}")
        self.assertEqual(server._socketDir, self._socketDir)
        self.assertIsNone(server._tcpHost)
        self.assertIsNone(server._tcpPort)

    def test_tcpBindTargetSetsHostAndPort(self) -> None:
        server = self._makeServer(bindTarget="tcp://0.0.0.0:26257")
        self.assertIsNone(server._socketDir)
        self.assertEqual(server._tcpHost, "0.0.0.0")
        self.assertEqual(server._tcpPort, 26257)

    def test_tcpModeOmitsSqlPortInDbInitArgs(self) -> None:
        server = self._makeServer(bindTarget="tcp://0.0.0.0:26257")
        initArgs = server._buildDbInitArgs()
        self.assertIsNone(initArgs["sql_port"])

    def test_noTcpProxyWhenNoTcpBindTarget(self) -> None:
        serverRef: InmemoryDbServerRuntime | None = None

        def _stopAfterFirstSleep(_seconds: float) -> None:
            if serverRef is not None:
                serverRef._stopRequested = True

        server = self._makeServer(sleepFn=_stopAfterFirstSleep)
        serverRef = server
        server.runServer()

        self.assertIsNone(server._tcpListenSocket)
        self.assertIsNone(server._tcpThread)

    def test_tcpProxyAcceptsAndProxiesToUds(self) -> None:
        # Set up a real UDS echo server to act as the "internal" CockroachDB socket.
        internalSocketDir = os.path.join(self._root, "internal_sock")
        os.makedirs(internalSocketDir, exist_ok=True)
        internalSocketPath = os.path.join(internalSocketDir, ".s.PGSQL.26257")

        echoServer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        echoServer.bind(internalSocketPath)
        echoServer.listen(4)
        echoServer.settimeout(3.0)

        def _echoOne() -> None:
            try:
                conn, _ = echoServer.accept()
                data = conn.recv(1024)
                conn.sendall(data)
                conn.close()
            except OSError:
                pass

        echoThread = threading.Thread(target=_echoOne, daemon=True)
        echoThread.start()

        # Use a gate event: the sleep function blocks until testDone is set,
        # so the server stays alive while the test exercises the TCP proxy.
        testDone = threading.Event()
        proxyReady = threading.Event()

        def _blockUntilTestDone(_seconds: float) -> None:
            testDone.wait(timeout=5.0)

        server = self._makeServer(
            internalSocketDir=internalSocketDir,
            bindTarget="tcp://127.0.0.1:0",
            sleepFn=_blockUntilTestDone,
        )

        # Wrap _startTcpProxy to capture the bound port and signal readiness.
        boundPort: list[int] = []
        originalStartTcp = server._startTcpProxy

        def _capturingStartTcp() -> None:
            originalStartTcp()
            if server._tcpListenSocket is not None:
                boundPort.append(server._tcpListenSocket.getsockname()[1])
            proxyReady.set()

        server._startTcpProxy = _capturingStartTcp  # type: ignore[method-assign]

        serverThread = threading.Thread(target=server.runServer, daemon=True)
        serverThread.start()
        proxyReady.wait(timeout=5.0)

        self.assertTrue(boundPort, "TCP proxy did not bind")
        port = boundPort[0]

        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.settimeout(2.0)
        client.connect(("127.0.0.1", port))
        client.sendall(b"hello-tcp-proxy")
        received = client.recv(1024)
        client.close()

        # Signal server to shut down and wait for it.
        server._stopRequested = True
        testDone.set()
        serverThread.join(timeout=3.0)
        echoServer.close()

        self.assertEqual(received, b"hello-tcp-proxy")


if __name__ == "__main__":
    unittest.main()
