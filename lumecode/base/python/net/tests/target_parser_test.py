import ast
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from lumecode.base.python.net import grpc_tls
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.base.python.net.grpc_tls import buildChannelForTarget


class ParseTargetTests(unittest.TestCase):
    def test_netTargetParseTargetUnixPath(self) -> None:
        target = NetTarget.parseTarget("unix:///tmp/opnet.sock")
        self.assertIsNone(target.getHost())
        self.assertIsNone(target.getPort())
        self.assertEqual(target.getPath(), "/tmp/opnet.sock")

    def test_netTargetParseTargetTcpScheme(self) -> None:
        target = NetTarget.parseTarget("tcp://127.0.0.1:50052")
        self.assertEqual(target.getHost(), "127.0.0.1")
        self.assertEqual(target.getPort(), 50052)
        self.assertIsNone(target.getPath())
        self.assertFalse(target.isTls())

    def test_netTargetParseTargetTlsScheme(self) -> None:
        target = NetTarget.parseTarget("tls://127.0.0.1:50052")
        self.assertEqual(target.getHost(), "127.0.0.1")
        self.assertEqual(target.getPort(), 50052)
        self.assertIsNone(target.getPath())
        self.assertTrue(target.isTls())

    def test_netTargetParseTargetRejectsTlsWithoutPort(self) -> None:
        with self.assertRaises(ValueError):
            NetTarget.parseTarget("tls://127.0.0.1")

    def test_netTargetParseTargetRejectsTlsUnixPath(self) -> None:
        with self.assertRaises(ValueError):
            NetTarget.parseTarget("tls:///tmp/opnet.sock")

    def test_netTargetParseTargetRejectsMissingScheme(self) -> None:
        with self.assertRaises(ValueError):
            NetTarget.parseTarget("localhost:1234")



class _FakeGrpclibServer:
    def __init__(self) -> None:
        self.startCalls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    async def start(self, *args, **kwargs) -> None:
        self.startCalls.append((args, kwargs))
        udsPath = kwargs.get("path")
        if isinstance(udsPath, str):
            with open(udsPath, "a", encoding="utf-8"):
                pass


class _FakeGrpcAioServer:
    def __init__(self, *, boundPort: int = 1) -> None:
        self.boundPort = boundPort
        self.insecureTargets: list[str] = []
        self.secureTargets: list[tuple[str, object]] = []
        self.startCalls = 0
        self._lastTarget = ""

    def add_insecure_port(self, target: str) -> int:
        self.insecureTargets.append(target)
        self._lastTarget = target
        return self.boundPort

    def add_secure_port(self, target: str, credentials: object) -> int:
        self.secureTargets.append((target, credentials))
        self._lastTarget = target
        return self.boundPort

    async def start(self) -> None:
        self.startCalls += 1
        if self._lastTarget.startswith("unix://"):
            path = self._lastTarget[len("unix://") :]
            with open(path, "a", encoding="utf-8"):
                pass


class NetTargetBindTests(unittest.IsolatedAsyncioTestCase):
    def test_withUdsModeReturnsCopy(self) -> None:
        original = NetTarget.parseTarget("unix:///tmp/test.sock")
        updated = original.withUdsMode(0o666)
        self.assertIsNot(original, updated)
        self.assertEqual(original.getUdsMode(), None)
        self.assertEqual(updated.getUdsMode(), 0o666)
        self.assertEqual(updated.getPath(), "/tmp/test.sock")

    def test_withUdsModeRejectsOutOfRange(self) -> None:
        target = NetTarget.parseTarget("unix:///tmp/test.sock")
        with self.assertRaises(ValueError):
            target.withUdsMode(0o1000)

    async def test_async_bindGrpclibServerUdsAppliesMode(self) -> None:
        fakeServer = _FakeGrpclibServer()
        with tempfile.TemporaryDirectory() as tempDir:
            udsPath = os.path.join(tempDir, "grpclib.sock")
            target = NetTarget.parseTarget(udsPath).withUdsMode(0o666)
            await target.async_bindGrpclibServer(fakeServer)
            self.assertEqual(len(fakeServer.startCalls), 1)
            args, kwargs = fakeServer.startCalls[0]
            self.assertEqual(args, ())
            self.assertEqual(kwargs.get("path"), udsPath)
            self.assertIsNone(kwargs.get("ssl"))
            mode = os.stat(udsPath).st_mode & 0o777
            self.assertEqual(mode, 0o666)

    async def test_async_bindGrpclibServerTcpPassesSslContext(self) -> None:
        fakeServer = _FakeGrpclibServer()
        target = NetTarget.parseTarget("tcp://127.0.0.1:50052")
        sslContext = object()
        await target.async_bindGrpclibServer(fakeServer, sslContext=sslContext)
        self.assertEqual(len(fakeServer.startCalls), 1)
        args, kwargs = fakeServer.startCalls[0]
        self.assertEqual(args, ("127.0.0.1", 50052))
        self.assertEqual(kwargs.get("ssl"), sslContext)

    async def test_async_bindGrpclibServerTlsRequiresSslContext(self) -> None:
        fakeServer = _FakeGrpclibServer()
        target = NetTarget.parseTarget("tls://127.0.0.1:50052")
        with self.assertRaises(RuntimeError):
            await target.async_bindGrpclibServer(fakeServer)

    async def test_async_bindGrpcAioServerUdsAppliesMode(self) -> None:
        fakeServer = _FakeGrpcAioServer(boundPort=50052)
        with tempfile.TemporaryDirectory() as tempDir:
            udsPath = os.path.join(tempDir, "grpcaio.sock")
            target = NetTarget.parseTarget(udsPath).withUdsMode(0o666)
            boundPort = await target.async_bindGrpcAioServer(fakeServer)
            self.assertEqual(boundPort, 50052)
            self.assertEqual(fakeServer.startCalls, 1)
            self.assertEqual(fakeServer.insecureTargets, [f"unix://{udsPath}"])
            mode = os.stat(udsPath).st_mode & 0o777
            self.assertEqual(mode, 0o666)

    async def test_async_bindGrpcAioServerTcpUsesSecurePortWhenProvided(self) -> None:
        fakeServer = _FakeGrpcAioServer(boundPort=443)
        target = NetTarget.parseTarget("tcp://127.0.0.1:50052")
        credentials = object()
        boundPort = await target.async_bindGrpcAioServer(
            fakeServer,
            serverCredentials=credentials,
        )
        self.assertEqual(boundPort, 443)
        self.assertEqual(fakeServer.startCalls, 1)
        self.assertEqual(fakeServer.insecureTargets, [])
        self.assertEqual(fakeServer.secureTargets, [("127.0.0.1:50052", credentials)])

    async def test_async_bindGrpcAioServerRaisesWhenBindFails(self) -> None:
        fakeServer = _FakeGrpcAioServer(boundPort=0)
        target = NetTarget.parseTarget("tcp://127.0.0.1:50052")
        with self.assertRaises(RuntimeError):
            await target.async_bindGrpcAioServer(fakeServer)
        self.assertEqual(fakeServer.startCalls, 0)

    async def test_async_bindGrpcAioServerTlsRequiresCredentials(self) -> None:
        fakeServer = _FakeGrpcAioServer(boundPort=443)
        target = NetTarget.parseTarget("tls://127.0.0.1:50052")
        with self.assertRaises(RuntimeError):
            await target.async_bindGrpcAioServer(fakeServer)

    def test_buildChannelForTargetTlsUsesPublicTrustByDefault(self) -> None:
        # The default TLS path configures ALPN on the context, so the double has to
        # tolerate attribute access rather than being a bare object().
        fakeSslContext = MagicMock()
        with patch(
            "lumecode.base.python.net.grpc_tls.ssl.create_default_context",
            return_value=fakeSslContext,
        ) as createDefaultContextMock, patch(
            "lumecode.base.python.net.grpc_tls.Channel",
        ) as channelMock:
            buildChannelForTarget("tls://127.0.0.1:50052")
        createDefaultContextMock.assert_called_once_with()
        self.assertEqual(createDefaultContextMock.call_args.kwargs, {})
        channelMock.assert_called_once_with(
            host="127.0.0.1",
            port=50052,
            ssl=fakeSslContext,
        )

    def test_buildChannelForTargetTlsUsesClientSslContext(self) -> None:
        fakeSslContext = object()
        with patch(
            "lumecode.base.python.net.grpc_tls.buildClientSslContext",
            return_value=fakeSslContext,
        ) as buildClientSslContextMock, patch(
            "lumecode.base.python.net.grpc_tls.Channel",
        ) as channelMock:
            buildChannelForTarget(
                "tls://127.0.0.1:50052",
                caCertPath="/tmp/ca.pem",
            )
        buildClientSslContextMock.assert_called_once_with(caCertPath="/tmp/ca.pem")
        channelMock.assert_called_once_with(
            host="127.0.0.1",
            port=50052,
            ssl=fakeSslContext,
        )

    def test_buildClientSslContextConfiguresHttp2Alpn(self) -> None:
        fakeContext = MagicMock()
        with patch(
            "lumecode.base.python.net.grpc_tls.ssl.create_default_context",
            return_value=fakeContext,
        ) as createDefaultContextMock:
            grpc_tls.buildClientSslContext(caCertPath="/tmp/ca.pem")

        createDefaultContextMock.assert_called_once_with(cafile="/tmp/ca.pem")
        fakeContext.set_alpn_protocols.assert_called_once_with(["h2"])

    def test_buildClientSslContextDefaultsToPublicTrust(self) -> None:
        """An unspecified bundle means the public web PKI, not the private root.

        This default used to be the Lumesof root, which contains one certificate and
        can only verify actgraph peers. Any caller dialling outside the cluster --
        a Cloud Run front door, say -- failed verification against a root that could
        never have issued the certificate being checked.
        """
        fakeContext = MagicMock()
        with patch(
            "lumecode.base.python.net.grpc_tls.ssl.create_default_context",
            return_value=fakeContext,
        ) as createDefaultContextMock:
            grpc_tls.buildClientSslContext(caCertPath="")

        createDefaultContextMock.assert_called_once_with()
        self.assertEqual(createDefaultContextMock.call_args.kwargs, {})

    def test_netLibraryImportsWithoutTheRunfilesLibrary(self) -> None:
        # The wheel has no `python` package. Under Bazel `python/` comes from
        # path entries that hold a `python` directory (`rules_python+` for
        # `python/runfiles`, and the `protobuf+` root), so a child without
        # those entries imports the package the way a wheel install does.
        program = """
import importlib
import importlib.util
import os
import sys
if importlib.util.find_spec("python") is not None:
    print("setup error: the python package is still importable")
    sys.exit(0)
from lumecode.base.python.net import grpc_tls
packageDir = os.path.dirname(grpc_tls.__file__)
for name in sorted(os.listdir(packageDir)):
    if name.endswith(".py") and not name.startswith("_"):
        importlib.import_module(f"lumecode.base.python.net.{name[:-3]}")
grpc_tls.buildClientSslContext(caCertPath="")
print("ok")
"""
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(
            entry for entry in sys.path if not os.path.isdir(os.path.join(entry, "python"))
        )
        result = subprocess.run(
            [sys.executable, "-c", program],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(
            result.returncode,
            0,
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}",
        )
        self.assertIn("ok", result.stdout.splitlines(), result.stdout)
        # No module imports the `python` package, even behind a try/except.
        # Names starting with `_` are skipped: `__init__.py`, and the
        # `_*_stage2_bootstrap.py` file Bazel puts beside the test in runfiles.
        packageDir = os.path.dirname(grpc_tls.__file__)
        sourceNames = sorted(
            name
            for name in os.listdir(packageDir)
            if name.endswith(".py") and not name.startswith("_")
        )
        self.assertIn("grpc_tls.py", sourceNames)
        for sourceName in sourceNames:
            with open(os.path.join(packageDir, sourceName), encoding="utf-8") as sourceFile:
                tree = ast.parse(sourceFile.read(), filename=sourceName)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    moduleNames = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    moduleNames = [node.module]
                else:
                    continue
                for moduleName in moduleNames:
                    self.assertFalse(
                        moduleName == "python" or moduleName.startswith("python."),
                        f"{sourceName} line {node.lineno} imports {moduleName}",
                    )

    def test_buildServerSslContextConfiguresHttp2Alpn(self) -> None:
        fakeContext = MagicMock()
        with patch(
            "lumecode.base.python.net.grpc_tls.ssl.SSLContext",
            return_value=fakeContext,
        ) as sslContextCtor:
            grpc_tls.buildServerSslContext(
                certPath="/tmp/server.crt",
                keyPath="/tmp/server.key",
            )

        sslContextCtor.assert_called_once_with(grpc_tls.ssl.PROTOCOL_TLS_SERVER)
        fakeContext.load_cert_chain.assert_called_once_with(
            "/tmp/server.crt",
            "/tmp/server.key",
        )
        fakeContext.set_alpn_protocols.assert_called_once_with(["h2"])


if __name__ == "__main__":
    unittest.main()
