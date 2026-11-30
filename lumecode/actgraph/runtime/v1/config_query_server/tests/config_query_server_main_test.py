import argparse
import asyncio
from contextlib import contextmanager
import io
import json
import logging
import os
import unittest
from unittest.mock import AsyncMock, patch, sentinel

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.config_query_server import config_query_server_main


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _captureConfigQueryServerMainLogs(level: int = logging.INFO):
    targetLogger = logging.getLogger(
        "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_main"
    )
    handler = _CaptureHandler()
    previousLevel = targetLogger.level
    previousPropagate = targetLogger.propagate
    targetLogger.addHandler(handler)
    targetLogger.setLevel(level)
    targetLogger.propagate = False
    try:
        yield handler
    finally:
        targetLogger.removeHandler(handler)
        targetLogger.setLevel(previousLevel)
        targetLogger.propagate = previousPropagate


class _FakeHealthService:
    def __init__(self) -> None:
        self.liveCalls = 0
        self.readyCalls = 0
        self.shutdownCalls = 0

    async def async_setLive(self) -> None:
        self.liveCalls += 1

    async def async_setReady(self) -> None:
        self.readyCalls += 1

    async def async_markShutdown(self) -> None:
        self.shutdownCalls += 1


class _FakeServer:
    def __init__(self, services) -> None:
        self.services = services
        self.startCall = None
        self.closeCalls = 0
        self.waitClosedCalls = 0

    async def start(self, host=None, port=None, path=None, ssl=None) -> None:
        self.startCall = {
            "host": host,
            "port": port,
            "path": path,
            "ssl": ssl,
        }

    async def wait_closed(self) -> None:
        self.waitClosedCalls += 1

    def close(self) -> None:
        self.closeCalls += 1


class ConfigQueryServerMainTests(unittest.TestCase):
    def _buildArgs(self, **overrides) -> argparse.Namespace:
        values = {
            "bind": "127.0.0.1:50074",
            "manifest_bundle_path": "/tmp/manifest-bundle.yaml",
        }
        values.update(overrides)
        return argparse.Namespace(**values)

    def _runServerWithMocks(self, args: argparse.Namespace) -> dict[str, object]:
        state: dict[str, object] = {}
        fakeHealthService = _FakeHealthService()

        def _buildServer(services):
            server = _FakeServer(services)
            state["server"] = server
            return server

        with (
            patch.object(
                config_query_server_main,
                "buildSnapshotFromManifestBundle",
                return_value=sentinel.snapshot,
            ) as buildSnapshotMock,
            patch.object(
                config_query_server_main,
                "ClusterConfigService",
                return_value=sentinel.service,
            ) as serviceCtor,
            patch.object(
                config_query_server_main,
                "StandardGrpcHealthService",
                return_value=fakeHealthService,
            ),
            patch.object(config_query_server_main, "Server", side_effect=_buildServer),
        ):
            asyncio.run(config_query_server_main.async_runServer(args))

        return {
            "buildSnapshotMock": buildSnapshotMock,
            "serviceCtor": serviceCtor,
            "healthService": fakeHealthService,
            "server": state["server"],
        }

    def test_missingManifestBundlePathFailsWithSystemExit(self) -> None:
        with self.assertRaises(SystemExit):
            config_query_server_main.main(["--bind=127.0.0.1:50074"])

    def test_invalidBindTargetFailsWithSystemExit(self) -> None:
        args = self._buildArgs(bind="tcp://127.0.0.1")

        with self.assertRaises(SystemExit):
            asyncio.run(config_query_server_main.async_runServer(args))

    def test_snapshotBuilderUsesProvidedManifestBundlePath(self) -> None:
        args = self._buildArgs(manifest_bundle_path="/tmp/config-query-server-bundle.yaml")

        result = self._runServerWithMocks(args)

        result["buildSnapshotMock"].assert_called_once_with("/tmp/config-query-server-bundle.yaml")

    def test_clusterConfigServiceReceivesBuiltSnapshot(self) -> None:
        args = self._buildArgs()

        result = self._runServerWithMocks(args)

        result["serviceCtor"].assert_called_once_with(snapshot=sentinel.snapshot)

    def test_serverStartsOnTcpBind(self) -> None:
        args = self._buildArgs(bind="0.0.0.0:50074")

        result = self._runServerWithMocks(args)

        self.assertEqual(
            result["server"].startCall,
            {
                "host": "0.0.0.0",
                "port": 50074,
                "path": None,
                "ssl": None,
            },
        )

    def test_serverStartsOnUdsBind(self) -> None:
        args = self._buildArgs(bind="unix:///tmp/config-query-server.sock")

        result = self._runServerWithMocks(args)

        self.assertEqual(
            result["server"].startCall,
            {
                "host": None,
                "port": None,
                "path": "/tmp/config-query-server.sock",
                "ssl": None,
            },
        )

    def test_healthServiceTransitionsToLiveAndReady(self) -> None:
        args = self._buildArgs()

        result = self._runServerWithMocks(args)

        self.assertEqual(result["healthService"].liveCalls, 1)
        self.assertEqual(result["healthService"].readyCalls, 1)

    def test_shutdownClosesServerCleanly(self) -> None:
        args = self._buildArgs()

        result = self._runServerWithMocks(args)

        self.assertEqual(result["healthService"].shutdownCalls, 1)
        self.assertEqual(result["server"].closeCalls, 1)
        self.assertEqual(result["server"].waitClosedCalls, 2)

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

    def test_mainReturnsCleanlyAfterTheServerStops(self) -> None:
        # main() used to end in `finally: otelLogRuntime.close()`.
        # configureOtelLogExportFromEnv returns None whenever no OTLP endpoint
        # env is set -- which is every deployment of this service -- and
        # OtelLogRuntime has no close() even when one is returned, so every
        # shutdown ended in AttributeError. No existing test caught it because
        # the only test that called main() tripped argparse's own SystemExit
        # before the try block was entered.
        self._saveRootLogger()
        args = self._buildArgs()

        with (
            patch.object(
                config_query_server_main.argparse.ArgumentParser,
                "parse_args",
                return_value=args,
            ),
            patch.object(
                config_query_server_main,
                "async_runServer",
                new=AsyncMock(),
            ) as asyncRunServer,
        ):
            config_query_server_main.main([])

        asyncRunServer.assert_awaited_once_with(args)

    def test_mainPropagatesServerFailureUnmasked(self) -> None:
        # The other half of the same bug: an exception raised by the server used
        # to be replaced by the AttributeError from the finally block, so the
        # real cause never reached the logs.
        self._saveRootLogger()
        args = self._buildArgs()

        with (
            patch.object(
                config_query_server_main.argparse.ArgumentParser,
                "parse_args",
                return_value=args,
            ),
            patch.object(
                config_query_server_main,
                "async_runServer",
                new=AsyncMock(side_effect=RuntimeError("snapshot build failed")),
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "snapshot build failed"):
                config_query_server_main.main([])

    def test_mainInstallsJsonStdoutLoggingWithServiceIdentity(self) -> None:
        # Asserted through the installed handler rather than through a mocked
        # configureServiceLogging call: what matters downstream is that a real
        # record carries service.name, not that a keyword was passed.
        self._saveRootLogger()
        logging.getLogger().handlers = []
        args = self._buildArgs()

        stream = io.StringIO()
        with (
            patch("sys.stdout", stream),
            patch.dict("os.environ", {}, clear=True),
            patch.object(
                config_query_server_main.argparse.ArgumentParser,
                "parse_args",
                return_value=args,
            ),
            patch.object(
                config_query_server_main,
                "async_runServer",
                new=AsyncMock(),
            ),
        ):
            config_query_server_main.main([])
            logging.getLogger("lumeflow.config_query_server_main_test").info("hello")
            lumesof_logging.flushRootLogHandlers()

        payloads = [
            json.loads(line)
            for line in stream.getvalue().splitlines()
            if line.strip()
            and json.loads(line).get("logger")
            == "lumeflow.config_query_server_main_test"
        ]
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]["severity"], "INFO")
        self.assertEqual(payloads[0]["message"], "hello")
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "config-query-server")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            f"config-query-server:{os.getpid()}",
        )

    def test_asyncRunServerLogsStructuredListeningFields(self) -> None:
        args = self._buildArgs(bind="0.0.0.0:50074")

        with _captureConfigQueryServerMainLogs() as captureHandler:
            self._runServerWithMocks(args)

        listeningRecord = next(
            record
            for record in captureHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == "lumeflow.config_query_server.listening"
        )
        self.assertEqual(listeningRecord.__dict__["bind"], "0.0.0.0:50074")
        self.assertEqual(listeningRecord.__dict__["transport"], "tcp")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
