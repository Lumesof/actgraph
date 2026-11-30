import argparse
import io
import json
import logging
import os
from contextlib import ExitStack
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor import executor_control_server_main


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


class ExecutorControlServerMainTests(unittest.IsolatedAsyncioTestCase):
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

    def _buildArgs(self, **overrides) -> argparse.Namespace:
        values = {
            "bind": "127.0.0.1:50071",
            "db_url": "cockroachdb+asyncpg://",
            "config_service_target": "",
            # The tests built on this fixture exercise the Kubernetes executor
            # path, which is the only controller mode: there is no flag to
            # select another. The local backend is a development harness rather
            # than something a deployed Executor Control can be asked to become.
            "tls_cert_path": "",
            "tls_key_path": "",
            "tls_ca_cert_path": "",
        }
        values.update(overrides)
        return argparse.Namespace(**values)

    async def _async_runServerWithMocks(
        self,
        args: argparse.Namespace,
    ) -> dict[str, object]:
        fakeEngine = MagicMock()
        fakeEngine.dispose = AsyncMock()
        fakeSessionMaker = MagicMock()
        fakeExecutorController = MagicMock()
        fakeService = MagicMock()
        fakeService.async_close = AsyncMock()
        fakeHealthService = MagicMock()
        fakeHealthService.async_setLive = AsyncMock()
        fakeHealthService.async_markShutdown = AsyncMock()
        fakeMonitor = MagicMock()
        fakeMonitor.start = MagicMock()
        fakeMonitor.async_close = AsyncMock()
        fakeServer = _FakeServer()
        # Made to raise rather than recorded: Executor Control ships its logs as
        # JSON on stdout now, and an OTLP export configured during startup would
        # be a dial to a collector the cluster no longer runs.
        configureOtelLogExport = MagicMock(
            side_effect=AssertionError(
                "async_runServer must not configure an OTLP log export."
            )
        )

        patches = [
            patch.object(executor_control_server_main, "createAsyncEngine", return_value=fakeEngine),
            patch.object(executor_control_server_main, "async_sessionmaker", return_value=fakeSessionMaker),
            patch.object(
                executor_control_server_main.lumesof_logging,
                "configureOtelLogExport",
                configureOtelLogExport,
            ),
            # The controller builder rather than the controller class: building
            # a real Kubernetes controller would load a kubeconfig, and the wiring
            # under test here is what `async_runServer` does with whatever it gets
            # back.
            patch.object(
                executor_control_server_main,
                "_buildKubernetesController",
                return_value=(
                    fakeExecutorController,
                    {
                        "type": "kubernetes",
                        "kubernetes_namespace": "lumeflow-operators",
                    },
                ),
            ),
            patch.object(
                executor_control_server_main,
                "ExecutorControlService",
                return_value=fakeService,
            ),
            patch.object(
                executor_control_server_main,
                "StandardGrpcHealthService",
                return_value=fakeHealthService,
            ),
            patch.object(
                executor_control_server_main,
                "ReadinessMonitor",
                return_value=fakeMonitor,
            ),
            patch.object(executor_control_server_main, "Server", return_value=fakeServer),
        ]

        with ExitStack() as stack:
            createAsyncEngine = stack.enter_context(patches[0])
            asyncSessionMaker = stack.enter_context(patches[1])
            stack.enter_context(patches[2])
            buildKubernetesController = stack.enter_context(patches[3])
            executorControlService = stack.enter_context(patches[4])
            healthServiceCtor = stack.enter_context(patches[5])
            readinessMonitorCtor = stack.enter_context(patches[6])
            serverCtor = stack.enter_context(patches[7])
            await executor_control_server_main.async_runServer(args)

        return {
            "fakeServer": fakeServer,
            "fakeService": fakeService,
            "fakeHealthService": fakeHealthService,
            "fakeMonitor": fakeMonitor,
            "fakeEngine": fakeEngine,
            "configureOtelLogExport": configureOtelLogExport,
            "createAsyncEngine": createAsyncEngine,
            "asyncSessionMaker": asyncSessionMaker,
            "buildKubernetesController": buildKubernetesController,
            "fakeExecutorController": fakeExecutorController,
            "executorControlService": executorControlService,
            "healthServiceCtor": healthServiceCtor,
            "readinessMonitorCtor": readinessMonitorCtor,
            "serverCtor": serverCtor,
        }

    async def test_asyncRunServerWiresExecutorControlService(self) -> None:
        args = self._buildArgs()

        result = await self._async_runServerWithMocks(args)

        result["buildKubernetesController"].assert_called_once_with(args)
        result["executorControlService"].assert_called_once_with(
            result["fakeExecutorController"],
            session_maker=result["asyncSessionMaker"].return_value,
            controllerConfig={
                "type": "kubernetes",
                "kubernetes_namespace": "lumeflow-operators",
            },
        )
        result["healthServiceCtor"].assert_called_once_with()
        result["serverCtor"].assert_called_once_with(
            [result["fakeService"], result["fakeHealthService"]]
        )
        self.assertEqual(result["fakeServer"].startHost, "127.0.0.1")
        self.assertEqual(result["fakeServer"].startPort, 50071)
        self.assertIsNone(result["fakeServer"].startPath)
        self.assertTrue(result["fakeServer"].closed)
        self.assertEqual(result["fakeServer"].waitClosedCalls, 2)
        result["fakeHealthService"].async_setLive.assert_awaited_once_with()
        result["fakeHealthService"].async_markShutdown.assert_awaited_once_with()
        result["fakeMonitor"].start.assert_called_once_with()
        result["fakeMonitor"].async_close.assert_awaited_once_with()
        result["fakeService"].async_close.assert_awaited_once_with()
        result["fakeEngine"].dispose.assert_awaited_once_with()
        result["configureOtelLogExport"].assert_not_called()

    async def test_startupReadsNothingFromConfigService(self) -> None:
        # Executor Control resolved exactly one config key --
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
            hasattr(executor_control_server_main, "async_getRequiredStringConfigValue")
        )
        self.assertFalse(
            hasattr(executor_control_server_main, "_async_resolveRequiredTarget")
        )

    async def test_startupSucceedsWithoutConfigServiceTarget(self) -> None:
        # This used to raise SystemExit: with no --config-service-target there
        # was nowhere to resolve the required otel.lumeflow_logs_target from.
        args = self._buildArgs(config_service_target="")

        result = await self._async_runServerWithMocks(args)

        result["executorControlService"].assert_called_once()
        self.assertTrue(result["fakeServer"].closed)

    def test_mainParsesArgsAndRunsServer(self) -> None:
        args = self._buildArgs()

        # configureServiceLogging mutates the process-wide root logger; restore
        # both the level and the handler list so this test cannot change what
        # any other test sees.
        self._saveRootLogger()

        with (
            patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "DEBUG"}),
            patch.object(
                executor_control_server_main.argparse.ArgumentParser,
                "parse_args",
                return_value=args,
            ),
            patch.object(
                executor_control_server_main,
                "async_runServer",
                new=AsyncMock(),
            ) as asyncRunServer,
        ):
            executor_control_server_main.main([])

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
                executor_control_server_main.argparse.ArgumentParser,
                "parse_args",
                return_value=args,
            ),
            patch.object(
                executor_control_server_main,
                "async_runServer",
                new=AsyncMock(),
            ),
        ):
            executor_control_server_main.main([])
            logging.getLogger("lumeflow.executor_control_server_main_test").info("hello")
            lumesof_logging.flushRootLogHandlers()

        payloads = [
            json.loads(line)
            for line in stream.getvalue().splitlines()
            if line.strip()
            and json.loads(line).get("logger")
            == "lumeflow.executor_control_server_main_test"
        ]
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]["severity"], "INFO")
        self.assertEqual(payloads[0]["message"], "hello")
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "executor-control")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            f"executor-control:{os.getpid()}",
        )

    def test_mainHasNoExecutorTypeFlag(self) -> None:
        # The real parser, not a fabricated Namespace: the assertion is that
        # argparse no longer defines the attribute at all, and a Namespace built
        # by hand would trivially lack it.
        self._saveRootLogger()

        with patch.object(
            executor_control_server_main,
            "async_runServer",
            new=AsyncMock(),
        ) as asyncRunServer:
            executor_control_server_main.main([])

        parsedArgs = asyncRunServer.await_args.args[0]
        # Kubernetes is the only controller mode; there is no flag to pick one.
        self.assertFalse(hasattr(parsedArgs, "executor_type"))


if __name__ == "__main__":
    unittest.main()
