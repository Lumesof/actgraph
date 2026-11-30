import argparse
import io
import json
import logging
import asyncio
import os
import unittest
import uuid
from unittest.mock import AsyncMock, patch, sentinel

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.flow_server import flow_server_main
from lumecode.actgraph.runtime.v1.flow_server.security_controller_client import (
    IDENTITY_TOKEN_PATH_DEFAULT,
)


class _RecordingFlowService:
    """Stands in for `FlowServerService` and records what main asked of it.

    A real object rather than a sentinel or a `Mock`: `async_runServer` now
    starts the identity reconciliation loop before readiness, and an object that
    answers every attribute would confirm the call happened without confirming
    it is the call that exists. The counter is what
    `test_mainStartsTheIdentityReconciliationLoopBeforeReadiness` asserts on.
    """

    def __init__(
        self,
        events: list[str] | None = None,
        *,
        hangOnClose: bool = False,
        closeError: BaseException | None = None,
        cleanupCancellationDeferralSeconds: float = 30.0,
    ) -> None:
        self.reportLiveJobsLoopStarts = 0
        self.debugHoldGcLoopStarts = 0
        self.closeCalls = 0
        # Shared with the fake channels so the shutdown *order* is assertable:
        # `async_close` drains detached cleanups that are still calling on the
        # OpNet and executor channels, so it has to run while they are open.
        self.events = events if events is not None else []
        # The two ways a real `async_close` misbehaves. It stops the
        # ReportLiveJobs loop first, and that loop's report is a deadline-less
        # RPC to the Security Controller, so a half-dead peer hangs it; and
        # anything under it -- the drain, the client close -- can raise.
        self._hangOnClose = hangOnClose
        self._closeError = closeError
        # The real service exposes this as a read-only property and
        # `flow_server_main` bounds its close with it.
        self.cleanupCancellationDeferralSeconds = cleanupCancellationDeferralSeconds
        self.closeReleased = asyncio.Event()

    async def async_startReportLiveJobsLoop(self) -> None:
        self.reportLiveJobsLoopStarts += 1

    async def async_startDebugHoldGcLoop(self) -> None:
        self.debugHoldGcLoopStarts += 1

    async def async_close(self) -> None:
        self.closeCalls += 1
        self.events.append("service.close")
        if self._closeError is not None:
            raise self._closeError
        if self._hangOnClose:
            # Never set by anyone: this is the half-dead peer, and the only
            # thing that ends the wait is the bound in `flow_server_main`.
            await self.closeReleased.wait()


class _FakeEngine:
    def __init__(self) -> None:
        self.disposed = False

    async def dispose(self) -> None:
        self.disposed = True


class _FakeChannel:
    def __init__(self, *, target="", caCertPath="", events=None) -> None:
        self.target = target
        self.caCertPath = caCertPath
        self.closed = False
        self.events = events if events is not None else []

    def close(self) -> None:
        self.closed = True
        self.events.append("channel.close")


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


class FlowServerMainTests(unittest.TestCase):
    def _buildArgs(self, **overrides) -> argparse.Namespace:
        values = {
            "bind": "127.0.0.1:50070",
            "db_url": "cockroachdb+asyncpg://",
            "cluster_id": str(uuid.uuid4()),
            "opnet_manager_target": "127.0.0.1:50053",
            "executor_control_target": "127.0.0.1:50071",
            "opnet_controller_target": "tcp://127.0.0.1:50052",
            "sidecar_braft_substrate_target": "",
            "sidecar_braft_control_target": "",
            "config_service_target": "",
            "sidecar_log_level": "",
            "tls_cert_path": "",
            "tls_key_path": "",
            "tls_ca_cert_path": "",
            # Every field the parser produces, because `main` reads the
            # namespace directly and a fixture missing one is a shape the real
            # parser never returns.
            "security_controller_target": "",
            "cluster_default_workload_identity": "",
            "identity_token_path": IDENTITY_TOKEN_PATH_DEFAULT,
            "debug_hold_gc_interval_seconds": (
                flow_server_main.DEFAULT_DEBUG_HOLD_GC_INTERVAL_SECONDS
            ),
        }
        values.update(overrides)
        return argparse.Namespace(**values)

    def _runServerWithMocks(
        self,
        args: argparse.Namespace,
        *,
        service: "_RecordingFlowService | None" = None,
        runTimeoutSeconds: float = 60.0,
    ):
        fake_engine = _FakeEngine()
        fake_channels = []
        state = {}
        shutdownEvents: list[str] = []
        if service is None:
            service = _RecordingFlowService(events=shutdownEvents)
        else:
            shutdownEvents = service.events
        opnet_stub = object()
        executor_stub = object()

        def _buildChannel(*, target="", caCertPath=""):
            channel = _FakeChannel(
                target=target, caCertPath=caCertPath, events=shutdownEvents
            )
            fake_channels.append(channel)
            return channel

        def _buildServer(services):
            server = _FakeServer(services)
            state["server"] = server
            return server

        with (
            patch.object(flow_server_main, "createAsyncEngine", return_value=fake_engine),
            patch.object(flow_server_main, "async_sessionmaker", return_value=sentinel.session_maker),
            patch.object(flow_server_main, "buildChannelForTarget", side_effect=_buildChannel),
            # Patched to assert it is never reached. Flow Server ships its logs
            # as JSON on stdout now, and an OTLP export configured here would be
            # a dial to a collector the cluster no longer runs.
            patch.object(
                flow_server_main.lumesof_logging,
                "configureOtelLogExport",
                side_effect=AssertionError(
                    "async_runServer must not configure an OTLP log export."
                ),
            ) as configureOtelLogExport,
            patch.object(
                flow_server_main.opnet_controller_grpc,
                "OpNetManagerServiceStub",
                return_value=opnet_stub,
            ) as opnet_stub_ctor,
            patch.object(
                flow_server_main.executor_control_service_grpc,
                "ExecutorControlServiceStub",
                return_value=executor_stub,
            ) as executor_stub_ctor,
            patch.object(
                flow_server_main,
                "FlowServerService",
                return_value=service,
            ) as flow_service_ctor,
            patch.object(flow_server_main, "Server", side_effect=_buildServer),
        ):
            # Bounded so that a shutdown path which fails to bound itself
            # fails this test instead of hanging the whole target.
            async def _async_runBounded() -> None:
                await asyncio.wait_for(
                    flow_server_main.async_runServer(args),
                    timeout=runTimeoutSeconds,
                )

            asyncio.run(_async_runBounded())

        return {
            "engine": fake_engine,
            "channels": fake_channels,
            "server": state["server"],
            "opnet_stub": opnet_stub,
            "executor_stub": executor_stub,
            "opnet_stub_ctor": opnet_stub_ctor,
            "executor_stub_ctor": executor_stub_ctor,
            "configureOtelLogExport": configureOtelLogExport,
            "flow_service_ctor": flow_service_ctor,
            "flow_service": flow_service_ctor.return_value,
            "shutdownEvents": shutdownEvents,
        }

    def test_missingExecutorTargetRaisesSystemExit(self):
        args = self._buildArgs(executor_control_target=None)

        with self.assertRaisesRegex(SystemExit, "--executor-control-target must be provided."):
            asyncio.run(flow_server_main.async_runServer(args))

    def test_missingOpnetControllerTargetFailsStartupRatherThanUsingTheManagerTarget(self):
        # The manager listens on a control-plane-only port no sidecar may
        # reach (substrate design §16), so there is no fallback to it.
        args = self._buildArgs(
            opnet_manager_target="10.0.0.5:50053",
            opnet_controller_target=None,
            config_service_target="",
        )

        with self.assertRaisesRegex(SystemExit, "--opnet-controller-target must be provided"):
            asyncio.run(flow_server_main.async_runServer(args))

    def test_serviceWiringProvidesOpnetAndExecutorStubs(self):
        args = self._buildArgs()

        result = self._runServerWithMocks(args)
        kwargs = result["flow_service_ctor"].call_args.kwargs

        self.assertIs(kwargs["opnet_manager_client"], result["opnet_stub"])
        self.assertIs(kwargs["executor_control_client"], result["executor_stub"])
        # No CAS channel is opened at all: Flow Server resolves no CAS reference
        # and packages no payload, so a third channel here would be a dial to a
        # service this process never speaks to.
        self.assertEqual(len(result["channels"]), 2)
        self.assertTrue(result["channels"][0].closed)
        self.assertTrue(result["channels"][1].closed)
        self.assertEqual(result["channels"][0].target, "tcp://127.0.0.1:50053")
        self.assertEqual(result["channels"][1].target, "tcp://127.0.0.1:50071")
        self.assertTrue(result["engine"].disposed)

    def test_shutdownClosesTheServiceBeforeTheChannels(self):
        # The service's `async_close` stops the loops and drains the detached
        # cleanups, and those cleanups are in-flight `Destroy`/`DeleteNodes`
        # calls on the OpNet and executor channels. If the shutdown path closes
        # the channels first -- or never calls `async_close` at all, which is
        # what this pins -- the drain has nothing left to drain on.
        args = self._buildArgs()

        result = self._runServerWithMocks(args)

        self.assertEqual(result["flow_service"].closeCalls, 1)
        self.assertEqual(
            result["shutdownEvents"],
            ["service.close", "channel.close", "channel.close"],
        )

    def test_shutdownClosesTheChannelsWhenTheServiceCloseHangs(self) -> None:
        # The half-dead Security Controller. `async_close` stops the
        # ReportLiveJobs loop first, and that report is an RPC with no
        # per-call deadline, so an unbounded `await service.async_close()`
        # holds the process in shutdown forever -- the channels never close and
        # the engine is never disposed. The bound is the service's own cleanup
        # deferral, small here so the test spends it rather than 30 s.
        args = self._buildArgs()
        service = _RecordingFlowService(
            hangOnClose=True, cleanupCancellationDeferralSeconds=0.2
        )

        result = self._runServerWithMocks(
            args, service=service, runTimeoutSeconds=5.0
        )

        self.assertEqual(service.closeCalls, 1)
        self.assertTrue(result["channels"][0].closed)
        self.assertTrue(result["channels"][1].closed)
        self.assertTrue(result["engine"].disposed)
        # The close still got its turn before the channels: the ordering the
        # drain depends on survives the bound.
        self.assertEqual(
            result["shutdownEvents"],
            ["service.close", "channel.close", "channel.close"],
        )

    def test_shutdownClosesTheChannelsWhenTheServiceCloseRaises(self) -> None:
        # Anything under `async_close` can raise -- the drain, the Security
        # Controller client close. Without the `finally` the exception escapes
        # the shutdown path and the two channels and the engine are left open
        # in a process that is on its way out.
        args = self._buildArgs()
        service = _RecordingFlowService(
            closeError=RuntimeError("security controller client close failed")
        )

        result = self._runServerWithMocks(
            args, service=service, runTimeoutSeconds=5.0
        )

        self.assertEqual(service.closeCalls, 1)
        self.assertTrue(result["channels"][0].closed)
        self.assertTrue(result["channels"][1].closed)
        self.assertTrue(result["engine"].disposed)
        self.assertEqual(
            result["shutdownEvents"],
            ["service.close", "channel.close", "channel.close"],
        )

    def test_startupConfiguresNoOtelLogExport(self) -> None:
        # The point of no return for the collector removal: startup must not
        # resolve or dial an OTLP endpoint even when a config service is
        # reachable. _runServerWithMocks makes any call raise, so reaching the
        # end of async_runServer is the assertion; the call count is asserted
        # too so a future export cannot hide behind a swallowed exception.
        args = self._buildArgs(config_service_target="tcp://config-service.example:50074")

        with patch.object(
            flow_server_main,
            "async_getRequiredStringConfigValue",
            new=AsyncMock(
                side_effect=[
                    "debug",
                    "tcp://config-opnet-controller.example:30052",
                    "tcp://config-substrate-node.example:30062",
                ]
            ),
        ) as asyncGetRequiredStringConfigValue:
            result = self._runServerWithMocks(args)

        result["configureOtelLogExport"].assert_not_called()
        readKeys = [
            call.kwargs["key"]
            for call in asyncGetRequiredStringConfigValue.await_args_list
        ]
        self.assertNotIn("otel.lumeflow_logs_target", readKeys)
        self.assertIsNotNone(result["flow_service_ctor"].call_args)
        self.assertNotIn(
            "sidecarOtelLogsEndpoint",
            result["flow_service_ctor"].call_args.kwargs,
        )

    def test_sidecarLogLevelPassesThroughToService(self) -> None:
        args = self._buildArgs(sidecar_log_level="warn")
        result = self._runServerWithMocks(args)
        kwargs = result["flow_service_ctor"].call_args.kwargs
        self.assertEqual(kwargs["sidecarLogLevel"], "WARN")

    def test_braftSidecarTargetsPassThroughToService(self) -> None:
        args = self._buildArgs(
            sidecar_braft_substrate_target="127.0.0.1:30051",
            sidecar_braft_control_target="tcp://127.0.0.1:30053",
        )
        result = self._runServerWithMocks(args)
        kwargs = result["flow_service_ctor"].call_args.kwargs
        self.assertEqual(kwargs["sidecarBraftSubstrateTarget"], "tcp://127.0.0.1:30051")
        self.assertEqual(kwargs["sidecarBraftControlTarget"], "tcp://127.0.0.1:30053")

    def test_explicitOverridesBeatConfigService(self) -> None:
        args = self._buildArgs(
            config_service_target="tcp://config-service.example:50074",
            sidecar_log_level="INFO",
            opnet_controller_target="tcp://explicit-opnet-controller.example:30052",
        )

        with patch.object(
            flow_server_main,
            "async_getRequiredStringConfigValue",
            new=AsyncMock(
                side_effect=["tcp://config-substrate-node.example:30062"]
            ),
        ) as asyncGetRequiredStringConfigValue:
            result = self._runServerWithMocks(args)

        # One optional-string read: the substrate node control target. The two
        # operator Docker log-driver keys are no longer read by anyone, and
        # neither is otel.lumeflow_logs_target.
        self.assertEqual(asyncGetRequiredStringConfigValue.await_count, 1)
        self.assertEqual(
            result["flow_service_ctor"].call_args.kwargs["sidecarLogLevel"],
            "INFO",
        )
        self.assertEqual(
            result["flow_service_ctor"].call_args.kwargs["opnetControllerTarget"],
            "tcp://explicit-opnet-controller.example:30052",
        )

    def test_bareConfigServiceTargetIsNormalizedBeforeServiceConstruction(self) -> None:
        args = self._buildArgs(
            config_service_target="config-query-server:50074",
            sidecar_log_level="DEBUG",
            opnet_controller_target="tcp://explicit-opnet-controller.example:30052",
        )

        with patch.object(
            flow_server_main,
            "async_getRequiredStringConfigValue",
            new=AsyncMock(
                side_effect=["tcp://config-substrate-node.example:30062"]
            ),
        ) as asyncGetRequiredStringConfigValue:
            result = self._runServerWithMocks(args)

        self.assertEqual(asyncGetRequiredStringConfigValue.await_count, 1)
        self.assertEqual(
            result["flow_service_ctor"].call_args.kwargs["configServiceTarget"],
            "tcp://config-query-server:50074",
        )

    def test_configServiceResolvesRemainingTargetsWhenOverridesAbsent(self) -> None:
        args = self._buildArgs(
            config_service_target="tcp://config-service.example:50074",
            opnet_controller_target=None,
        )

        with patch.object(
            flow_server_main,
            "async_getRequiredStringConfigValue",
            new=AsyncMock(
                side_effect=[
                    "debug",
                    "tcp://config-opnet-controller.example:30052",
                    "tcp://config-substrate-node.example:30062",
                ]
            ),
        ) as asyncGetRequiredStringConfigValue:
            result = self._runServerWithMocks(args)

        # Three, not five. `otel.lumeflow_logs_target` was read twice -- once
        # for this process's own exporter and once for the sidecar's -- and
        # neither read exists now that both log to stdout. The count is
        # asserted as well as the individual keys so an accidentally re-added
        # read shows up here rather than shifting every index below it
        # silently. `otel.operator_log_level` stays: it is a level, not an
        # address, and the sidecar still needs it.
        self.assertEqual(asyncGetRequiredStringConfigValue.await_count, 3)
        self.assertEqual(
            asyncGetRequiredStringConfigValue.await_args_list[0].kwargs,
            {
                "configServiceTarget": "tcp://config-service.example:50074",
                "key": "otel.operator_log_level",
                "caCertPath": "",
            },
        )
        self.assertEqual(
            asyncGetRequiredStringConfigValue.await_args_list[1].kwargs,
            {
                "configServiceTarget": "tcp://config-service.example:50074",
                "key": "opnet.operator_target",
                "caCertPath": "",
            },
        )
        self.assertEqual(
            asyncGetRequiredStringConfigValue.await_args_list[2].kwargs,
            {
                "configServiceTarget": "tcp://config-service.example:50074",
                "key": "opnet.substrate.node_control_target",
                "caCertPath": "",
            },
        )
        self.assertEqual(
            result["flow_service_ctor"].call_args.kwargs["opnetControllerTarget"],
            "tcp://config-opnet-controller.example:30052",
        )
        self.assertEqual(
            result["flow_service_ctor"].call_args.kwargs["sidecarBraftSubstrateTarget"],
            "tcp://config-substrate-node.example:30062",
        )

    def test_startupSucceedsWithoutConfigServiceTarget(self) -> None:
        # This used to raise SystemExit: otel.lumeflow_logs_target was resolved
        # as a required value, and with no --config-service-target there was
        # nowhere to resolve it from. Nothing here is required from the config
        # service any more, so a flow-server started with neither the flag nor
        # a reachable config service now comes up.
        args = self._buildArgs(config_service_target="")

        result = self._runServerWithMocks(args)

        kwargs = result["flow_service_ctor"].call_args.kwargs
        self.assertEqual(kwargs["configServiceTarget"], "")
        self.assertEqual(kwargs["sidecarLogLevel"], "")
        self.assertEqual(kwargs["sidecarBraftSubstrateTarget"], "")

    def test_configServiceFailureFailsStartup(self) -> None:
        # Still fatal, but now for otel.operator_log_level -- a verbosity
        # setting the sidecar needs -- rather than for a collector address.
        args = self._buildArgs(
            config_service_target="tcp://config-service.example:50074",
        )

        with patch.object(
            flow_server_main,
            "async_getRequiredStringConfigValue",
            new=AsyncMock(
                side_effect=flow_server_main.ConfigQueryClientError(
                    "missing otel.operator_log_level key"
                )
            ),
        ):
            with self.assertRaisesRegex(
                SystemExit, "missing otel.operator_log_level key"
            ):
                asyncio.run(flow_server_main.async_runServer(args))

    def test_startupWarnsOnceThatWorkloadIdentityIsDisabled(self) -> None:
        """One WARNING per process, naming the posture the cluster is in.

        Operators run in the one legacy operator namespace under the one
        unprivileged ServiceAccount, and nothing admits a job. That is a working
        cluster rather than a fault, so it is a warning and not an error -- but
        it is a different security posture from the one the design describes, so
        it is stated at startup rather than inferred from an absent flag.

        Asserted on the structured `event` rather than on the message text: the
        event is the field a log query keys on, and a message reworded in prose
        must not silently stop being findable.
        """
        with self.assertLogs(flow_server_main.__name__, level="WARNING") as captured:
            self._runServerWithMocks(self._buildArgs())
        matching = [
            record
            for record in captured.records
            if getattr(record, lumesof_logging.EVENT, "")
            == flow_server_main.WORKLOAD_IDENTITY_DISABLED_EVENT
        ]
        self.assertEqual(len(matching), 1)
        self.assertEqual(
            matching[0].getMessage(),
            flow_server_main.WORKLOAD_IDENTITY_DISABLED_MESSAGE,
        )
    def test_mainStartsTheIdentityReconciliationLoopBeforeReadiness(self) -> None:
        """Design §8.3: the first ReportLiveJobs happens at startup.

        A Flow Server that crashed between a job ending and its `ReleaseJob`
        left an identity reference pinned; the restart is the first moment
        anything can notice, so the report is made before this process starts
        admitting jobs rather than one interval later.
        """
        result = self._runServerWithMocks(self._buildArgs())
        self.assertEqual(result["flow_service"].reportLiveJobsLoopStarts, 1)

    def test_mainStartsTheDebugHoldGcLoopWithTheFlagInterval(self) -> None:
        """Boundary design 9.2: due holds are released by a loop main starts."""
        result = self._runServerWithMocks(
            self._buildArgs(debug_hold_gc_interval_seconds=15.0)
        )
        self.assertEqual(result["flow_service"].debugHoldGcLoopStarts, 1)
        self.assertEqual(
            result["flow_service_ctor"].call_args.kwargs["debugHoldGcIntervalSeconds"],
            15.0,
        )

    def test_nonPositiveDebugHoldGcIntervalIsRejectedAtParse(self) -> None:
        with self.assertRaises(SystemExit):
            flow_server_main.main(
                [
                    "--db-url=cockroachdb+asyncpg://",
                    f"--cluster-id={uuid.uuid4()}",
                    "--opnet-manager-target=tcp://127.0.0.1:50053",
                    "--executor-control-target=tcp://127.0.0.1:50071",
                    "--debug-hold-gc-interval-seconds=0",
                ]
            )

    def test_theClusterDefaultIdentityIsRequiredWithASecurityController(
        self,
    ) -> None:
        """Rejected at parse time, not at the first unannotated graph.

        Every operator that names no identity resolves to the cluster default,
        so a Flow Server started without one admits nothing the moment a job
        omits an annotation -- which is most jobs. Failing at startup makes that
        a deployment error rather than an intermittent per-job refusal.
        """
        with self.assertRaises(SystemExit):
            flow_server_main.main(
                [
                    "--db-url=cockroachdb+asyncpg://",
                    f"--cluster-id={uuid.uuid4()}",
                    "--security-controller-target=tcp://127.0.0.1:50076",
                ]
            )

    def test_mainParsesArgsAndRunsServer(self) -> None:
        args = self._buildArgs()

        # configureServiceLogging mutates the process-wide root logger; restore
        # both the level and the handler list so this test cannot change what
        # any other test sees.
        rootLogger = logging.getLogger()
        self.addCleanup(rootLogger.setLevel, rootLogger.level)
        savedHandlers = list(rootLogger.handlers)
        self.addCleanup(setattr, rootLogger, "handlers", savedHandlers)

        with (
            patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "DEBUG"}),
            patch.object(flow_server_main.argparse.ArgumentParser, "parse_args", return_value=args),
            patch.object(
                flow_server_main,
                "async_runServer",
                new=AsyncMock(),
            ) as asyncRunServer,
        ):
            flow_server_main.main([])

        # Root logging is configured from the environment rather than a flag,
        # because argparse cannot run before the imports and module-level
        # loggers that have already emitted by the time main() is entered.
        # Asserting the resolved level rather than the call keeps this honest
        # if the helper is swapped again.
        self.assertEqual(rootLogger.level, logging.DEBUG)
        asyncRunServer.assert_awaited_once_with(args)

    def test_mainInstallsJsonStdoutLoggingWithServiceIdentity(self) -> None:
        # Asserted through the installed handler rather than through a mocked
        # configureServiceLogging call: what matters downstream is that a real
        # record carries service.name, not that a keyword was passed.
        args = self._buildArgs()
        rootLogger = logging.getLogger()
        self.addCleanup(rootLogger.setLevel, rootLogger.level)
        savedHandlers = list(rootLogger.handlers)
        self.addCleanup(setattr, rootLogger, "handlers", savedHandlers)
        rootLogger.handlers = []

        stream = io.StringIO()
        with (
            patch("sys.stdout", stream),
            patch.dict("os.environ", {}, clear=True),
            patch.object(flow_server_main.argparse.ArgumentParser, "parse_args", return_value=args),
            patch.object(flow_server_main, "async_runServer", new=AsyncMock()),
        ):
            flow_server_main.main([])
            logging.getLogger("lumeflow.flow_server_main_test").info("hello")
            lumesof_logging.flushRootLogHandlers()

        payloads = [
            json.loads(line)
            for line in stream.getvalue().splitlines()
            if line.strip() and json.loads(line).get("logger") == "lumeflow.flow_server_main_test"
        ]
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]["severity"], "INFO")
        self.assertEqual(payloads[0]["message"], "hello")
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "flow-server")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            f"flow-server:{os.getpid()}",
        )


if __name__ == "__main__":
    unittest.main()
