import asyncio
import argparse
from enum import Enum
import io
import json
import logging
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch
import uuid

from lumecode.base.python.logging import lumesof_logging


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class _Stage(Enum):
    BEGIN = 1


def _readJsonLines(stream: io.StringIO, *, loggerName: str) -> list[dict]:
    """Parse captured stdout, keeping only the records one logger emitted.

    Installing a destination logs its own confirmation line through this
    module's LOG, so a test that simply counted lines would be counting the
    library's bookkeeping alongside its own records.
    """
    payloads: list[dict] = []
    for line in stream.getvalue().splitlines():
        if not line.strip():
            continue
        payload = json.loads(line)
        if payload.get("logger") == loggerName:
            payloads.append(payload)
    return payloads


class LumesofLoggingTests(unittest.TestCase):
    def _makeCaptureLogger(self, name: str) -> tuple[logging.Logger, _CaptureHandler]:
        logger = logging.getLogger(name)
        handler = _CaptureHandler()
        originalHandlers = list(logger.handlers)
        originalPropagate = logger.propagate
        originalLevel = logger.level
        logger.handlers = [handler]
        logger.propagate = False
        logger.setLevel(logging.DEBUG)

        def _cleanup() -> None:
            logger.handlers = originalHandlers
            logger.propagate = originalPropagate
            logger.setLevel(originalLevel)

        self.addCleanup(_cleanup)
        return logger, handler

    def test_buildOtelGrpcEndpointFromTcpTarget(self) -> None:
        endpoint = lumesof_logging._buildOtelGrpcEndpoint("tcp://127.0.0.1:4317")
        self.assertEqual(endpoint, "http://127.0.0.1:4317")

    def test_buildOtelGrpcEndpointFromUnixTarget(self) -> None:
        endpoint = lumesof_logging._buildOtelGrpcEndpoint("unix:///tmp/otel.sock")
        self.assertEqual(endpoint, "unix:///tmp/otel.sock")

    def test_buildOtelGrpcEndpointFromBareHostPort(self) -> None:
        endpoint = lumesof_logging._buildOtelGrpcEndpoint("127.0.0.1:4317")
        self.assertEqual(endpoint, "http://127.0.0.1:4317")

    def test_configureOtelLogExportReturnsNoneWhenEndpointMissing(self) -> None:
        runtime = lumesof_logging.configureOtelLogExport(
            endpointTarget="",
            serviceName="svc",
            serviceInstanceId="instance-1",
            maxQueueSize=128,
            maxExportBatchSize=64,
            scheduleDelayMs=200,
            exportTimeoutMs=1000,
        )
        self.assertIsNone(runtime)

    def test_configureOtelLogExportConfiguresProviderAndShutdown(self) -> None:
        rootLogger = MagicMock()
        loggerProviderFactory = MagicMock()
        loggingHandlerFactory = MagicMock()
        batchLogRecordProcessorFactory = MagicMock()
        otlpLogExporterFactory = MagicMock()
        resourceFactory = MagicMock()
        provider = MagicMock()
        loggerProviderFactory.return_value = provider
        handler = MagicMock()
        loggingHandlerFactory.return_value = handler
        processor = MagicMock()
        batchLogRecordProcessorFactory.return_value = processor
        exporter = MagicMock()
        otlpLogExporterFactory.return_value = exporter
        resource = MagicMock()
        resourceFactory.create.return_value = resource

        with patch("lumecode.base.python.logging.lumesof_logging.logging.getLogger", return_value=rootLogger):
            with patch.object(
                lumesof_logging,
                "_loadOtelDeps",
                return_value=(
                    otlpLogExporterFactory,
                    loggerProviderFactory,
                    loggingHandlerFactory,
                    batchLogRecordProcessorFactory,
                    resourceFactory,
                ),
            ):
                runtime = lumesof_logging.configureOtelLogExport(
                    endpointTarget="unix:///tmp/otel.sock",
                    serviceName="svc",
                    serviceInstanceId="node-a",
                    maxQueueSize=256,
                    maxExportBatchSize=128,
                    scheduleDelayMs=500,
                    exportTimeoutMs=2000,
                )

        self.assertIsNotNone(runtime)
        assert runtime is not None
        otlpLogExporterFactory.assert_called_once_with(endpoint="unix:///tmp/otel.sock", insecure=True)
        batchLogRecordProcessorFactory.assert_called_once()
        provider.add_log_record_processor.assert_called_once_with(processor)
        loggingHandlerFactory.assert_called_once()
        rootLogger.addHandler.assert_called_once_with(handler)

        runtime.shutdown()
        rootLogger.removeHandler.assert_called_once_with(handler)
        provider.shutdown.assert_called_once()

    def test_configureOtelLogExportRejectsInvalidBatchSize(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "max-export-batch-size"):
            lumesof_logging.configureOtelLogExport(
                endpointTarget="tcp://127.0.0.1:4317",
                serviceName="svc",
                serviceInstanceId="node-a",
                maxQueueSize=8,
                maxExportBatchSize=16,
                scheduleDelayMs=500,
                exportTimeoutMs=1000,
            )

    def test_areOtelEndpointsEquivalentForBareAndTcpTargets(self) -> None:
        areEquivalent = lumesof_logging.areOtelEndpointsEquivalent(
            "127.0.0.1:4317",
            "tcp://127.0.0.1:4317",
        )
        self.assertTrue(areEquivalent)

    def test_addLocalFileDestinationPathLogsErrorAndContinues(self) -> None:
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        with patch.object(
            lumesof_logging,
            "_configureLocalFileLoggingPath",
            side_effect=PermissionError("no write"),
        ):
            with patch.object(lumesof_logging.LOG, "error") as errorLog:
                lumesof_logging._addLocalFileDestinationPath(
                    runtime=runtime,
                    resolvedPath="/not-writable/test.log",
                )
        self.assertEqual(runtime.localFileHandlers, [])
        self.assertEqual(runtime._localLogPaths, set())
        errorLog.assert_called()

    def test_addOtelDestinationLogsErrorAndContinues(self) -> None:
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        with patch.object(
            lumesof_logging,
            "configureOtelLogExport",
            side_effect=RuntimeError("bad otel config"),
        ):
            with patch.object(lumesof_logging.LOG, "error") as errorLog:
                lumesof_logging._addOtelDestination(
                    runtime=runtime,
                    endpointTarget="tcp://127.0.0.1:4317",
                    serviceName="svc",
                    serviceInstanceId="instance-1",
                    maxQueueSize=2048,
                    maxExportBatchSize=512,
                    scheduleDelayMs=500,
                    exportTimeoutMs=30000,
                )
        self.assertEqual(runtime.otelRuntimes, [])
        self.assertEqual(runtime._otelEndpoints, set())
        errorLog.assert_called()

    def test_addLoggingDestinationsFromArgsLogsErrorAndContinues(self) -> None:
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        args = argparse.Namespace(
            otel_logs_endpoint="tcp://127.0.0.1:4317",
            otel_logs_service_name="svc",
            otel_logs_max_queue_size="invalid",
            otel_logs_max_export_batch_size=512,
            otel_logs_schedule_delay_ms=500,
            otel_logs_export_timeout_ms=30000,
        )
        with patch.object(lumesof_logging.LOG, "error") as errorLog:
            lumesof_logging.addLoggingDestinationsFromArgs(
                runtime=runtime,
                args=args,
                serviceInstanceId="node-1",
            )
        self.assertEqual(runtime.otelRuntimes, [])
        errorLog.assert_called()

    def test_getLoggerBindAppliesOnlyToBoundLogger(self) -> None:
        _plainLogger, captureHandler = self._makeCaptureLogger("lumesof.logging.bound")
        logger = lumesof_logging.getLogger("lumesof.logging.bound")
        boundLogger = logger.bind(
            **{
                lumesof_logging.LUMESOF_JOB_ID: uuid.UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
                lumesof_logging.LUMESOF_STAGE: _Stage.BEGIN,
            }
        )

        logger.info("base message")
        boundLogger.info("bound message")

        self.assertEqual(len(captureHandler.records), 2)
        self.assertNotIn(lumesof_logging.LUMESOF_JOB_ID, captureHandler.records[0].__dict__)
        self.assertEqual(
            captureHandler.records[1].__dict__[lumesof_logging.LUMESOF_JOB_ID],
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        )
        self.assertEqual(
            captureHandler.records[1].__dict__[lumesof_logging.LUMESOF_STAGE],
            "BEGIN",
        )

    def test_loggingContextPropagatesAcrossAsyncCallsWithStandardLogger(self) -> None:
        plainLogger, captureHandler = self._makeCaptureLogger("lumesof.logging.context")
        jobId = uuid.UUID("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

        async def async_emit() -> None:
            await asyncio.sleep(0)
            plainLogger.info("plain async message")

        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.LUMESOF_JOB_ID: jobId,
                lumesof_logging.RPC_METHOD: "SubmitJob",
            }
        ):
            asyncio.run(async_emit())

        self.assertEqual(len(captureHandler.records), 1)
        self.assertEqual(
            captureHandler.records[0].__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(jobId),
        )
        self.assertEqual(
            captureHandler.records[0].__dict__[lumesof_logging.RPC_METHOD],
            "SubmitJob",
        )

    def test_perCallAttrsOverrideScopedContext(self) -> None:
        _plainLogger, captureHandler = self._makeCaptureLogger("lumesof.logging.override")
        logger = lumesof_logging.getLogger("lumesof.logging.override")
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.LUMESOF_JOB_ID: "outer-job",
                lumesof_logging.LUMESOF_CLUSTER_ID: "cluster-a",
            }
        ):
            logger.info(
                "override message",
                event="override.event",
                attrs={
                    lumesof_logging.LUMESOF_JOB_ID: "inner-job",
                },
            )

        self.assertEqual(len(captureHandler.records), 1)
        self.assertEqual(
            captureHandler.records[0].__dict__[lumesof_logging.LUMESOF_JOB_ID],
            "inner-job",
        )
        self.assertEqual(
            captureHandler.records[0].__dict__[lumesof_logging.LUMESOF_CLUSTER_ID],
            "cluster-a",
        )
        self.assertEqual(
            captureHandler.records[0].__dict__[lumesof_logging.EVENT],
            "override.event",
        )

    def test_structuredLoggerRejectsReservedKeys(self) -> None:
        logger = lumesof_logging.getLogger("lumesof.logging.invalid_key")
        with self.assertRaisesRegex(KeyError, "reserved"):
            logger.info(
                "invalid key",
                attrs={"levelname": "INFO"},
            )

    def test_loggingContextRejectsUnsupportedStructuredValueType(self) -> None:
        with self.assertRaisesRegex(TypeError, "Unsupported structured log value type"):
            with lumesof_logging.loggingContext(
                **{
                    lumesof_logging.LUMESOF_JOB_ID: object(),
                }
            ):
                pass

    def test_localFileLoggingWritesOneLineJsonWithMergedAttrsAndException(self) -> None:
        with tempfile.TemporaryDirectory() as tempDir:
            handler, logPath = lumesof_logging._configureLocalFileLoggingPath(
                resolvedPath=f"{tempDir}/structured.log"
            )
            rootLogger = logging.getLogger()
            self.addCleanup(rootLogger.removeHandler, handler)
            self.addCleanup(handler.close)
            self.assertIsInstance(handler.formatter, lumesof_logging.JsonLogFormatter)

            logger = lumesof_logging.getLogger("lumesof.logging.json")
            boundLogger = logger.bind(
                **{
                    lumesof_logging.LUMESOF_JOB_ID: uuid.UUID(
                        "cccccccc-cccc-cccc-cccc-cccccccccccc"
                    ),
                }
            )

            try:
                raise RuntimeError("boom")
            except RuntimeError:
                with lumesof_logging.loggingContext(
                    **{
                        lumesof_logging.LUMESOF_CLUSTER_ID: "cluster-a",
                    }
                ):
                    boundLogger.exception(
                        "json message",
                        event="test.json",
                        attrs={
                            lumesof_logging.RPC_METHOD: "SubmitJob",
                            lumesof_logging.LUMESOF_STAGE: "execute",
                        },
                    )

            handler.flush()
            with open(logPath, encoding="utf-8") as logFile:
                lines = logFile.read().splitlines()

        self.assertEqual(len(lines), 1)
        jsonLine = lines[0]
        self.assertNotIn("\n", jsonLine)

        payload = json.loads(jsonLine)
        self.assertEqual(payload["message"], "json message")
        self.assertEqual(payload["logger"], "lumesof.logging.json")
        self.assertEqual(payload["severity"], "ERROR")
        self.assertIn("timestamp", payload)
        self.assertEqual(
            payload[lumesof_logging.LUMESOF_JOB_ID],
            "cccccccc-cccc-cccc-cccc-cccccccccccc",
        )
        self.assertEqual(payload[lumesof_logging.LUMESOF_CLUSTER_ID], "cluster-a")
        self.assertEqual(payload[lumesof_logging.RPC_METHOD], "SubmitJob")
        self.assertEqual(payload[lumesof_logging.LUMESOF_STAGE], "execute")
        self.assertEqual(payload[lumesof_logging.EVENT], "test.json")
        self.assertIn("exception", payload)
        self.assertEqual(payload["exception"]["type"], "RuntimeError")
        self.assertEqual(payload["exception"]["message"], "boom")
        self.assertIn("RuntimeError: boom", payload["exception"]["stacktrace"])



class StdoutJsonLoggingTest(unittest.TestCase):
    """Structured stdout, the destination that replaces the OTLP exporter.

    The root logger is process-global and handlers leak across tests, so each
    test saves its level and handler list and restores both; a leaked stdout
    handler would otherwise swallow records from every test that runs after it.
    """

    def setUp(self) -> None:
        root = logging.getLogger()
        self._savedLevel = root.level
        self._savedHandlers = list(root.handlers)
        self.addCleanup(self._restoreRoot)
        # Start from an empty root so basicConfig is not pre-empted by a
        # handler another test left behind, and so the only records reaching
        # the capture stream are the ones this test caused.
        root.handlers = []

    def _restoreRoot(self) -> None:
        root = logging.getLogger()
        for handler in list(root.handlers):
            if handler not in self._savedHandlers:
                root.removeHandler(handler)
        root.setLevel(self._savedLevel)
        root.handlers = self._savedHandlers

    def _installStdoutJson(
        self,
        **serviceAttrs: str | None,
    ) -> tuple[io.StringIO, lumesof_logging.LoggingDestinationsRuntime]:
        stream = io.StringIO()
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(runtime=runtime, **serviceAttrs)
        logging.getLogger().setLevel(logging.DEBUG)
        return stream, runtime

    def test_stdoutJsonDestinationWritesOneJsonObjectPerLine(self) -> None:
        stream, runtime = self._installStdoutJson()
        self.assertEqual(len(runtime.streamHandlers), 1)
        self.assertIsInstance(
            runtime.streamHandlers[0].formatter,
            lumesof_logging.JsonLogFormatter,
        )

        logger = lumesof_logging.getLogger("lumesof.logging.stdout.lines")
        logger.info("first message")
        logger.warning("second message")
        lumesof_logging.flushRootLogHandlers()

        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.lines")
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[0]["severity"], "INFO")
        self.assertEqual(payloads[0]["message"], "first message")
        self.assertEqual(payloads[0]["logger"], "lumesof.logging.stdout.lines")
        self.assertIn("timestamp", payloads[0])
        self.assertEqual(payloads[1]["severity"], "WARNING")
        self.assertEqual(payloads[1]["message"], "second message")

    def test_stdoutJsonDestinationPromotesBoundAttrsToTopLevelKeys(self) -> None:
        stream, _runtime = self._installStdoutJson()
        logger = lumesof_logging.getLogger("lumesof.logging.stdout.attrs")
        boundLogger = logger.bind(
            **{
                lumesof_logging.LUMESOF_JOB_ID: uuid.UUID(
                    "dddddddd-dddd-dddd-dddd-dddddddddddd"
                ),
            }
        )

        with lumesof_logging.loggingContext(
            **{lumesof_logging.LUMESOF_CLUSTER_ID: "cluster-a"}
        ):
            boundLogger.info(
                "attr message",
                event="test.stdout",
                attrs={lumesof_logging.RPC_METHOD: "SubmitJob"},
            )
        lumesof_logging.flushRootLogHandlers()

        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.attrs")
        self.assertEqual(len(payloads), 1)
        self.assertEqual(
            payloads[0][lumesof_logging.LUMESOF_JOB_ID],
            "dddddddd-dddd-dddd-dddd-dddddddddddd",
        )
        self.assertEqual(payloads[0][lumesof_logging.LUMESOF_CLUSTER_ID], "cluster-a")
        self.assertEqual(payloads[0][lumesof_logging.RPC_METHOD], "SubmitJob")
        self.assertEqual(payloads[0][lumesof_logging.EVENT], "test.stdout")

    def test_stdoutJsonDestinationEmitsExceptionObject(self) -> None:
        stream, _runtime = self._installStdoutJson()
        logger = lumesof_logging.getLogger("lumesof.logging.stdout.exception")

        try:
            raise RuntimeError("boom")
        except RuntimeError:
            logger.exception("exception message")
        lumesof_logging.flushRootLogHandlers()

        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.exception")
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]["severity"], "ERROR")
        self.assertEqual(payloads[0]["exception"]["type"], "RuntimeError")
        self.assertEqual(payloads[0]["exception"]["message"], "boom")
        self.assertIn("RuntimeError: boom", payloads[0]["exception"]["stacktrace"])

    def test_stdoutJsonDestinationStampsServiceAttributesOnEveryRecord(self) -> None:
        stream, _runtime = self._installStdoutJson(
            serviceName="flow-server",
            serviceInstanceId="flow-server-0",
            owner="cluster-deploy",
        )
        logger = lumesof_logging.getLogger("lumesof.logging.stdout.service")
        logger.info("first service message")
        logger.info("second service message")
        lumesof_logging.flushRootLogHandlers()

        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.service")
        self.assertEqual(len(payloads), 2)
        for payload in payloads:
            self.assertEqual(payload[lumesof_logging.SERVICE_NAME], "flow-server")
            self.assertEqual(
                payload[lumesof_logging.SERVICE_INSTANCE_ID],
                "flow-server-0",
            )
            self.assertEqual(payload[lumesof_logging.LUMESOF_OWNER], "cluster-deploy")

    def test_stdoutJsonDestinationLeavesCallerBoundServiceNameAlone(self) -> None:
        # The service attributes are a default, not an override: a caller that
        # binds service.name itself must neither be overwritten nor crash on
        # the KeyError that makeRecord raises for a duplicated extra key.
        stream, _runtime = self._installStdoutJson(serviceName="flow-server")
        logger = lumesof_logging.getLogger("lumesof.logging.stdout.override")
        logger.info(
            "override message",
            attrs={lumesof_logging.SERVICE_NAME: "caller-chosen"},
        )
        lumesof_logging.flushRootLogHandlers()

        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.override")
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "caller-chosen")

    def test_addStdoutJsonDestinationTwiceAttachesOneHandler(self) -> None:
        stream = io.StringIO()
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(runtime=runtime)
            lumesof_logging._addStdoutJsonDestination(runtime=runtime)

        root = logging.getLogger()
        self.assertEqual(len(runtime.streamHandlers), 1)
        self.assertEqual(len(root.handlers), 1)

        # A second runtime must not double the handler either: the guard has to
        # hold across entry points, not just within one runtime object.
        otherRuntime = lumesof_logging.LoggingDestinationsRuntime()
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(runtime=otherRuntime)
        self.assertEqual(len(root.handlers), 1)
        self.assertIs(otherRuntime.streamHandlers[0], runtime.streamHandlers[0])

    def test_stdoutJsonDestinationRefreshesServiceAttributesOnReuse(self) -> None:
        # The entry point that carries the service identity is not necessarily
        # the one that installs the handler; without a refresh on reuse the
        # identity is silently discarded and no record ever carries it.
        stream = io.StringIO()
        root = logging.getLogger()
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
            )
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
                serviceName="flow-server",
                serviceInstanceId="flow-server-0",
            )
        root.setLevel(logging.DEBUG)
        self.assertEqual(len(root.handlers), 1)

        logger = lumesof_logging.getLogger("lumesof.logging.stdout.reuse")
        logger.info("reuse message")
        lumesof_logging.flushRootLogHandlers()
        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.reuse")
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "flow-server")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            "flow-server-0",
        )

        # A later caller with nothing to say must not erase what is bound.
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
            )
        logger.info("second reuse message")
        lumesof_logging.flushRootLogHandlers()
        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.reuse")
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[1][lumesof_logging.SERVICE_NAME], "flow-server")

    def test_stdoutJsonDestinationDoesNotStampOtherDestinations(self) -> None:
        # Service identity is applied when the stdout line is formatted, not by
        # writing onto the shared LogRecord, so the local file destination has
        # the same on-disk shape whichever destination was installed first.
        stream, _runtime = self._installStdoutJson(
            serviceName="flow-server",
            serviceInstanceId="flow-server-0",
        )
        with tempfile.TemporaryDirectory() as tempDir:
            fileHandler, logPath = lumesof_logging._configureLocalFileLoggingPath(
                resolvedPath=f"{tempDir}/structured.log"
            )
            self.addCleanup(fileHandler.close)
            lumesof_logging.getLogger("lumesof.logging.stdout.shared").info("shared message")
            lumesof_logging.flushRootLogHandlers()
            with open(logPath, encoding="utf-8") as logFile:
                fileLines = logFile.read().splitlines()

        filePayloads = [
            json.loads(line)
            for line in fileLines
            if line.strip() and json.loads(line).get("logger") == "lumesof.logging.stdout.shared"
        ]
        stdoutPayloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.shared")
        self.assertEqual(len(filePayloads), 1)
        self.assertEqual(len(stdoutPayloads), 1)
        self.assertEqual(stdoutPayloads[0][lumesof_logging.SERVICE_NAME], "flow-server")
        self.assertNotIn(lumesof_logging.SERVICE_NAME, filePayloads[0])
        self.assertNotIn(lumesof_logging.SERVICE_INSTANCE_ID, filePayloads[0])

    def test_stdoutJsonDestinationReplacesHandlerBoundToStaleStream(self) -> None:
        # Anything that rebinds sys.stdout leaves the installed handler writing
        # to an object nothing reads; reusing it by name would lose every line.
        firstStream = io.StringIO()
        secondStream = io.StringIO()
        root = logging.getLogger()
        with patch("sys.stdout", firstStream):
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
            )
        with patch("sys.stdout", secondStream):
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
            )
        root.setLevel(logging.DEBUG)

        self.assertEqual(len(root.handlers), 1)
        self.assertIs(root.handlers[0].stream, secondStream)

        lumesof_logging.getLogger("lumesof.logging.stdout.stale").info("stale stream message")
        lumesof_logging.flushRootLogHandlers()
        self.assertEqual(
            len(_readJsonLines(secondStream, loggerName="lumesof.logging.stdout.stale")),
            1,
        )
        self.assertEqual(
            _readJsonLines(firstStream, loggerName="lumesof.logging.stdout.stale"),
            [],
        )

    def test_stdoutJsonDestinationUsesRuntimeRootLogger(self) -> None:
        # shutdown() detaches from runtime.rootLogger, so installation has to
        # attach there too or the handler outlives the runtime that owns it.
        customLogger = logging.getLogger("lumesof.logging.stdout.custom_root")
        savedHandlers = list(customLogger.handlers)
        self.addCleanup(setattr, customLogger, "handlers", savedHandlers)
        customLogger.handlers = []

        stream = io.StringIO()
        runtime = lumesof_logging.LoggingDestinationsRuntime(rootLogger=customLogger)
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(runtime=runtime)

        self.assertEqual(len(customLogger.handlers), 1)
        self.assertEqual(logging.getLogger().handlers, [])

        runtime.shutdown()
        self.assertEqual(customLogger.handlers, [])
        self.assertEqual(runtime.streamHandlers, [])

    def test_stdoutJsonDestinationToleratesNoneServiceAttributes(self) -> None:
        # A caller with no identity to bind passes None, not ""; raising here
        # would be swallowed by the destination's except branch and leave the
        # service with no logging configured at all.
        stream, runtime = self._installStdoutJson(
            serviceName=None,
            serviceInstanceId=None,
            owner=None,
        )
        self.assertEqual(len(runtime.streamHandlers), 1)

        lumesof_logging.getLogger("lumesof.logging.stdout.none").info("none message")
        lumesof_logging.flushRootLogHandlers()
        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.none")
        self.assertEqual(len(payloads), 1)
        self.assertNotIn(lumesof_logging.SERVICE_NAME, payloads[0])

    def test_addStdoutJsonDestinationLogsErrorAndContinues(self) -> None:
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        with patch.object(
            lumesof_logging,
            "_configureStdoutJsonLogging",
            side_effect=PermissionError("no stdout"),
        ):
            with patch.object(lumesof_logging.LOG, "error") as errorLog:
                lumesof_logging._addStdoutJsonDestination(
                    runtime=runtime,
                    serviceName="svc",
                    serviceInstanceId="instance-1",
                )
        self.assertEqual(runtime.streamHandlers, [])
        # No handler is attached at this level; the plain-text fallback for a
        # failed install belongs to configureServiceLogging, and is asserted
        # by test_configureServiceLoggingJsonModeFallsBackToPlainTextOnInstallFailure.
        self.assertEqual(logging.getLogger().handlers, [])
        errorLog.assert_called()

    def test_stdoutJsonDestinationBindsIdentityWhenSameRuntimeIsReused(self) -> None:
        # Handing the same runtime back is how a service binds its identity once
        # the instance id is known; a runtime-level "already added" guard would
        # make exactly that call a silent no-op.
        stream = io.StringIO()
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        with patch("sys.stdout", stream):
            with patch.dict("os.environ", {}, clear=True):
                lumesof_logging.configureServiceLogging(
                    jsonToStdout=True,
                    destinations=runtime,
                )
            lumesof_logging._addStdoutJsonDestination(
                runtime=runtime,
                serviceName="flow-server",
                serviceInstanceId="flow-server-0",
            )

        root = logging.getLogger()
        self.assertEqual(len(root.handlers), 1)
        self.assertEqual(len(runtime.streamHandlers), 1)

        lumesof_logging.getLogger("lumesof.logging.stdout.same_runtime").info("late identity")
        lumesof_logging.flushRootLogHandlers()
        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.same_runtime")
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "flow-server")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            "flow-server-0",
        )

    def test_stdoutJsonDestinationMergesPartialServiceAttributesOnReuse(self) -> None:
        # Binding the owner from a separate entry point must not delete the
        # service identity an earlier caller bound.
        stream = io.StringIO()
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
                serviceName="flow-server",
                serviceInstanceId="flow-server-0",
            )
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
                owner="platform-team",
            )
        logging.getLogger().setLevel(logging.DEBUG)

        lumesof_logging.getLogger("lumesof.logging.stdout.merge").info("merged message")
        lumesof_logging.flushRootLogHandlers()
        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.merge")
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "flow-server")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            "flow-server-0",
        )
        self.assertEqual(payloads[0][lumesof_logging.LUMESOF_OWNER], "platform-team")

        # A key the later caller does name still wins.
        with patch("sys.stdout", stream):
            lumesof_logging._addStdoutJsonDestination(
                runtime=lumesof_logging.LoggingDestinationsRuntime(),
                serviceName="config-query-server",
            )
        lumesof_logging.getLogger("lumesof.logging.stdout.merge").info("overridden message")
        lumesof_logging.flushRootLogHandlers()
        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.merge")
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[1][lumesof_logging.SERVICE_NAME], "config-query-server")
        self.assertEqual(payloads[1][lumesof_logging.LUMESOF_OWNER], "platform-team")

    def test_configureServiceLoggingJsonModeFallsBackToPlainTextOnInstallFailure(self) -> None:
        # The stdout destination swallows its exception so a broken destination
        # cannot take the service down. Without a fallback that trade buys total
        # log loss: no handler, everything under WARNING dropped, the rest
        # through logging.lastResort with no timestamp or logger.
        with patch.object(
            lumesof_logging,
            "_configureStdoutJsonLogging",
            side_effect=PermissionError("no stdout"),
        ):
            with patch.dict("os.environ", {}, clear=True):
                resolvedLevel = lumesof_logging.configureServiceLogging(
                    jsonToStdout=True,
                    serviceName="flow-server",
                )

        root = logging.getLogger()
        self.assertEqual(resolvedLevel, logging.INFO)
        self.assertEqual(root.level, logging.INFO)
        self.assertEqual(len(root.handlers), 1)
        handler = root.handlers[0]
        self.assertIsInstance(handler, logging.StreamHandler)
        self.assertIs(handler.stream, sys.stderr)
        self.assertEqual(handler.formatter._fmt, lumesof_logging.SERVICE_LOG_FORMAT)

    def test_configureServiceLoggingJsonModeSetsLevelAndWarnsWhenRootAlreadyHasHandler(self) -> None:
        # The JSON-mode counterpart of the plain-text case: the env var still
        # wins, and a handler a library import already attached is reported
        # rather than left to duplicate every record in silence.
        root = logging.getLogger()
        captureHandler = _CaptureHandler()
        root.handlers = [captureHandler]
        root.setLevel(logging.CRITICAL)

        stream = io.StringIO()
        with patch("sys.stdout", stream):
            with patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "DEBUG"}, clear=True):
                resolvedLevel = lumesof_logging.configureServiceLogging(
                    jsonToStdout=True,
                    serviceName="flow-server",
                )

        self.assertEqual(resolvedLevel, logging.DEBUG)
        self.assertEqual(root.level, logging.DEBUG)
        self.assertEqual(len(root.handlers), 2)
        self.assertTrue(
            any(
                isinstance(handler.formatter, lumesof_logging.JsonLogFormatter)
                for handler in root.handlers
            )
        )
        warningMessages = [
            record.getMessage()
            for record in captureHandler.records
            if record.levelno == logging.WARNING
        ]
        self.assertTrue(
            any("_CaptureHandler" in message for message in warningMessages),
            msg=f"no warning named the pre-existing handler: {warningMessages}",
        )

    def test_configureServiceLoggingJsonModeWritesStructuredStdout(self) -> None:
        stream = io.StringIO()
        runtime = lumesof_logging.LoggingDestinationsRuntime()
        with patch("sys.stdout", stream):
            with patch.dict("os.environ", {}, clear=True):
                resolvedLevel = lumesof_logging.configureServiceLogging(
                    jsonToStdout=True,
                    serviceName="config-query-server",
                    serviceInstanceId="config-query-server-3",
                    destinations=runtime,
                )

        root = logging.getLogger()
        # Level resolution is unchanged by the new mode.
        self.assertEqual(resolvedLevel, logging.INFO)
        self.assertEqual(root.level, logging.INFO)
        # Exactly one handler: basicConfig must not have added a stderr one
        # underneath, or every record would be emitted twice in two shapes.
        self.assertEqual(len(root.handlers), 1)
        self.assertIsInstance(
            root.handlers[0].formatter,
            lumesof_logging.JsonLogFormatter,
        )
        self.assertEqual(runtime.streamHandlers, [root.handlers[0]])

        lumesof_logging.getLogger("lumesof.logging.stdout.configured").info("configured message")
        lumesof_logging.flushRootLogHandlers()

        payloads = _readJsonLines(stream, loggerName="lumesof.logging.stdout.configured")
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]["message"], "configured message")
        self.assertEqual(payloads[0]["severity"], "INFO")
        self.assertEqual(payloads[0][lumesof_logging.SERVICE_NAME], "config-query-server")
        self.assertEqual(
            payloads[0][lumesof_logging.SERVICE_INSTANCE_ID],
            "config-query-server-3",
        )

    def test_configureServiceLoggingDefaultsToPlainTextStderr(self) -> None:
        # Regression guard: JSON stdout is opt-in, and everything that does not
        # ask for it keeps the human-readable stderr format it has today.
        with patch.dict("os.environ", {}, clear=True):
            lumesof_logging.configureServiceLogging()

        root = logging.getLogger()
        self.assertEqual(len(root.handlers), 1)
        handler = root.handlers[0]
        self.assertIsInstance(handler, logging.StreamHandler)
        self.assertIs(handler.stream, sys.stderr)
        self.assertNotIsInstance(handler.formatter, lumesof_logging.JsonLogFormatter)
        self.assertEqual(handler.formatter._fmt, lumesof_logging.SERVICE_LOG_FORMAT)

    def test_loggingDestinationsRuntimeShutdownRemovesStdoutHandler(self) -> None:
        stream, runtime = self._installStdoutJson()
        root = logging.getLogger()
        self.assertEqual(len(root.handlers), 1)

        runtime.shutdown()

        self.assertEqual(root.handlers, [])
        self.assertEqual(runtime.streamHandlers, [])
        # close() must not have closed the process's stdout out from under it.
        self.assertFalse(stream.closed)


class ConfigureServiceLoggingTest(unittest.TestCase):
    """Level resolution for long-running services.

    Each test restores the root logger, because configureServiceLogging
    mutates global state by design and a leaked level would silently change
    every test that runs after it.
    """

    def setUp(self) -> None:
        root = logging.getLogger()
        self._savedLevel = root.level
        self._savedHandlers = list(root.handlers)
        self.addCleanup(self._restoreRoot)

    def _restoreRoot(self) -> None:
        root = logging.getLogger()
        root.setLevel(self._savedLevel)
        root.handlers = self._savedHandlers

    def test_configureServiceLoggingDefaultsToInfoWhenEnvUnset(self) -> None:
        with patch.dict("os.environ", {}, clear=True):
            resolved = lumesof_logging.configureServiceLogging()
        self.assertEqual(resolved, logging.INFO)
        self.assertEqual(logging.getLogger().level, logging.INFO)

    def test_configureServiceLoggingHonorsEnvVar(self) -> None:
        with patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "DEBUG"}, clear=True):
            resolved = lumesof_logging.configureServiceLogging()
        self.assertEqual(resolved, logging.DEBUG)
        self.assertEqual(logging.getLogger().level, logging.DEBUG)

    def test_configureServiceLoggingIsCaseInsensitiveAndTrims(self) -> None:
        with patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "  warning "}, clear=True):
            resolved = lumesof_logging.configureServiceLogging()
        self.assertEqual(resolved, logging.WARNING)

    def test_configureServiceLoggingFallsBackToInfoOnUnknownValue(self) -> None:
        # A typo must not silently drop a service to WARNING, which is what
        # the bare resolveLogLevelFromEnv default would have done.
        with patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "VERBOSE"}, clear=True):
            resolved = lumesof_logging.configureServiceLogging()
        self.assertEqual(resolved, logging.INFO)

    def test_configureServiceLoggingSetsLevelWhenRootAlreadyHasHandler(self) -> None:
        # basicConfig is a no-op once the root logger owns a handler, so the
        # explicit setLevel is what makes the env var authoritative here.
        root = logging.getLogger()
        root.handlers = [_CaptureHandler()]
        root.setLevel(logging.CRITICAL)
        with patch.dict("os.environ", {"LUMESOF_LOG_LEVEL": "DEBUG"}, clear=True):
            lumesof_logging.configureServiceLogging()
        self.assertEqual(root.level, logging.DEBUG)

    def test_resolveLogLevelFromEnvStillDefaultsToWarningForSidecars(self) -> None:
        # Sidecars share LUMESOF_LOG_LEVEL but keep the quieter default; the
        # added defaultLevel parameter must not have changed that.
        with patch.dict("os.environ", {}, clear=True):
            self.assertEqual(lumesof_logging.resolveLogLevelFromEnv(), logging.WARNING)
            self.assertEqual(lumesof_logging.resolveSidecarLogLevelFromEnv(), logging.WARNING)


if __name__ == "__main__":
    unittest.main()
