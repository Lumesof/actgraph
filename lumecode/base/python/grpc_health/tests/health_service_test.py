import asyncio
from contextlib import contextmanager
import logging
import unittest

from lumecode.base.proto.grpc_health import health_pb2
from lumecode.base.python.grpc_health.health_service import (
    LIVENESS_SERVICE_NAME,
    OVERALL_SERVICE_NAME,
    READINESS_SERVICE_NAME,
    ReadinessMonitor,
    ReadinessMonitorConfig,
    StandardGrpcHealthService,
)


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _captureHealthLogs(level: int = logging.INFO):
    logger = logging.getLogger("lumecode.base.python.grpc_health.health_service")
    handler = _CaptureHandler()
    previousLevel = logger.level
    previousPropagate = logger.propagate
    logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    try:
        yield handler
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previousLevel)
        logger.propagate = previousPropagate


class _FakeStream:
    def __init__(self, incomingMessages):
        self._incomingMessages = list(incomingMessages)
        self.sentMessages = []

    async def recv_message(self):
        if len(self._incomingMessages) == 0:
            return None
        return self._incomingMessages.pop(0)

    async def send_message(self, message):
        self.sentMessages.append(message)


class StandardGrpcHealthServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_checkReturnsServiceUnknownForUnknownService(self) -> None:
        service = StandardGrpcHealthService()
        stream = _FakeStream([health_pb2.HealthCheckRequest(service="custom")])

        await service.Check(stream)

        self.assertEqual(len(stream.sentMessages), 1)
        self.assertEqual(
            stream.sentMessages[0].status,
            health_pb2.HealthCheckResponse.SERVICE_UNKNOWN,
        )

    async def test_setReadyUpdatesOverallAndReadinessOnly(self) -> None:
        service = StandardGrpcHealthService()

        await service.async_setLive()
        await service.async_setReady()

        self.assertEqual(
            await service.async_getStatus(serviceName=OVERALL_SERVICE_NAME),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertEqual(
            await service.async_getStatus(serviceName=READINESS_SERVICE_NAME),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertEqual(
            await service.async_getStatus(serviceName=LIVENESS_SERVICE_NAME),
            health_pb2.HealthCheckResponse.SERVING,
        )

    async def test_watchPublishesStateTransitions(self) -> None:
        service = StandardGrpcHealthService()
        stream = _FakeStream([health_pb2.HealthCheckRequest(service=READINESS_SERVICE_NAME)])
        watchTask = asyncio.create_task(service.Watch(stream))

        await asyncio.sleep(0)
        await service.async_setReady()
        await asyncio.sleep(0)
        watchTask.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await watchTask

        self.assertGreaterEqual(len(stream.sentMessages), 2)
        self.assertEqual(
            stream.sentMessages[0].status,
            health_pb2.HealthCheckResponse.NOT_SERVING,
        )
        self.assertEqual(
            stream.sentMessages[1].status,
            health_pb2.HealthCheckResponse.SERVING,
        )


class ReadinessMonitorTests(unittest.IsolatedAsyncioTestCase):
    async def test_monitorSetsReadyWhenProbeSucceeds(self) -> None:
        service = StandardGrpcHealthService()
        await service.async_setLive()
        probeCalls = 0

        async def _async_readinessCheck() -> None:
            nonlocal probeCalls
            probeCalls += 1

        monitor = ReadinessMonitor(
            componentName="test-component",
            healthService=service,
            readinessCheck=_async_readinessCheck,
            config=ReadinessMonitorConfig(
                pollIntervalSeconds=0.01,
                probeTimeoutSeconds=0.1,
                failuresBeforeNotServing=1,
                successesBeforeServing=1,
            ),
        )

        monitor.start()
        await asyncio.sleep(0.03)
        await monitor.async_close()

        self.assertGreaterEqual(probeCalls, 1)
        self.assertEqual(
            await service.async_getStatus(serviceName=READINESS_SERVICE_NAME),
            health_pb2.HealthCheckResponse.SERVING,
        )

    async def test_monitorLogsStructuredServingTransition(self) -> None:
        service = StandardGrpcHealthService()
        await service.async_setLive()

        async def _async_readinessCheck() -> None:
            return None

        monitor = ReadinessMonitor(
            componentName="test-component",
            healthService=service,
            readinessCheck=_async_readinessCheck,
            config=ReadinessMonitorConfig(
                pollIntervalSeconds=0.01,
                probeTimeoutSeconds=0.1,
                failuresBeforeNotServing=1,
                successesBeforeServing=1,
            ),
        )

        with _captureHealthLogs() as captureHandler:
            monitor.start()
            await asyncio.sleep(0.03)
            await monitor.async_close()

        servingRecord = next(
            record
            for record in captureHandler.records
            if record.__dict__.get("event") == "lumesof.readiness.transition"
            and record.__dict__.get("readiness_status") == "SERVING"
        )
        self.assertEqual(servingRecord.__dict__["component"], "test-component")

    async def test_monitorSetsNotReadyWhenProbeFails(self) -> None:
        service = StandardGrpcHealthService()
        await service.async_setLive()

        async def _async_readinessCheck() -> None:
            raise RuntimeError("dependency unavailable")

        monitor = ReadinessMonitor(
            componentName="test-component",
            healthService=service,
            readinessCheck=_async_readinessCheck,
            config=ReadinessMonitorConfig(
                pollIntervalSeconds=0.01,
                probeTimeoutSeconds=0.1,
                failuresBeforeNotServing=1,
                successesBeforeServing=1,
            ),
        )

        monitor.start()
        await asyncio.sleep(0.03)
        await monitor.async_close()

        self.assertEqual(
            await service.async_getStatus(serviceName=OVERALL_SERVICE_NAME),
            health_pb2.HealthCheckResponse.NOT_SERVING,
        )

    async def test_monitorLogsStructuredNotServingTransition(self) -> None:
        service = StandardGrpcHealthService()
        await service.async_setLive()

        async def _async_readinessCheck() -> None:
            raise RuntimeError("dependency unavailable")

        monitor = ReadinessMonitor(
            componentName="test-component",
            healthService=service,
            readinessCheck=_async_readinessCheck,
            config=ReadinessMonitorConfig(
                pollIntervalSeconds=0.01,
                probeTimeoutSeconds=0.1,
                failuresBeforeNotServing=1,
                successesBeforeServing=1,
            ),
        )

        with _captureHealthLogs(level=logging.WARNING) as captureHandler:
            monitor.start()
            await asyncio.sleep(0.03)
            await monitor.async_close()

        failureRecord = next(
            record
            for record in captureHandler.records
            if record.__dict__.get("event") == "lumesof.readiness.transition"
            and record.__dict__.get("readiness_status") == "NOT_SERVING"
        )
        self.assertEqual(failureRecord.__dict__["component"], "test-component")
        self.assertEqual(failureRecord.__dict__["failure_type"], "RuntimeError")
        self.assertEqual(failureRecord.__dict__["failure_message"], "dependency unavailable")
        self.assertEqual(failureRecord.__dict__["consecutive_failures"], 1)


if __name__ == "__main__":
    unittest.main()
