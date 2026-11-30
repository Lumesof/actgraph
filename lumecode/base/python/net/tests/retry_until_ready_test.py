import logging
from contextlib import contextmanager
import unittest

from lumecode.base.python.net.retry_until_ready import (
    RetryDeadlineExceededError,
    RetryUntilReady,
    RetryUntilReadyConfig,
)


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _captureRetryLogs(level: int = logging.INFO):
    logger = logging.getLogger("lumecode.base.python.net.retry_until_ready")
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


class RetryUntilReadyTests(unittest.IsolatedAsyncioTestCase):
    async def test_asyncRetryUntilReadySucceedsImmediately(self) -> None:
        retry = RetryUntilReady(
            config=RetryUntilReadyConfig(backoffMs=0, deadlineSeconds=1.0),
        )

        calls = 0

        async def _async_invocation() -> str:
            nonlocal calls
            calls += 1
            return "ok"

        result = await retry.async_retryUntilReady(invocation=_async_invocation)
        self.assertEqual(result, "ok")
        self.assertEqual(calls, 1)

    async def test_asyncRetryUntilReadyRetriesOnConnectionRefused(self) -> None:
        retry = RetryUntilReady(
            config=RetryUntilReadyConfig(backoffMs=0, deadlineSeconds=1.0),
        )

        calls = 0

        async def _async_invocation() -> int:
            nonlocal calls
            calls += 1
            if calls < 3:
                raise ConnectionRefusedError("connection refused")
            return 42

        result = await retry.async_retryUntilReady(invocation=_async_invocation)
        self.assertEqual(result, 42)
        self.assertEqual(calls, 3)

    async def test_asyncRetryUntilReadyLogsStructuredRetryFields(self) -> None:
        retry = RetryUntilReady(
            config=RetryUntilReadyConfig(backoffMs=0, deadlineSeconds=1.0),
        )

        calls = 0

        async def _async_invocation() -> str:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionRefusedError("connection refused")
            return "ok"

        with _captureRetryLogs() as captureHandler:
            result = await retry.async_retryUntilReady(
                invocation=_async_invocation,
                operationName="open-proxy",
            )

        self.assertEqual(result, "ok")
        waitingRecord = next(
            record
            for record in captureHandler.records
            if record.__dict__.get("event") == "lumesof.retry_until_ready.waiting"
        )
        self.assertEqual(waitingRecord.__dict__["operation"], "open-proxy")
        self.assertEqual(waitingRecord.__dict__["attempt"], 1)
        self.assertEqual(waitingRecord.__dict__["error_type"], "ConnectionRefusedError")
        self.assertEqual(waitingRecord.__dict__["error_message"], "connection refused")

    async def test_asyncRetryUntilReadyRetriesOnFileNotFound(self) -> None:
        retry = RetryUntilReady(
            config=RetryUntilReadyConfig(backoffMs=0, deadlineSeconds=1.0),
        )

        calls = 0

        async def _async_invocation() -> int:
            nonlocal calls
            calls += 1
            if calls < 2:
                raise FileNotFoundError("socket missing")
            return 7

        result = await retry.async_retryUntilReady(invocation=_async_invocation)
        self.assertEqual(result, 7)
        self.assertEqual(calls, 2)

    async def test_asyncRetryUntilReadyRaisesOnNonRetryableError(self) -> None:
        retry = RetryUntilReady(
            config=RetryUntilReadyConfig(backoffMs=0, deadlineSeconds=1.0),
        )

        async def _async_invocation() -> int:
            raise ValueError("bad request")

        with self.assertRaises(ValueError):
            await retry.async_retryUntilReady(invocation=_async_invocation)

    async def test_asyncRetryUntilReadyTimesOut(self) -> None:
        retry = RetryUntilReady(
            config=RetryUntilReadyConfig(backoffMs=0, deadlineSeconds=0.02),
        )

        async def _async_invocation() -> None:
            raise ConnectionRefusedError("connection refused")

        with self.assertRaises(RetryDeadlineExceededError):
            await retry.async_retryUntilReady(invocation=_async_invocation)

    def test_retryUntilReadyRejectsInvalidConfig(self) -> None:
        with self.assertRaises(ValueError):
            RetryUntilReady(config=RetryUntilReadyConfig(backoffMs=-1))
        with self.assertRaises(ValueError):
            RetryUntilReady(config=RetryUntilReadyConfig(deadlineSeconds=0))


if __name__ == "__main__":
    unittest.main()
