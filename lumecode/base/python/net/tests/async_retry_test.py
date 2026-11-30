from __future__ import annotations

import asyncio
import datetime
import logging
import unittest

from lumecode.base.python.net.async_retry import (
    async_runWithRetries,
    parseRetryAfter,
)
from lumecode.base.python.net.retry_models import (
    AmbiguousOutcome,
    AmbiguousResolution,
    IdempotencyMode,
    RetryClassification,
    RetryDecision,
    RetryDelayHint,
    RetryPolicy,
    RetryResultStatus,
)


class _FakeClock:
    def __init__(self) -> None:
        self.now = 100.0
        self.delays: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def async_sleep(self, delay: float) -> None:
        self.delays.append(delay)
        self.now += delay


class AsyncRetryTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    async def test_honorsProviderDelayOverFullJitter(self) -> None:
        clock = _FakeClock()
        calls = 0

        async def async_operation(_attempt):
            nonlocal calls
            calls += 1
            if calls < 3:
                raise RuntimeError("transient")
            return "ok"

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(
                maxAttempts=3,
                initialDelaySeconds=1,
                maximumDelaySeconds=10,
                totalDeadlineSeconds=30,
            ),
            classifyError=lambda _error: RetryDecision(
                classification=RetryClassification.RETRYABLE,
                delayHint=RetryDelayHint(3, "provider"),
            ),
            idempotency=IdempotencyMode.IDEMPOTENT,
            clock=clock.monotonic,
            sleeper=clock.async_sleep,
            fullJitter=lambda upperBound: upperBound,
        )

        self.assertEqual(result.status, RetryResultStatus.SUCCEEDED)
        self.assertEqual(result.value, "ok")
        self.assertEqual(clock.delays, [3, 3])

    async def test_fullJitterIsBoundedByExponentialBackoff(self) -> None:
        clock = _FakeClock()
        upperBounds: list[float] = []

        async def async_operation(_attempt):
            raise RuntimeError("transient")

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(
                maxAttempts=4,
                initialDelaySeconds=2,
                maximumDelaySeconds=5,
                multiplier=2,
                totalDeadlineSeconds=30,
            ),
            classifyError=lambda _error: RetryDecision(
                RetryClassification.RETRYABLE
            ),
            idempotency=IdempotencyMode.IDEMPOTENT,
            clock=clock.monotonic,
            sleeper=clock.async_sleep,
            fullJitter=lambda upperBound: upperBounds.append(upperBound) or 0.5,
        )

        self.assertEqual(result.status, RetryResultStatus.EXHAUSTED)
        self.assertEqual(upperBounds, [2, 4, 5])
        self.assertEqual(clock.delays, [0.5, 0.5, 0.5])

    async def test_stopsOnPermanentFailure(self) -> None:
        calls = 0

        async def async_operation(_attempt):
            nonlocal calls
            calls += 1
            raise PermissionError("denied")

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(),
            classifyError=lambda _error: RetryDecision(
                RetryClassification.PERMANENT
            ),
            idempotency=IdempotencyMode.IDEMPOTENT,
        )

        self.assertEqual(result.status, RetryResultStatus.PERMANENT_FAILURE)
        self.assertEqual(calls, 1)

    async def test_appliesPerAttemptTimeout(self) -> None:
        classified: list[type[BaseException]] = []

        async def async_operation(_attempt):
            await asyncio.Event().wait()

        def classifyError(error):
            classified.append(type(error))
            return RetryDecision(RetryClassification.RETRYABLE)

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(
                maxAttempts=1,
                perAttemptTimeoutSeconds=0.01,
            ),
            classifyError=classifyError,
            idempotency=IdempotencyMode.IDEMPOTENT,
        )

        self.assertEqual(result.status, RetryResultStatus.EXHAUSTED)
        self.assertEqual(classified, [TimeoutError])

    async def test_requiresObservationBeforeAmbiguousMutationRetry(self) -> None:
        clock = _FakeClock()
        calls = 0
        observations = 0

        async def async_operation(_attempt):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise TimeoutError("response lost")
            return "created"

        async def async_observe(_error, _attempt):
            nonlocal observations
            observations += 1
            return AmbiguousOutcome(resolution=AmbiguousResolution.NOT_ACCEPTED)

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(maxAttempts=2),
            classifyError=lambda _error: RetryDecision(
                RetryClassification.AMBIGUOUS
            ),
            idempotency=IdempotencyMode.OBSERVE_BEFORE_RETRY,
            observeAmbiguous=async_observe,
            clock=clock.monotonic,
            sleeper=clock.async_sleep,
            fullJitter=lambda _upperBound: 0,
        )

        self.assertEqual(result.status, RetryResultStatus.SUCCEEDED)
        self.assertEqual(calls, 2)
        self.assertEqual(observations, 1)

    async def test_returnsCompletedAmbiguousObservation(self) -> None:
        async def async_operation(_attempt):
            raise TimeoutError("response lost")

        async def async_observe(_error, _attempt):
            return AmbiguousOutcome(
                resolution=AmbiguousResolution.COMPLETED,
                value="observed",
            )

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(),
            classifyError=lambda _error: RetryDecision(
                RetryClassification.AMBIGUOUS
            ),
            idempotency=IdempotencyMode.OBSERVE_BEFORE_RETRY,
            observeAmbiguous=async_observe,
        )

        self.assertEqual(result.status, RetryResultStatus.SUCCEEDED)
        self.assertEqual(result.value, "observed")
        self.assertEqual(result.attempts, 1)

    async def test_doesNotRetryNonIdempotentOperation(self) -> None:
        calls = 0

        async def async_operation(_attempt):
            nonlocal calls
            calls += 1
            raise ConnectionError("unknown outcome")

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(),
            classifyError=lambda _error: RetryDecision(
                RetryClassification.AMBIGUOUS
            ),
            idempotency=IdempotencyMode.NON_IDEMPOTENT,
        )

        self.assertEqual(result.status, RetryResultStatus.AMBIGUOUS)
        self.assertEqual(calls, 1)

    async def test_respectsExternalDeadlineCap(self) -> None:
        clock = _FakeClock()

        async def async_operation(_attempt):
            raise RuntimeError("transient")

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(
                initialDelaySeconds=2,
                maximumDelaySeconds=2,
                totalDeadlineSeconds=30,
            ),
            classifyError=lambda _error: RetryDecision(
                RetryClassification.RETRYABLE
            ),
            idempotency=IdempotencyMode.IDEMPOTENT,
            externalDeadlineSeconds=[clock.now + 1],
            clock=clock.monotonic,
            sleeper=clock.async_sleep,
            fullJitter=lambda upperBound: upperBound,
        )

        self.assertEqual(result.status, RetryResultStatus.DEADLINE_EXCEEDED)
        self.assertEqual(clock.delays, [])

    async def test_honorsPreAttemptCancellation(self) -> None:
        cancellation = asyncio.Event()
        cancellation.set()
        called = False

        async def async_operation(_attempt):
            nonlocal called
            called = True

        result = await async_runWithRetries(
            async_operation,
            policy=RetryPolicy(),
            classifyError=lambda _error: RetryDecision(
                RetryClassification.RETRYABLE
            ),
            idempotency=IdempotencyMode.IDEMPOTENT,
            cancellationEvent=cancellation,
        )

        self.assertEqual(result.status, RetryResultStatus.CANCELLED)
        self.assertFalse(called)

    async def test_cancelsDuringRetryDelay(self) -> None:
        cancellation = asyncio.Event()
        sleepStarted = asyncio.Event()

        async def async_operation(_attempt):
            raise RuntimeError("transient")

        async def async_sleep(_delay):
            sleepStarted.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(
            async_runWithRetries(
                async_operation,
                policy=RetryPolicy(),
                classifyError=lambda _error: RetryDecision(
                    RetryClassification.RETRYABLE
                ),
                idempotency=IdempotencyMode.IDEMPOTENT,
                cancellationEvent=cancellation,
                sleeper=async_sleep,
            )
        )
        await sleepStarted.wait()
        cancellation.set()

        result = await task

        self.assertEqual(result.status, RetryResultStatus.CANCELLED)
        self.assertEqual(result.attempts, 1)

    def test_parsesRetryAfterSecondsAndHttpDate(self) -> None:
        now = datetime.datetime(2026, 7, 28, 3, 0, tzinfo=datetime.timezone.utc)

        seconds = parseRetryAfter("12", now=now)
        date = parseRetryAfter("Tue, 28 Jul 2026 03:00:07 GMT", now=now)

        self.assertIsNotNone(seconds)
        self.assertEqual(seconds.delaySeconds, 12)
        self.assertEqual(seconds.source, "retryAfterSeconds")
        self.assertIsNotNone(date)
        self.assertEqual(date.delaySeconds, 7)
        self.assertEqual(date.source, "retryAfterHttpDate")
        self.assertIsNone(parseRetryAfter("invalid", now=now))


if __name__ == "__main__":
    unittest.main()
