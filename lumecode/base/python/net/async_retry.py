from __future__ import annotations

import asyncio
import datetime
import email.utils
import random
import time
from collections.abc import Awaitable, Callable, Iterable
from typing import TypeVar

from lumecode.base.python.net.retry_models import (
    AmbiguousOutcome,
    AmbiguousResolution,
    IdempotencyMode,
    RetryAttempt,
    RetryClassification,
    RetryDecision,
    RetryDelayHint,
    RetryEvent,
    RetryPolicy,
    RetryResult,
    RetryResultStatus,
)


T = TypeVar("T")
Clock = Callable[[], float]
Sleeper = Callable[[float], Awaitable[None]]
Jitter = Callable[[float], float]
Operation = Callable[[RetryAttempt], Awaitable[T]]
Classifier = Callable[[BaseException], RetryDecision]
AmbiguousObserver = Callable[
    [BaseException, RetryAttempt],
    Awaitable[AmbiguousOutcome[T]],
]
EventSink = Callable[[RetryEvent], None]


async def async_runWithRetries(
    operation: Operation[T],
    *,
    policy: RetryPolicy,
    classifyError: Classifier,
    idempotency: IdempotencyMode,
    observeAmbiguous: AmbiguousObserver[T] | None = None,
    cancellationEvent: asyncio.Event | None = None,
    externalDeadlineSeconds: Iterable[float] = (),
    clock: Clock = time.monotonic,
    sleeper: Sleeper = asyncio.sleep,
    fullJitter: Jitter | None = None,
    eventSink: EventSink | None = None,
) -> RetryResult[T]:
    startedAt = clock()
    deadlines = [startedAt + policy.totalDeadlineSeconds]
    deadlines.extend(externalDeadlineSeconds)
    deadline = min(deadlines)
    jitter = fullJitter or (lambda upperBound: random.uniform(0.0, upperBound))
    lastError: BaseException | None = None
    lastClassification: RetryClassification | None = None

    for attemptNumber in range(1, policy.maxAttempts + 1):
        if _isCancelled(cancellationEvent):
            return RetryResult(
                status=RetryResultStatus.CANCELLED,
                attempts=attemptNumber - 1,
                error=asyncio.CancelledError(),
                lastClassification=lastClassification,
            )

        remaining = deadline - clock()
        if remaining <= 0:
            return RetryResult(
                status=RetryResultStatus.DEADLINE_EXCEEDED,
                attempts=attemptNumber - 1,
                error=lastError,
                lastClassification=lastClassification,
            )

        attempt = RetryAttempt(
            attemptNumber=attemptNumber,
            elapsedSeconds=clock() - startedAt,
            remainingSeconds=remaining,
        )
        try:
            value = await asyncio.wait_for(
                operation(attempt),
                timeout=min(policy.perAttemptTimeoutSeconds, remaining),
            )
            return RetryResult(
                status=RetryResultStatus.SUCCEEDED,
                attempts=attemptNumber,
                value=value,
            )
        except asyncio.CancelledError:
            raise
        except TimeoutError as exc:
            lastError = exc
            decision = classifyError(exc)
        except Exception as exc:
            lastError = exc
            decision = classifyError(exc)

        lastClassification = decision.classification
        if decision.classification == RetryClassification.PERMANENT:
            return RetryResult(
                status=RetryResultStatus.PERMANENT_FAILURE,
                attempts=attemptNumber,
                error=lastError,
                lastClassification=lastClassification,
            )

        if decision.classification == RetryClassification.AMBIGUOUS:
            ambiguousResult = await _async_resolveAmbiguous(
                idempotency=idempotency,
                observer=observeAmbiguous,
                error=lastError,
                attempt=attempt,
            )
            if ambiguousResult.resolution == AmbiguousResolution.COMPLETED:
                return RetryResult(
                    status=RetryResultStatus.SUCCEEDED,
                    attempts=attemptNumber,
                    value=ambiguousResult.value,
                    lastClassification=lastClassification,
                )
            if ambiguousResult.resolution != AmbiguousResolution.NOT_ACCEPTED:
                return RetryResult(
                    status=RetryResultStatus.AMBIGUOUS,
                    attempts=attemptNumber,
                    error=lastError,
                    lastClassification=lastClassification,
                )

        if not _canRetry(idempotency):
            return RetryResult(
                status=RetryResultStatus.AMBIGUOUS,
                attempts=attemptNumber,
                error=lastError,
                lastClassification=lastClassification,
            )

        if attemptNumber >= policy.maxAttempts:
            return RetryResult(
                status=RetryResultStatus.EXHAUSTED,
                attempts=attemptNumber,
                error=lastError,
                lastClassification=lastClassification,
            )

        upperBound = min(
            policy.maximumDelaySeconds,
            policy.initialDelaySeconds
            * (policy.multiplier ** (attemptNumber - 1)),
        )
        localDelay = max(0.0, min(upperBound, jitter(upperBound)))
        providerDelay = (
            decision.delayHint.delaySeconds if decision.delayHint is not None else 0.0
        )
        delay = max(localDelay, providerDelay)
        delaySource = (
            decision.delayHint.source
            if decision.delayHint is not None and providerDelay >= localDelay
            else "fullJitter"
        )
        remaining = deadline - clock()
        if delay >= remaining:
            return RetryResult(
                status=RetryResultStatus.DEADLINE_EXCEEDED,
                attempts=attemptNumber,
                error=lastError,
                lastClassification=lastClassification,
            )

        if eventSink is not None:
            eventSink(
                RetryEvent(
                    attemptNumber=attemptNumber,
                    classification=lastClassification,
                    delaySeconds=delay,
                    delaySource=delaySource,
                    remainingSeconds=remaining,
                )
            )
        cancelled = await _async_sleepCancellable(
            delay,
            cancellationEvent,
            sleeper,
        )
        if cancelled:
            return RetryResult(
                status=RetryResultStatus.CANCELLED,
                attempts=attemptNumber,
                error=asyncio.CancelledError(),
                lastClassification=lastClassification,
            )

    raise AssertionError("retry loop terminated without returning")


def parseRetryAfter(
    value: str | None,
    *,
    now: datetime.datetime | None = None,
) -> RetryDelayHint | None:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None

    try:
        seconds = float(stripped)
    except ValueError:
        seconds = -1
    if seconds >= 0:
        return RetryDelayHint(delaySeconds=seconds, source="retryAfterSeconds")

    try:
        parsed = email.utils.parsedate_to_datetime(stripped)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    current = now or datetime.datetime.now(datetime.timezone.utc)
    if current.tzinfo is None:
        raise ValueError("now must include a UTC offset")
    delay = max(0.0, (parsed - current).total_seconds())
    return RetryDelayHint(delaySeconds=delay, source="retryAfterHttpDate")


async def _async_resolveAmbiguous(
    *,
    idempotency: IdempotencyMode,
    observer: AmbiguousObserver[T] | None,
    error: BaseException,
    attempt: RetryAttempt,
) -> AmbiguousOutcome[T]:
    if idempotency != IdempotencyMode.OBSERVE_BEFORE_RETRY or observer is None:
        return AmbiguousOutcome(resolution=AmbiguousResolution.UNRESOLVED)
    return await observer(error, attempt)


def _canRetry(idempotency: IdempotencyMode) -> bool:
    return idempotency in (
        IdempotencyMode.IDEMPOTENT,
        IdempotencyMode.CONDITIONAL,
        IdempotencyMode.OBSERVE_BEFORE_RETRY,
    )


def _isCancelled(cancellationEvent: asyncio.Event | None) -> bool:
    return cancellationEvent is not None and cancellationEvent.is_set()


async def _async_sleepCancellable(
    delay: float,
    cancellationEvent: asyncio.Event | None,
    sleeper: Sleeper,
) -> bool:
    if cancellationEvent is None:
        await sleeper(delay)
        return False

    sleepTask = asyncio.create_task(sleeper(delay))
    cancelTask = asyncio.create_task(cancellationEvent.wait())
    try:
        done, pending = await asyncio.wait(
            {sleepTask, cancelTask},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        return cancelTask in done and cancellationEvent.is_set()
    except asyncio.CancelledError:
        sleepTask.cancel()
        cancelTask.cancel()
        await asyncio.gather(sleepTask, cancelTask, return_exceptions=True)
        raise
