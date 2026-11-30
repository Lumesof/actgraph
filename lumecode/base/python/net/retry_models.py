from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Generic, TypeVar


T = TypeVar("T")


class RetryClassification(StrEnum):
    RETRYABLE = "retryable"
    PERMANENT = "permanent"
    AMBIGUOUS = "ambiguous"


class IdempotencyMode(StrEnum):
    IDEMPOTENT = "idempotent"
    CONDITIONAL = "conditional"
    OBSERVE_BEFORE_RETRY = "observeBeforeRetry"
    NON_IDEMPOTENT = "nonIdempotent"


class AmbiguousResolution(StrEnum):
    COMPLETED = "completed"
    NOT_ACCEPTED = "notAccepted"
    UNRESOLVED = "unresolved"


class RetryResultStatus(StrEnum):
    SUCCEEDED = "succeeded"
    PERMANENT_FAILURE = "permanentFailure"
    EXHAUSTED = "exhausted"
    AMBIGUOUS = "ambiguous"
    CANCELLED = "cancelled"
    DEADLINE_EXCEEDED = "deadlineExceeded"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    maxAttempts: int = 4
    initialDelaySeconds: float = 0.25
    maximumDelaySeconds: float = 8.0
    multiplier: float = 2.0
    perAttemptTimeoutSeconds: float = 30.0
    totalDeadlineSeconds: float = 120.0

    def __post_init__(self) -> None:
        if self.maxAttempts < 1:
            raise ValueError("maxAttempts must be at least one")
        if self.initialDelaySeconds < 0:
            raise ValueError("initialDelaySeconds must be non-negative")
        if self.maximumDelaySeconds < self.initialDelaySeconds:
            raise ValueError(
                "maximumDelaySeconds must be at least initialDelaySeconds"
            )
        if self.multiplier < 1:
            raise ValueError("multiplier must be at least one")
        if self.perAttemptTimeoutSeconds <= 0:
            raise ValueError("perAttemptTimeoutSeconds must be positive")
        if self.totalDeadlineSeconds <= 0:
            raise ValueError("totalDeadlineSeconds must be positive")


@dataclass(frozen=True, slots=True)
class RetryAttempt:
    attemptNumber: int
    elapsedSeconds: float
    remainingSeconds: float


@dataclass(frozen=True, slots=True)
class RetryDelayHint:
    delaySeconds: float
    source: str

    def __post_init__(self) -> None:
        if self.delaySeconds < 0:
            raise ValueError("delaySeconds must be non-negative")
        if not self.source:
            raise ValueError("source must not be empty")


@dataclass(frozen=True, slots=True)
class RetryDecision:
    classification: RetryClassification
    delayHint: RetryDelayHint | None = None


@dataclass(frozen=True, slots=True)
class AmbiguousOutcome(Generic[T]):
    resolution: AmbiguousResolution
    value: T | None = None


@dataclass(frozen=True, slots=True)
class RetryEvent:
    attemptNumber: int
    classification: RetryClassification
    delaySeconds: float | None
    delaySource: str | None
    remainingSeconds: float


@dataclass(frozen=True, slots=True)
class RetryResult(Generic[T]):
    status: RetryResultStatus
    attempts: int
    value: T | None = None
    error: BaseException | None = None
    lastClassification: RetryClassification | None = None


@dataclass(frozen=True, slots=True)
class QuotaFacts:
    remaining: int | None = None
    resetAfterSeconds: float | None = None

    def __post_init__(self) -> None:
        if self.remaining is not None and self.remaining < 0:
            raise ValueError("remaining must be non-negative")
        if self.resetAfterSeconds is not None and self.resetAfterSeconds < 0:
            raise ValueError("resetAfterSeconds must be non-negative")
