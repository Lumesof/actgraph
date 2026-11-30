"""Classification of Docker SDK failures into a retry decision.

Extracted from the Docker supervisor that used to live in
`test_utils/standalone_operator_sidecar_runtime.py`, which was the only place in
the repository that had ever worked out what a Docker failure actually looks
like across registries and daemons: which errno values are worth a retry, what
an authentication failure reads like on Docker Hub versus GCR versus a local
registry, and where the useful text hides inside a chained `requests` response
rather than in `str(exc)`.

That supervisor has since been deleted -- it ran containers with `remove=True`,
parsed a CLI-flag string that silently dropped the flags this backend depends
on, and resolved name conflicts by scraping an identity out of a Docker error
*message*, and none of that was worth keeping. This table was, so it was lifted
out first and this package is now its only consumer. The move is what made the
deletion safe.

Every function here is pure. There is no Docker SDK import and no I/O, which is
what makes the table below testable without a daemon.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Optional

# gRPC-shaped status names some daemons and shims embed in their error text.
# Matched case-insensitively against the rendered message before falling back to
# the HTTP status of a chained `requests` response.
KNOWN_DOCKER_STATUS_CODES = frozenset(
    {
        "ABORTED",
        "ALREADY_EXISTS",
        "CANCELLED",
        "DEADLINE_EXCEEDED",
        "FAILED_PRECONDITION",
        "INTERNAL",
        "INVALID_ARGUMENT",
        "NOT_FOUND",
        "PERMISSION_DENIED",
        "RESOURCE_EXHAUSTED",
        "UNAUTHENTICATED",
        "UNAVAILABLE",
        "UNKNOWN",
    }
)

#: What "you are not allowed to pull this" reads like across registries. Docker
#: Hub says "pull access denied", GCR/AR say "unauthorized", and a daemon with no
#: credential helper says "authentication required".
AUTH_FAILURE_MARKERS = (
    "authentication required",
    "pull access denied",
    "unauthenticated",
    "unauthorized",
)
PERMISSION_FAILURE_MARKERS = (
    "operation not permitted",
    "permission denied",
)
INVALID_REQUEST_MARKERS = (
    "bad parameter",
    "invalid argument",
)
ALREADY_RUNNING_MARKERS = (
    "already started",
    "already running",
    "is already running",
)
NAME_CONFLICT_MARKERS = (
    "is already in use by container",
    "container name",
)
#: EAGAIN, ECONNRESET, ETIMEDOUT, ECONNREFUSED. A daemon socket that answers with
#: one of these is busy or restarting, not misconfigured.
RETRYABLE_DOCKER_ERRNOS = frozenset({11, 104, 110, 111})

#: Markers that mean the image is not present locally and was never pulled. The
#: caller's answer is to pull it, so this is retryable rather than terminal.
MISSING_IMAGE_MARKERS = (
    "no such image",
    "not found",
    "manifest unknown",
    "repository does not exist",
)

#: Retry backoff ceiling. A launch that has already waited five seconds between
#: attempts is not going to be rescued by waiting ten.
MAX_RETRY_DELAY_MS = 5000

_ERRNO_PATTERN = re.compile(r"errno=(\d+)")

CATEGORY_UNKNOWN = "unknown"
CATEGORY_IMAGE_NOT_FOUND = "image_not_found"
CATEGORY_AUTH = "auth"
CATEGORY_PERMISSION_DENIED = "permission_denied"
CATEGORY_TRANSPORT = "transport"
CATEGORY_INVALID_REQUEST = "invalid_request"


@dataclass(frozen=True)
class DockerFailureDetails:
    """One classified Docker failure.

    `retryable` is the only field a caller must branch on; the rest exist so the
    log line names the cause rather than restating the stack trace.
    """

    phase: str
    category: str
    retryable: bool
    message: str
    statusCode: Optional[str] = None
    errno: Optional[int] = None
    causeType: str = ""


def iterExceptionChain(exc: BaseException) -> list[BaseException]:
    """The exception plus everything it was raised from, without cycles.

    The Docker SDK wraps `requests` errors, and the only place the daemon's own
    explanation survives is on the wrapped exception's `response`, so the chain
    has to be walked rather than the outermost exception inspected.
    """
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: Optional[BaseException] = exc
    while current is not None and id(current) not in seen:
        chain.append(current)
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return chain


def stringifyDockerErrorPayload(payload: Any) -> Optional[str]:
    """Render the daemon's JSON error body into one line."""
    if isinstance(payload, dict):
        message = payload.get("message")
        if isinstance(message, str) and message.strip():
            return message.strip()
        errors = payload.get("errors")
        if isinstance(errors, list) and errors:
            parts = [str(part).strip() for part in errors if str(part).strip()]
            if parts:
                return "; ".join(parts)
        compactItems = [f"{key}={value}" for key, value in sorted(payload.items())]
        if compactItems:
            return ", ".join(compactItems)
        return None
    if isinstance(payload, list):
        parts = [str(part).strip() for part in payload if str(part).strip()]
        return "; ".join(parts) if parts else None
    text = str(payload).strip()
    return text or None


def extractDockerHttpErrorExplanation(exc: BaseException) -> Optional[str]:
    """The daemon's own explanation, dug out of a chained HTTP response."""
    for chainedExc in iterExceptionChain(exc):
        response = getattr(chainedExc, "response", None)
        if response is None:
            continue
        try:
            payload = response.json()
        except Exception:  # noqa: BLE001 - a non-JSON body is normal here
            payload = None
        if payload is not None:
            explanation = stringifyDockerErrorPayload(payload)
            if explanation:
                return explanation
        text = str(getattr(response, "text", "") or "").strip()
        if text:
            return text
        reason = str(getattr(response, "reason", "") or "").strip()
        statusCode = getattr(response, "status_code", None)
        if reason and statusCode is not None:
            return f"{statusCode} {reason}"
        if reason:
            return reason
    return None


def formatDockerLaunchException(exc: BaseException) -> str:
    """A human-readable one-liner for a Docker failure."""
    explanation = extractDockerHttpErrorExplanation(exc)
    if explanation:
        return explanation
    text = str(exc).strip()
    if text:
        return text
    return type(exc).__name__


def extractDockerErrno(message: str) -> Optional[int]:
    match = _ERRNO_PATTERN.search(message)
    if match is None:
        return None
    return int(match.group(1))


def extractDockerHttpStatus(exc: BaseException) -> Optional[str]:
    """`HTTP_<status>` for the first chained response that carries one."""
    for chainedExc in iterExceptionChain(exc):
        response = getattr(chainedExc, "response", None)
        if response is None:
            continue
        statusCode = getattr(response, "status_code", None)
        if statusCode is not None:
            return f"HTTP_{statusCode}"
    return None


def extractDockerStatusCode(message: str, exc: BaseException) -> Optional[str]:
    normalized = message.upper()
    for candidate in sorted(KNOWN_DOCKER_STATUS_CODES, key=len, reverse=True):
        if (
            f"ERROR={candidate}" in normalized
            or f"STATUSCODE.{candidate}" in normalized
            or f"{candidate}:" in normalized
            or normalized.startswith(candidate)
        ):
            return candidate
    return extractDockerHttpStatus(exc)


def shouldAutoPullDockerImage(errorText: str) -> bool:
    """Whether the failure means "the image is not here yet"."""
    lowered = errorText.lower()
    return any(marker in lowered for marker in MISSING_IMAGE_MARKERS)


def isDockerNameConflictFailure(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in NAME_CONFLICT_MARKERS)


def isDockerAlreadyRunningFailure(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in ALREADY_RUNNING_MARKERS)


def classifyDockerFailure(*, phase: str, exc: BaseException) -> DockerFailureDetails:
    """Classify one Docker failure into a category and a retry decision.

    Ordering is load-bearing. A missing image is checked first because its text
    ("not found") overlaps with everything else; an auth failure is checked
    before transport because a 401 also carries an HTTP status that the transport
    branch would otherwise claim.
    """
    message = formatDockerLaunchException(exc)
    lowered = message.lower()
    statusCode = extractDockerStatusCode(message, exc)
    errorNumber = extractDockerErrno(message)
    category = CATEGORY_UNKNOWN
    retryable = False

    if shouldAutoPullDockerImage(message):
        category = CATEGORY_IMAGE_NOT_FOUND
        retryable = True
    elif any(marker in lowered for marker in AUTH_FAILURE_MARKERS):
        category = CATEGORY_AUTH
    elif any(marker in lowered for marker in PERMISSION_FAILURE_MARKERS):
        category = CATEGORY_PERMISSION_DENIED
    elif (
        statusCode in ("DEADLINE_EXCEEDED", "UNAVAILABLE")
        or errorNumber in RETRYABLE_DOCKER_ERRNOS
    ):
        category = CATEGORY_TRANSPORT
        retryable = True
    elif statusCode in ("FAILED_PRECONDITION", "INVALID_ARGUMENT") or any(
        marker in lowered for marker in INVALID_REQUEST_MARKERS
    ):
        category = CATEGORY_INVALID_REQUEST

    return DockerFailureDetails(
        phase=phase,
        category=category,
        retryable=retryable,
        message=message,
        statusCode=statusCode,
        errno=errorNumber,
        causeType=type(exc).__name__,
    )


def formatDockerFailureDetails(details: DockerFailureDetails) -> str:
    parts = [
        f"phase={details.phase}",
        f"category={details.category}",
        f"retryable={'true' if details.retryable else 'false'}",
    ]
    if details.statusCode:
        parts.append(f"status_code={details.statusCode}")
    if details.errno is not None:
        parts.append(f"errno={details.errno}")
    if details.causeType:
        parts.append(f"cause_type={details.causeType}")
    parts.append(f"message={details.message}")
    return " ".join(parts)


def computeDockerRetryDelaySeconds(*, attemptIndex: int, backoffMs: int) -> float:
    """Exponential backoff for attempt `attemptIndex` (1-based), capped."""
    if backoffMs <= 0:
        return 0.0
    multiplier = max(0, attemptIndex - 1)
    delayMs = min(backoffMs * (2**multiplier), MAX_RETRY_DELAY_MS)
    return delayMs / 1000.0
