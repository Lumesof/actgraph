"""Public Lumesof Python SDK implementation.

This module intentionally contains the concrete implementations behind the
``lumesof.actgraph`` public import surface. Types and methods documented here
are expected to be consumed directly by SDK users.

The SDK talks to one ActGraph cluster through its cluster API: one HTTP base
URL, served by the cluster's gateway (managed cluster API boundary design
§9, §14). It dials no Flow Server, Config Query or substrate target and owns
no substrate session; a synchronous call is one HTTP request and the gateway
owns the session behind it. Submit, start and the wait between them are the
caller's, with the caller's budgets; every lifecycle request carries its
deadline as ``X-Lumesof-Timeout-Ms``: the client's, or the request's budget,
never more than the cluster API's 90 s request ceiling (§9). Every request
carries ``ActGraph-SDK-Version`` (§9.1) so the gateway can refuse an SDK older
than it supports.

The cluster API holds one request at most 90 s. An unkeyed call or inject
whose ``timeout_ms`` would be above 90 000 is refused here with ``ValueError``,
nothing sent. A keyed call (``idempotencyKey``) may run longer: when the
cluster API answers 202 ``CALL_IN_PROGRESS`` the SDK resends the same key with
the time left to the deadline it fixed at the first attempt, until the reply
or the deadline (boundary design §11, §14), pinned to the job the 202 named
by its opaque ``job_pin`` (sent back as ``expected_job_pin``): a resend never
becomes a new call on another job.

Results are frozen dataclasses parsed from the gateway's JSON, never
protobufs. Every refusal the gateway answers arrives as ``ClusterApiError``
(or a subclass), carrying the envelope's code, message, request ID and
retryability.

A cluster whose service identity authority is ``lumesof`` refuses list, get,
start, cancel, delete and pod health without a reusable cluster capability
carrying the route's action (boundary design §10.2): ``jobs.read`` for list and
get, ``jobs.cancel`` for start, cancel and delete, ``cluster.read`` for pod
health. ``Client(capability_token_provider=...)`` supplies it; the SDK sends it
in ``X-Lumesof-Capability-Token`` and mints nothing itself.

``httpx`` is imported when a client first needs it, not when this module is
imported: ``lumesof.actgraph`` is also the import surface operators and graphs
use (``Operator``, ``Graph``), and their images do not ship the HTTP client.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
import importlib.metadata
import logging
import math
import re
import time
from typing import TYPE_CHECKING, Any, Literal, TypeVar
from urllib.parse import urlsplit

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2

if TYPE_CHECKING:
    import httpx

_LOGGER = logging.getLogger(__name__)
_T = TypeVar("_T")

JobType = Literal["sync", "async"]
ClientType = Literal["auto", "sync", "async"]

#: The header the gateway reads the SDK's version from (design §9.1); the
#: gateway's own name for it is `cluster_api.sdk_version.SDK_VERSION_HEADER`.
SDK_VERSION_HEADER = "ActGraph-SDK-Version"
_DISTRIBUTION = "lumesof-actgraph"
#: The version sent when the `lumesof-actgraph` distribution is not installed
#: (a Bazel run of the in-repository sources): a PEP 440 development release
#: below every published version, and not below the gateway's default minimum
#: of `0` (`0.0.0.dev0` would be: a development release sorts before its
#: release, so the default gateway would refuse every in-repository caller).
UNINSTALLED_SDK_VERSION = "0.0.1.dev0"

_JOB_TYPE_SYNCHRONOUS = "SYNCHRONOUS"
_JOB_TYPE_ASYNCHRONOUS = "ASYNCHRONOUS"
_STATUS_PREFIX = "JOB_STATUS_"
_START_JOB_READY_TIMEOUT_SECONDS = 60.0
_STATUS_POLL_INTERVAL_SECONDS = 0.5
_WAIT_FOR_STATUS_DEFAULT_TIMEOUT_SECONDS = 120.0
_SYNC_CALL_DEFAULT_TIMEOUT_MS = 60_000
#: The debug hold ``enableDebug`` asks for when no ``debugHoldSeconds`` is
#: given: one hour (design §9.2).
_DEFAULT_DEBUG_HOLD_SECONDS = 3_600
#: The least budget the start loop sends a start with: less, and the start
#: would run on in the cluster after the SDK has given up on it.
_MIN_START_BUDGET_SECONDS = 0.05
#: No `JOB_NOT_STARTED` retry is sent with less than this left to the call's
#: absolute deadline.
_MIN_RETRY_BUDGET_SECONDS = 0.05
#: The least time ``Job.async_waitForStatus`` gives one status read, even
#: when less of its budget is left.
_MIN_STATUS_READ_SECONDS = 1.0
#: How much longer than a request's own deadline the SDK waits for the HTTP
#: answer: the gateway answers a deadline that ran out itself (an invoke's
#: `OUTCOME_UNKNOWN` up to five seconds past it), and that answer must still
#: arrive.
_HTTP_MARGIN_SECONDS = 15.0
#: The header that carries a lifecycle request's deadline to the gateway, which
#: bounds its own Flow Server call by it (design §9).
_TIMEOUT_HEADER = "X-Lumesof-Timeout-Ms"
#: The cluster API's request ceiling (boundary design §9): it holds one request
#: at most this long. The gateway's own copy is `REQUEST_HOLD_SECONDS` and
#: `MAX_UNKEYED_TIMEOUT_MS` in `cluster_api/deadlines.py`; this externalizable
#: module cannot import it.
_REQUEST_CEILING_SECONDS = 90.0
#: The largest `timeout_ms` an invoke or inject without an idempotency key may
#: send, and the largest `X-Lumesof-Timeout-Ms`.
_MAX_UNKEYED_TIMEOUT_MS = 90_000
_UNKEYED_TIMEOUT_REFUSAL = (
    f"timeout_ms above {_MAX_UNKEYED_TIMEOUT_MS} needs an idempotency_key: "
    "a request is held at most 90 s"
)
#: The cluster API's 202 answer to a keyed invoke still running at its request
#: ceiling (boundary design §9, §11): the SDK resends the key.
_CALL_IN_PROGRESS = "CALL_IN_PROGRESS"
#: A 202's opaque `job_pin` (boundary design §11): the gateway's
#: `idempotency.JOB_PIN_PATTERN`; this externalizable module cannot import it.
_JOB_PIN_PATTERN = re.compile(r"^[0-9a-f]{32}$")
#: The pause before a keyed invoke's resend after a 202 whose resend failed
#: retryably, when the answer named no `Retry-After`: the first, then doubled
#: up to the last.
_IN_PROGRESS_RESEND_FIRST_BACKOFF_SECONDS = 1.0
_IN_PROGRESS_RESEND_MAX_BACKOFF_SECONDS = 10.0
#: The job capability token on submit (managed cluster API boundary design
#: §10.1): the bare token, never `Authorization`, which is the customer's. The
#: gateway spells the same name in
#: `lumecode/actgraph/runtime/v1/cluster_api/jobs_routes.py`
#: (`CAPABILITY_TOKEN_HEADER`); this externalizable module cannot import it.
_CAPABILITY_TOKEN_HEADER = "X-Lumesof-Capability-Token"
#: The reusable cluster capability's actions, one per protected route
#: (boundary design §10.2). Spelled as `job_capability_tokens.contract` spells
#: them (`JOBS_READ`, `JOBS_CANCEL`, `CLUSTER_READ`); this externalizable
#: module cannot import it.
JOBS_READ_ACTION = "jobs.read"
JOBS_CANCEL_ACTION = "jobs.cancel"
CLUSTER_READ_ACTION = "cluster.read"
#: How long the HTTP client the SDK makes for itself waits to connect. It sets
#: no read, write or pool bound of its own: every request the SDK sends carries
#: a deadline of at most the cluster API's 90 s ceiling and waits that long plus
#: a margin (design §9).
_OWN_CLIENT_CONNECT_TIMEOUT_SECONDS = 10.0
#: How long the SDK's own client keeps an idle pooled connection for reuse:
#: well under the cluster API's keep-alive (75 s), so a request is never sent
#: on a connection the gateway is closing; httpx's 5 s default equals uvicorn's
#: and races it.
POOL_KEEPALIVE_EXPIRY_SECONDS = 30.0
#: Statuses a job never leaves.
_FINAL_STATUSES = frozenset({"FINISHED", "FAILED", "CANCELLED"})
_CANCELLING_STATUSES = frozenset({"CANCEL_PENDING", "CANCELLED"})
#: Statuses at which a job can no longer be started.
_NOT_STARTABLE_STATUSES = frozenset({"CANCEL_PENDING", *_FINAL_STATUSES})
_STARTED_STATUS = "STARTED"
_CREATED_STATUS = "CREATED"
#: The data plane's answer for an app whose job is submitted but not started
#: (design §9, §12): retryable, and retried within the caller's wait budget.
_JOB_NOT_STARTED = "JOB_NOT_STARTED"
_OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"
#: The SDK's code for a request it could not send: DNS failure, refused
#: connection, TLS handshake or verification failure, connect timeout
#: (boundary design §14). Not retryable; status 0.
_CLUSTER_NOT_REACHABLE = "CLUSTER_NOT_REACHABLE"
#: The SDK's code for a read sent and not answered: a timeout or a broken
#: connection after sending (boundary design §14). Retryable; status 0. The
#: gateway answers the same code, with its own status, for its own deadline.
_DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
_REQUEST_ID_HEADER = "X-Request-Id"
#: An invoke's or an inject's `idempotencyKey` is 1 to this many bytes of
#: UTF-8, the gateway's bound (design §9).
_MAX_IDEMPOTENCY_KEY_BYTES = 256
#: The constructor arguments of the SDK that dialed Flow Server and Config
#: Query directly. Each is refused by name.
_DIRECT_TARGET_ARGUMENTS = (
    "flowServerTarget",
    "configServiceTarget",
    "tlsCaCertPath",
    "endpointRemapper",
)


def _resolveSdkVersion() -> str:
    try:
        return importlib.metadata.version(_DISTRIBUTION)
    except importlib.metadata.PackageNotFoundError:
        return UNINSTALLED_SDK_VERSION


#: The version this SDK reports in `ActGraph-SDK-Version`: the installed
#: `lumesof-actgraph` distribution's, else `UNINSTALLED_SDK_VERSION`.
SDK_VERSION = _resolveSdkVersion()


def _importHttpx():
    import httpx

    return httpx


# ----------------------------------------------------------------- errors


class ClusterApiError(Exception):
    """A request the cluster API refused or failed, from its error envelope.

    Attributes:
        code: The envelope's upper-snake code, e.g. ``FAILED_PRECONDITION``,
            ``NOT_FOUND``, ``UNSUPPORTED_SDK_VERSION``. An answer that was not
            an envelope (a proxy's error page) is ``HTTP_<status>``.
        message: The envelope's message.
        request_id: The gateway's request ID, for correlating with its logs;
            empty when the SDK raised the error without an answer.
        retryable: Whether the gateway says the same request may be retried.
        status: The HTTP status; 0 when there was no answer.
        reason: The envelope's ``reason``, an upper-snake refinement of
            ``code`` to branch on; empty when the envelope carries none. A
            sync call with an ``idempotencyKey`` whose reply was too large to
            retain is ``FAILED_PRECONDITION`` with reason
            ``IDEMPOTENT_REPLY_TOO_LARGE``: the call ran.
    """

    def __init__(
        self,
        *,
        code: str,
        message: str,
        request_id: str,
        retryable: bool,
        status: int,
        reason: str = "",
    ) -> None:
        detail = f"{code}: {message}"
        if reason:
            detail = f"{code} ({reason}): {message}"
        if request_id:
            detail = f"{detail} (request_id={request_id})"
        super().__init__(detail)
        self.code = code
        self.message = message
        self.request_id = request_id
        self.retryable = retryable
        self.status = status
        self.reason = reason
        # The answer's `Retry-After` in seconds, when it named one.
        self._retryAfterSeconds: float | None = None
        # Whether the cluster API's own error envelope carried this error,
        # rather than the SDK or something in front of the gateway.
        self._fromGatewayEnvelope = False


def _retryAfterSeconds(response: Any) -> float | None:
    """`response`'s `Retry-After` in seconds; None when absent or not a number of seconds."""
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        seconds = float(value.strip())
    except ValueError:
        return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


def _isNotReachable(exc: ClusterApiError) -> bool:
    """Whether the SDK itself raised `exc` because it could not send the
    request (`_CLUSTER_NOT_REACHABLE`, status 0): nothing was sent."""
    return exc.code == _CLUSTER_NOT_REACHABLE and exc.status == 0


class SyncCallOutcomeUnknownError(ClusterApiError):
    """A sync call ended without a determinable outcome.

    The gateway answers ``OUTCOME_UNKNOWN`` when the call reached the job and
    no reply came back in time, and the SDK raises this itself when the HTTP
    exchange of a request that changes something -- a submit, a start, a
    cancel, a delete, a sync call or an inject -- broke after the request was
    sent, or something in front of the gateway answered it with a server
    error: either way the request may or may not have been applied. This is deliberately distinct
    from a refusal before anything was sent. A caller that retries must supply
    its own idempotency key (a submit's capability token is one; a sync call
    or an inject takes ``idempotencyKey``, resent unchanged) rather than
    assume the work did not happen.
    """


class _JobStartRefusedError(RuntimeError):
    """The job reached a status it cannot be started from (``RuntimeError``).

    Attributes:
        jobId: The job, which exists.
        lastStatus: The status it reached.
    """

    def __init__(self, message: str, *, jobId: str, lastStatus: str) -> None:
        super().__init__(message)
        self.jobId = jobId
        self.lastStatus = lastStatus


class _JobStartTimeoutError(TimeoutError):
    """The job was not started within the budget (``TimeoutError``).

    Attributes:
        jobId: The job, which exists.
        lastStatus: The last status read, ``UNKNOWN`` when none was.
    """

    def __init__(self, message: str, *, jobId: str, lastStatus: str) -> None:
        super().__init__(message)
        self.jobId = jobId
        self.lastStatus = lastStatus


class JobResolutionError(Exception):
    """Raised when a job identifier does not name a job the cluster reports.

    Attributes:
        jobId: Requested job id.
        reason: Human-readable lookup failure reason.
    """

    def __init__(self, *, jobId: str, reason: str) -> None:
        super().__init__(f"job {jobId}: {reason}")
        self.jobId = jobId
        self.reason = reason


@dataclass
class JobClientTypeError(Exception):
    """Raised when an unsupported job client type selector is requested.

    Attributes:
        requestedType: Unsupported selector string supplied by the caller.
    """

    requestedType: str


@dataclass
class JobTypeMismatchError(Exception):
    """Raised when a caller requests sync/async behavior incompatible with a job.

    Attributes:
        jobId: Job identifier.
        requestedType: Requested client type.
        actualType: Actual job type the cluster reports.
    """

    jobId: str
    requestedType: str
    actualType: str


# ---------------------------------------------------------------- results


#: A job artifact's manifest is named by digest only: a tag moves, and a
#: submission must not (managed cluster API boundary design §9).
_MANIFEST_DIGEST_PATTERN = re.compile(r"sha256:[a-f0-9]{64}")


@dataclass(frozen=True)
class JobArtifactRef:
    """A job stored in LORe, which the cluster fetches itself (``jobArtifact``).

    Attributes:
        loreInstance: The LORe instance the job was pushed to.
        jobName: The job's name in that instance.
        manifestDigest: The pushed manifest's digest, ``sha256:`` and 64
            lower-case hex digits; never a tag.

    Raises:
        ValueError: an empty field, or a ``manifestDigest`` that is not a
            sha256 digest.
    """

    loreInstance: str
    jobName: str
    manifestDigest: str

    def __post_init__(self) -> None:
        for name in ("loreInstance", "jobName", "manifestDigest"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"JobArtifactRef.{name} must be a non-empty string")
        if _MANIFEST_DIGEST_PATTERN.fullmatch(self.manifestDigest) is None:
            raise ValueError(
                "JobArtifactRef.manifestDigest must be a sha256 digest "
                "(sha256: and 64 lower-case hex digits), never a tag"
            )


@dataclass(frozen=True)
class JobInfo:
    """One job as the cluster API lists it.

    Attributes:
        jobId: The job's UUID string.
        status: Status name, e.g. ``STARTED``, ``CANCELLED``.
        owner: The submitting principal.
        appId: The application ID.
        jobType: ``"sync"`` or ``"async"``; None only on the answer of a
            submit by reference whose read-back failed, since the SDK never
            held the job's bytes (see ``Client.async_submitJob``).
        createdAt: RFC 3339 timestamp, as the gateway returns it, or None.
        updatedAt: RFC 3339 timestamp, as the gateway returns it, or None.
    """

    jobId: str
    status: str
    owner: str
    appId: str
    jobType: JobType | None
    createdAt: str | None
    updatedAt: str | None


@dataclass(frozen=True)
class JobStatus:
    """One job's current status (``GET /v1/jobs/{job_id}``).

    Attributes:
        jobId: The job's UUID string.
        status: Status name, e.g. ``STARTED``.
        message: Flow Server's status message, e.g. a failure reason.
        updatedAt: RFC 3339 timestamp, as the gateway returns it, or None.
    """

    jobId: str
    status: str
    message: str
    updatedAt: str | None


@dataclass(frozen=True)
class CancelResult:
    """A cancellation the cluster accepted. Cancellation is asynchronous:
    wait for ``CANCELLED`` with ``Job.async_waitForStatus``."""

    jobId: str


@dataclass(frozen=True)
class DeleteResult:
    """A deletion the cluster performed: the job's resources are destroyed,
    debug-held or not, and its record is removed."""

    jobId: str


@dataclass(frozen=True)
class InjectResult:
    """A message the job's injector link accepted.

    Attributes:
        accepted: True: the message reached the link, not that operators
            processed it.
        traceId: The message's trace ID, which the cluster generated.
    """

    accepted: bool
    traceId: str


#: What ``Client(capability_token_provider=...)`` takes: given a route's
#: action, the reusable cluster capability to send for it, or None to send none.
CapabilityTokenProvider = Callable[[str], Awaitable["str | None"]]
#: `_async_lifecycleRequest`'s default for `capabilityToken`: ask the provider.
_FROM_PROVIDER: Any = object()


# ---------------------------------------------------------------- helpers


def _normalizeJobType(jobType: str) -> JobType:
    normalized = (jobType or "").strip().lower()
    if normalized in ("sync", _JOB_TYPE_SYNCHRONOUS.lower()):
        return "sync"
    if normalized in ("async", _JOB_TYPE_ASYNCHRONOUS.lower()):
        return "async"
    raise ValueError(f"Unsupported job type '{jobType}'.")


def _jobTypeFromDag(dagBytes: bytes) -> JobType:
    """The job type a DAG the cluster accepted has: synchronous with a
    SYNC_INJECTOR and a SYNC_RETRIEVER, asynchronous otherwise (Flow Server
    refuses every other link combination at submit)."""
    from lumecode.actgraph.runtime.v1.flow_server import dag_pb2

    dag = dag_pb2.Dag()
    dag.ParseFromString(dagBytes)
    linkTypes = {link.link_type for link in dag.links}
    if dag_pb2.Link.SYNC_INJECTOR in linkTypes and dag_pb2.Link.SYNC_RETRIEVER in linkTypes:
        return "sync"
    return "async"


def _normalizeStatus(status: str) -> str:
    return (status or "").strip().upper().removeprefix(_STATUS_PREFIX)


def _jobInfoFromJson(item: Mapping[str, Any]) -> JobInfo:
    return JobInfo(
        jobId=item["job_id"],
        status=item["status"],
        owner=item.get("owner", ""),
        appId=item.get("app_id", ""),
        jobType=_normalizeJobType(item.get("job_type", "")),
        createdAt=item.get("created_at"),
        updatedAt=item.get("updated_at"),
    )


def _requireBytes(name: str, value: object) -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise TypeError(
        f"{name} must be bytes, got {type(value).__name__}; serialize a protobuf message "
        f"with SerializeToString()"
    )


def _requireTypeUrl(typeUrl: str) -> str:
    if not isinstance(typeUrl, str) or not typeUrl.strip():
        raise ValueError("payloadTypeUrl must be a non-empty type URL")
    return typeUrl


def _base64(payload: bytes) -> str:
    return base64.b64encode(payload).decode("ascii")


def _serializationFormatName(value: int) -> str:
    """`value`'s `OpNetPayloadType.SerializationFormat` name, as the wire carries it."""
    formats = opnet_types_pb2.OpNetPayloadType.SerializationFormat
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            f"payloadSerializationFormat must be an OpNetPayloadType.SerializationFormat "
            f"value, got {type(value).__name__}"
        )
    try:
        name = formats.Name(value)
    except ValueError:
        name = ""
    if name not in ("PROTO", "JSON", "CUSTOM"):
        raise ValueError(
            f"payloadSerializationFormat {value} is not PROTO, JSON or CUSTOM"
        )
    return name


def _requireDebugHold(debugHoldSeconds: int | None) -> int | None:
    """The debug hold to send (design §9.2): None for none, 0 indefinite, N seconds."""
    if debugHoldSeconds is None:
        return None
    if isinstance(debugHoldSeconds, bool) or not isinstance(debugHoldSeconds, int):
        raise TypeError(
            f"debugHoldSeconds must be an int or None, got {type(debugHoldSeconds).__name__}"
        )
    if debugHoldSeconds < 0:
        raise ValueError("debugHoldSeconds must be >= 0 (0 holds until the job is deleted)")
    return debugHoldSeconds


def _requireIdempotencyKey(idempotencyKey: object) -> str:
    """`idempotencyKey` when it is 1 to 256 bytes of UTF-8, as the gateway requires (design §9).

    Anything else is `ValueError` naming the argument, raised before a
    request is sent. The message never echoes the key.
    """
    if not isinstance(idempotencyKey, str):
        raise ValueError(
            f"idempotencyKey must be a str or None, got {type(idempotencyKey).__name__}"
        )
    try:
        size = len(idempotencyKey.encode("utf-8"))
    except UnicodeEncodeError:
        # A lone surrogate has no UTF-8 encoding.
        raise ValueError("idempotencyKey must be valid UTF-8") from None
    if not 1 <= size <= _MAX_IDEMPOTENCY_KEY_BYTES:
        raise ValueError(
            f"idempotencyKey must be 1 to {_MAX_IDEMPOTENCY_KEY_BYTES} bytes of UTF-8, "
            f"got {size}"
        )
    return idempotencyKey


def _dataPlaneCall(
    *,
    payload: bytes,
    payloadTypeUrl: str,
    payloadSerializationFormat: int,
    deadlineTsUnixMs: int,
    timeoutMs: int,
    idempotencyKey: str | None,
) -> tuple[dict[str, Any], int]:
    """An invoke's or an inject's body, and its deadline in unix ms.

    An absolute `deadlineTsUnixMs` (above 0) is the deadline, and the body's
    ``timeout_ms`` is the time left to it; `timeoutMs` is the relative
    timeout used when no absolute deadline is given. Only ``timeout_ms`` is
    sent: the gateway takes the absolute deadline on its own clock (boundary
    design §9). An `idempotencyKey` is sent as ``idempotency_key``; None
    sends no such field. Without one, a ``timeout_ms`` above 90 000 is
    `ValueError`: the cluster API holds a request at most 90 s.
    """
    body: dict[str, Any] = {
        "payload_base64": _base64(_requireBytes("payload", payload)),
        "payload_type_url": _requireTypeUrl(payloadTypeUrl),
        "payload_serialization_format": _serializationFormatName(payloadSerializationFormat),
    }
    if idempotencyKey is not None:
        body["idempotency_key"] = _requireIdempotencyKey(idempotencyKey)
    nowMs = int(time.time() * 1000)
    if deadlineTsUnixMs > 0:
        deadlineMs = int(deadlineTsUnixMs)
        body["timeout_ms"] = max(deadlineMs - nowMs, 1)
    else:
        body["timeout_ms"] = max(int(timeoutMs), 1)
        deadlineMs = nowMs + body["timeout_ms"]
    if idempotencyKey is None and body["timeout_ms"] > _MAX_UNKEYED_TIMEOUT_MS:
        raise ValueError(_UNKEYED_TIMEOUT_REFUSAL)
    return body, deadlineMs


def _errorFromResponse(
    response: "httpx.Response", *, outcomeUnknownAfterSend: bool = False
) -> ClusterApiError:
    """The refusal `response` carries.

    With `outcomeUnknownAfterSend` (a submit, start, cancel, delete, invoke or inject), a server error
    that is not the gateway's envelope -- a proxy's 502/503/504, Cloudflare's
    52x -- is `SyncCallOutcomeUnknownError`: whatever answered stood between
    the SDK and the gateway, and cannot say whether the request reached the
    job.
    """
    requestId = response.headers.get(_REQUEST_ID_HEADER, "")
    try:
        envelope = response.json()["error"]
        code = str(envelope["code"])
        message = str(envelope["message"])
        requestId = str(envelope.get("request_id") or requestId)
        retryable = bool(envelope["retryable"])
        reason = str(envelope.get("reason") or "")
    except (ValueError, KeyError, TypeError):
        # Not the gateway's envelope: something in front of it answered.
        if outcomeUnknownAfterSend and response.status_code >= 500:
            return SyncCallOutcomeUnknownError(
                code=_OUTCOME_UNKNOWN,
                message=(
                    f"something in front of the cluster API answered the call with HTTP "
                    f"{response.status_code}; it may have run: {response.text[:200]}"
                ),
                request_id=requestId,
                retryable=False,
                status=response.status_code,
            )
        return ClusterApiError(
            code=f"HTTP_{response.status_code}",
            message=response.text[:200],
            request_id=requestId,
            retryable=response.status_code in (502, 503, 504),
            status=response.status_code,
        )
    errorClass = SyncCallOutcomeUnknownError if code == _OUTCOME_UNKNOWN else ClusterApiError
    error = errorClass(
        code=code,
        message=message,
        request_id=requestId,
        retryable=retryable,
        status=response.status_code,
        reason=reason,
    )
    error._retryAfterSeconds = _retryAfterSeconds(response)
    error._fromGatewayEnvelope = True
    return error


def _validateBaseUrl(baseUrl: object) -> str:
    if not isinstance(baseUrl, str) or not baseUrl.strip():
        raise TypeError("Client requires base_url, the cluster API's base URL (https://...)")
    candidate = baseUrl.strip()
    scheme = urlsplit(candidate).scheme.lower()
    if scheme in ("http", "https") and urlsplit(candidate).netloc:
        return candidate.rstrip("/")
    if scheme in ("tcp", "unix", "tls", "grpc", "grpcs") or not scheme:
        raise ValueError(
            f"base_url {candidate!r} is not an HTTP URL: the SDK no longer dials Flow Server or "
            f"Config Query targets; pass the cluster API's base URL, e.g. "
            f"Client('https://<cluster-api-host>')"
        )
    raise ValueError(f"base_url {candidate!r} must be an http:// or https:// URL")


def _refuseDirectTargets(owner: str, replacement: str, legacy: Mapping[str, object]) -> None:
    named = [name for name in _DIRECT_TARGET_ARGUMENTS if name in legacy]
    if named:
        raise TypeError(
            f"{owner} no longer accepts {', '.join(named)}: the SDK talks only to the cluster "
            f"API and dials no Flow Server, Config Query or substrate target; {replacement}"
        )
    if legacy:
        raise TypeError(f"{owner} got unexpected keyword arguments: {', '.join(sorted(legacy))}")


async def _async_retryWhileNotStarted(
    attempt: Callable[[], Awaitable[_T]],
    *,
    readyWaitSeconds: float,
    callDeadlineUnixMs: int = 0,
) -> _T:
    """`attempt()`, retried while the app's job is not started yet (design §12).

    The gateway answers an app whose job is submitted but not started
    `JOB_NOT_STARTED`; the call is tried again every half second until
    `readyWaitSeconds` has passed, and that refusal is raised then (at once
    for 0). A `callDeadlineUnixMs` above 0 is the call's absolute deadline:
    the retry also stops there and raises the last refusal, sending no
    attempt with less than 50 ms left to it. Every other answer is returned
    or raised as it is.
    """
    readyWaitEnds = time.monotonic() + readyWaitSeconds
    while True:
        try:
            return await attempt()
        except ClusterApiError as exc:
            if exc.code != _JOB_NOT_STARTED:
                raise
            notStarted = exc
        remaining = readyWaitEnds - time.monotonic()
        if callDeadlineUnixMs > 0:
            remaining = min(
                remaining,
                callDeadlineUnixMs / 1000.0 - time.time() - _MIN_RETRY_BUDGET_SECONDS,
            )
        if remaining <= 0:
            raise notStarted
        _LOGGER.info(
            f"The app's job is not started yet; retrying for up to {remaining:.1f}s more"
        )
        await asyncio.sleep(min(_STATUS_POLL_INTERVAL_SECONDS, remaining))
        if callDeadlineUnixMs > 0 and int(time.time() * 1000) >= callDeadlineUnixMs:
            # The sleep overran the call's deadline: a retry would send a passed one.
            raise notStarted


# ----------------------------------------------------------------- client


class Client:
    """Top-level SDK entrypoint: one ActGraph cluster's cluster API.

    ``Client`` submits, starts, lists, reads, cancels and deletes jobs, and
    produces ``Job`` handles whose sync and async clients call running jobs.
    Every call is an HTTP request to ``base_url``; nothing else is dialed.
    """

    def __init__(
        self,
        base_url: str | None = None,
        *,
        http_client: "httpx.AsyncClient | None" = None,
        timeout_seconds: float | None = None,
        capability_token_provider: CapabilityTokenProvider | None = None,
        **legacy: object,
    ) -> None:
        """Create an SDK client.

        Args:
            base_url: The cluster API's base URL, ``https://...`` (for a local
                cluster, the URL of a port-forward to the gateway). Requests go
                to ``<base_url>/v1/...``.
            http_client: An ``httpx.AsyncClient`` to send requests with, for
                custom TLS, proxies or transports. The caller keeps ownership:
                ``async_close`` does not close it. When None the client makes
                and owns one, which waits up to 10 seconds to connect and
                sets no other bound.
            timeout_seconds: The deadline of each lifecycle request (submit,
                start, list, get, cancel, delete). Every one carries a deadline
                to the cluster API as ``X-Lumesof-Timeout-Ms``, which bounds
                the cluster's own work by it, and the SDK waits that long plus
                a margin for the answer: this one, never more than the cluster
                API's 90 s request ceiling. A value above 90 is accepted and
                each request is held to 90 s; the waits that poll
                (``async_startJobWhenReady``, ``Job.async_waitForStatus``) keep
                their whole budget across their requests. When None (the
                default) each request carries the 90 s ceiling, or the shorter
                budget of the call that sends it. A sync call or an inject has
                its own deadline, ``timeoutMs``.
            capability_token_provider: An async callable given a route's
                action -- ``"jobs.read"`` (list, get), ``"jobs.cancel"``
                (start, cancel, delete) or ``"cluster.read"`` (pod health) --
                and returning the reusable cluster capability to send for it
                in ``X-Lumesof-Capability-Token`` (never ``Authorization``),
                or None to send none. It is awaited before each such request,
                so it should cache what it mints; whatever it raises
                propagates unchanged, except once a submit has answered:
                ``async_submitJob``'s read-back then returns the submit's
                answer, and its start (``startJob``) polls again, as on a
                failed read. A ``lumesof`` cluster refuses those
                routes without it (``ClusterApiError`` ``UNAUTHENTICATED``,
                401; ``PERMISSION_DENIED``, 403, for a token without the
                action); a ``fake`` one does not read it. Submit carries its
                own one-use token (``capabilityToken``), never this one.
                None (the default) sends no capability.

        Raises:
            TypeError: for the arguments of the SDK that dialed Flow Server
                and Config Query (``flowServerTarget``, ``configServiceTarget``,
                ``tlsCaCertPath``, ``endpointRemapper``), naming the
                replacement, or when ``base_url`` is missing.
            ValueError: when ``base_url`` is not an http(s) URL, e.g. a
                ``tcp://`` Flow Server target, or ``timeout_seconds`` is not
                positive.
        """
        _refuseDirectTargets("Client", "pass Client(base_url='https://<cluster-api-host>')", legacy)
        self._baseUrl = _validateBaseUrl(base_url)
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0, or None for no deadline")
        self._timeoutSeconds = None if timeout_seconds is None else float(timeout_seconds)
        self._capabilityTokenProvider = capability_token_provider
        if http_client is None:
            httpx = _importHttpx()
            self._http = httpx.AsyncClient(
                timeout=httpx.Timeout(None, connect=_OWN_CLIENT_CONNECT_TIMEOUT_SECONDS),
                limits=httpx.Limits(
                    max_connections=100,
                    max_keepalive_connections=20,
                    keepalive_expiry=POOL_KEEPALIVE_EXPIRY_SECONDS,
                ),
            )
            self._ownsHttp = True
        else:
            self._http = http_client
            self._ownsHttp = False

    def baseUrl(self) -> str:
        """The cluster API base URL requests go to."""
        return self._baseUrl

    # ----------------------------------------------------------- jobs

    async def async_submitJob(
        self,
        *,
        owner: str,
        serializedDag: bytes | None = None,
        jobArtifact: JobArtifactRef | None = None,
        capabilityToken: str,
        appId: str,
        operatorInitArgsOverrides: Mapping[str, Mapping[str, str]] | None = None,
        startupPolicy: Mapping[str, Any] | None = None,
        startJob: bool = False,
        enableDebug: bool = False,
        debugHoldSeconds: int | None = None,
        startTimeoutSeconds: float = _START_JOB_READY_TIMEOUT_SECONDS,
    ) -> JobInfo:
        """Submit a job, and start it when ``startJob``. Returns the job as listed.

        The cluster submits the job; it becomes startable (``CREATED``) once
        the cluster has created its resources. Without ``startJob`` the job is
        left there, to be started with ``async_startJobWhenReady``. With it,
        this waits for ``CREATED`` and starts the job, as
        ``async_startJobWhenReady`` does, within ``startTimeoutSeconds``. An
        identical retry with the same capability token returns the same job.

        Args:
            owner: The submitting principal, as the capability token names it.
            serializedDag: The DAG's serialized bytes (``dag.SerializeToString()``),
                exactly the bytes the capability token was minted for.
            jobArtifact: In place of ``serializedDag``, a job stored in LORe,
                which the cluster fetches itself (submit by reference). The
                capability token is minted over the job's bytes as read from
                LORe, as for ``serializedDag``.
            capabilityToken: The one-use launch capability; sent as the
                ``X-Lumesof-Capability-Token`` header, never ``Authorization``.
            appId: Application ID, required: the job's handle, 1 to 128
                characters from ``A-Za-z0-9._-``, and unique among the
                cluster's active jobs, so parallel copies of one DAG take
                distinct app IDs. The DAG's links, not the app ID, make the job
                synchronous or asynchronous.
            operatorInitArgsOverrides: Operator name to its init-arg values.
            startupPolicy: A ``StartupPolicy`` in its protobuf JSON form, e.g.
                ``{"maxLaunchAttempts": 3}``.
            startJob: Start the job once it is ``CREATED``.
            enableDebug: Start it with debug on: a failed job's resources are
                held for an hour, unless ``debugHoldSeconds`` says otherwise.
            debugHoldSeconds: How long a failed job's resources are held:
                0 until ``async_deleteJob``, N seconds after the job stops.
            startTimeoutSeconds: How long to wait for the job to be startable
                and started.

        Once the submit has answered with a job id the job exists: if the
        read of it that follows fails, or ``capability_token_provider``
        raises for it, the returned ``JobInfo`` is built from
        the submit's (or the start's) answer and the arguments given (its
        timestamps are None) and a warning is logged, rather than an error
        that would say nothing was applied.

        Once the submit has answered, every error from the start step leaves
        the job in place: ``RuntimeError`` and ``TimeoutError`` name its id
        in their message and carry ``jobId`` and ``lastStatus`` attributes;
        a refusal of the start (``ClusterApiError``) is the cluster API's own
        answer, for the job it was sent for. Only the errors raised before the
        submit's answer mean nothing was sent.

        Raises:
            SyncCallOutcomeUnknownError: the exchange broke after the submit
                was sent, or a proxy answered it with a server error: the job
                may have been made. The same submission again, with the same
                capability token, returns the same job.
            ClusterApiError: ``CLUSTER_NOT_REACHABLE`` (status 0): the
                cluster API could not be reached for the submit; nothing was
                sent.
            TimeoutError, RuntimeError: with ``startJob``, as
                ``async_startJobWhenReady`` raises them; the job exists.
            ClusterApiError: the submit was refused, or, with ``startJob``,
                the start was; in the second case the job exists.
            ValueError: a debug option without ``startJob``, or a negative
                ``debugHoldSeconds``; nothing was sent.
            TypeError: both ``serializedDag`` and ``jobArtifact``, or neither,
                or a ``jobArtifact`` that is not a ``JobArtifactRef``; nothing
                was sent.

        A submit by reference whose read-back fails answers with
        ``jobType`` None: the SDK never held the job's bytes, so it cannot
        say from the DAG's links whether the job is synchronous.
        """
        if (serializedDag is None) == (jobArtifact is None):
            raise TypeError("async_submitJob takes exactly one of serializedDag and jobArtifact")
        dagBytes: bytes | None = None
        if jobArtifact is not None:
            if not isinstance(jobArtifact, JobArtifactRef):
                raise TypeError(
                    f"jobArtifact must be a JobArtifactRef, got {type(jobArtifact).__name__}"
                )
        else:
            dagBytes = _requireBytes("serializedDag", serializedDag)
        if not isinstance(capabilityToken, str) or not capabilityToken.strip():
            raise ValueError("capabilityToken must be a non-empty capability token")
        if not isinstance(appId, str):
            raise ValueError("appId is required")
        # Stripped as Flow Server strips it, so " orders" is the job "orders".
        appId = appId.strip()
        if not appId:
            raise ValueError("appId is required")
        debugHold = _requireDebugHold(debugHoldSeconds)
        if not startJob and (enableDebug or debugHold is not None):
            raise ValueError(
                "enableDebug and debugHoldSeconds apply to a start: pass startJob=True, or "
                "give them to async_startJobWhenReady"
            )
        body: dict[str, Any] = {
            "owner": owner,
            "app_id": appId,
            **(
                {"serialized_dag_base64": _base64(dagBytes)}
                if dagBytes is not None
                else {
                    "job_artifact": {
                        "lore_instance": jobArtifact.loreInstance,
                        "job_name": jobArtifact.jobName,
                        "manifest_digest": jobArtifact.manifestDigest,
                    }
                }
            ),
            "operator_init_args_overrides": {
                name: {"values": dict(values)}
                for name, values in (operatorInitArgsOverrides or {}).items()
            },
            "startup_policy": dict(startupPolicy or {}),
        }
        # A submit that broke after it was sent may have made the job: the
        # SDK says so rather than report it as unsent.
        submitted = await self._async_lifecycleRequest(
            "POST",
            "/v1/jobs",
            json=body,
            headers={_CAPABILITY_TOKEN_HEADER: capabilityToken.strip()},
            outcomeUnknownAfterSend=True,
        )
        jobId = submitted["job_id"]
        knownStatus = submitted.get("state", "")
        if startJob:
            # A provider failure while the job is polled and started is
            # polled again, as a failed read is: the job exists.
            started = await self._async_startWhenReady(
                jobId=jobId,
                timeoutSeconds=startTimeoutSeconds,
                enableDebug=enableDebug,
                debugHoldSeconds=debugHold,
                providerFailuresTolerated=True,
            )
            knownStatus = started.status

        def submittedAnswer(exc: BaseException) -> JobInfo:
            # The job exists: a failed read of it must not be reported as a
            # submit that applied nothing.
            _LOGGER.warning(
                f"Submitted job {jobId}, but reading it back failed "
                f"({type(exc).__name__}: {exc}); returning the submit's answer"
            )
            return JobInfo(
                jobId=jobId,
                status=knownStatus,
                owner=owner,
                appId=appId,
                jobType=None if dagBytes is None else _jobTypeFromDag(dagBytes),
                createdAt=None,
                updatedAt=None,
            )

        # The read-back's capability is asked for apart from the read, so
        # that whatever the provider raises -- its own errors, of any type --
        # is told from the read's and answered the same way.
        try:
            readToken = await self._async_providedCapability(JOBS_READ_ACTION)
        except Exception as exc:  # noqa: BLE001 - the caller's provider; the job exists
            return submittedAnswer(exc)
        try:
            return await self._async_findJob(jobId, capabilityToken=readToken)
        except ClusterApiError as exc:
            return submittedAnswer(exc)

    async def async_startJob(
        self,
        *,
        jobId: str,
        enableDebug: bool = False,
        debugHoldSeconds: int | None = None,
    ) -> None:
        """Start a ``CREATED`` job, once (``POST /v1/jobs/{jobId}:start``).

        Args:
            jobId: The job to start.
            enableDebug: Start it with debug on: a failed job's resources are
                held for an hour, unless ``debugHoldSeconds`` says otherwise.
            debugHoldSeconds: How long a failed job's resources are held after
                it stops: 0 until ``async_deleteJob``, N seconds; None for the
                hour ``enableDebug`` asks for, or no hold without it.

        Raises:
            ClusterApiError: ``FAILED_PRECONDITION`` (``not startable``) for a
                job that is not ``CREATED``, among other refusals.
            SyncCallOutcomeUnknownError: the exchange broke after the start
                was sent: the job may have been started.
            ValueError: a negative ``debugHoldSeconds``; nothing was sent.
        """
        await self._async_sendStart(
            jobId,
            enableDebug=enableDebug,
            debugHoldSeconds=_requireDebugHold(debugHoldSeconds),
            budgetSeconds=None,
        )

    async def async_startJobWhenReady(
        self,
        *,
        jobId: str,
        timeoutSeconds: float = _START_JOB_READY_TIMEOUT_SECONDS,
        enableDebug: bool = False,
        debugHoldSeconds: int | None = None,
    ) -> JobStatus:
        """Start a job after it reaches ``CREATED``; its status once ``STARTED``.

        Polls the job's status every half second. A ``CREATED`` job is
        started; a ``STARTED`` one is returned. A start that may have been
        applied without an answer (the exchange broke, or the cluster's own
        deadline ran out), or that is refused because the job is not
        startable yet, is read back and polled again within the budget, as
        is a status read or start that could not reach the cluster API. Each
        status read and start carries the time left as its deadline; no start
        is sent with less than 50 ms left.

        Args:
            jobId: The job to start.
            timeoutSeconds: The budget for the job to become ``STARTED``
                (at least one second).
            enableDebug: As ``async_startJob``.
            debugHoldSeconds: As ``async_startJob``.

        Raises:
            RuntimeError: If the job reaches ``FINISHED``, ``FAILED``,
                ``CANCEL_PENDING`` or ``CANCELLED`` before it is started. It
                names the job and carries ``jobId`` and ``lastStatus``.
            TimeoutError: If the job is not started within ``timeoutSeconds``.
                It names the job and the last status read, and carries
                ``jobId`` and ``lastStatus``.
        """
        return await self._async_startWhenReady(
            jobId=jobId,
            timeoutSeconds=timeoutSeconds,
            enableDebug=enableDebug,
            debugHoldSeconds=debugHoldSeconds,
            providerFailuresTolerated=False,
        )

    async def _async_startWhenReady(
        self,
        *,
        jobId: str,
        timeoutSeconds: float,
        enableDebug: bool,
        debugHoldSeconds: int | None,
        providerFailuresTolerated: bool,
    ) -> JobStatus:
        """`async_startJobWhenReady`; with `providerFailuresTolerated` (a job
        `async_submitJob` made), an exception from the capability token
        provider is polled again within the budget, as a failed read is, and
        the budget running out is `TimeoutError` naming the job."""
        debugHold = _requireDebugHold(debugHoldSeconds)
        deadline = time.monotonic() + max(timeoutSeconds, 1.0)
        lastStatus = "UNKNOWN"

        def timedOut() -> _JobStartTimeoutError:
            return _JobStartTimeoutError(
                f"Timed out waiting for job {jobId} to reach CREATED (last_status={lastStatus})",
                jobId=jobId,
                lastStatus=lastStatus,
            )

        async def async_capability(action: str) -> Any:
            # Asked for apart from the request it is for, so that a provider
            # failure is told from the request's own.
            if not providerFailuresTolerated:
                return _FROM_PROVIDER
            return await self._async_providedCapability(action)

        while True:
            try:
                readToken = await async_capability(JOBS_READ_ACTION)
            except Exception as exc:  # noqa: BLE001 - the caller's provider; the job exists
                if time.monotonic() >= deadline:
                    raise timedOut() from exc
                _LOGGER.info(
                    f"The capability token provider failed reading job {jobId} "
                    f"({type(exc).__name__}: {exc}); polling again"
                )
                await asyncio.sleep(_STATUS_POLL_INTERVAL_SECONDS)
                continue
            try:
                status = await self._async_getJobStatus(
                    jobId, budgetSeconds=deadline - time.monotonic(), capabilityToken=readToken
                )
            except ClusterApiError as exc:
                if time.monotonic() >= deadline:
                    raise timedOut() from exc
                # An unreachable cluster API sent nothing: poll again, as a
                # retryable failure is.
                if not (exc.retryable or _isNotReachable(exc)):
                    raise
                _LOGGER.info(
                    f"Reading job {jobId}'s status failed ({type(exc).__name__}: {exc}); "
                    f"polling again"
                )
                await asyncio.sleep(_STATUS_POLL_INTERVAL_SECONDS)
                continue
            lastStatus = status.status
            if lastStatus == _STARTED_STATUS:
                return status
            if lastStatus in _NOT_STARTABLE_STATUSES:
                reason = status.message.strip()
                message = f"Job {jobId} reached {lastStatus} before StartJob"
                raise _JobStartRefusedError(
                    f"{message}: {reason}" if reason else message,
                    jobId=jobId,
                    lastStatus=lastStatus,
                )
            if lastStatus == _CREATED_STATUS:
                startToken: Any = None
                try:
                    startToken = await async_capability(JOBS_CANCEL_ACTION)
                except Exception as exc:  # noqa: BLE001 - the caller's provider; the job exists
                    if time.monotonic() >= deadline:
                        raise timedOut() from exc
                    _LOGGER.info(
                        f"The capability token provider failed starting job {jobId} "
                        f"({type(exc).__name__}: {exc}); polling again"
                    )
                    await asyncio.sleep(_STATUS_POLL_INTERVAL_SECONDS)
                    continue
                remaining = deadline - time.monotonic()
                if remaining < _MIN_START_BUDGET_SECONDS:
                    raise timedOut()
                try:
                    await self._async_sendStart(
                        jobId,
                        enableDebug=enableDebug,
                        debugHoldSeconds=debugHold,
                        budgetSeconds=remaining,
                        capabilityToken=startToken,
                    )
                    # Read the status back rather than assume it.
                    continue
                except SyncCallOutcomeUnknownError:
                    # It may have started: the next read says.
                    pass
                except ClusterApiError as exc:
                    if _isNotReachable(exc):
                        # Nothing was sent: poll and start again.
                        _LOGGER.info(f"Starting job {jobId} failed ({exc}); polling again")
                    elif not (exc.retryable or "not startable" in exc.message.lower()):
                        # Retryable is not startable yet, or already started by
                        # a start whose answer was lost: Flow Server says "not
                        # startable" to both. Anything else is the refusal.
                        raise
            if time.monotonic() >= deadline:
                raise timedOut()
            await asyncio.sleep(_STATUS_POLL_INTERVAL_SECONDS)

    async def async_listJobs(self, *, includeTerminal: bool = False) -> list[JobInfo]:
        """The cluster's jobs; finished, failed and cancelled ones only when asked."""
        return await self._async_listJobs(includeTerminal, capabilityToken=_FROM_PROVIDER)

    async def async_getJobInfo(self, *, jobId: str) -> JobInfo:
        """One job as listed, terminal or not.

        Active jobs are listed first; the cluster's terminal jobs, which only
        grow, are listed only when the job is not among them.

        Raises:
            JobResolutionError: If the cluster lists no job with ``jobId``.
        """
        return await self._async_findJob(jobId, capabilityToken=_FROM_PROVIDER)

    async def async_getJob(self, *, jobId: str) -> "Job":
        """A handle for a job by id.

        Raises:
            JobResolutionError: If the cluster lists no job with ``jobId``.
        """
        info = await self.async_getJobInfo(jobId=jobId)
        return Job(rootClient=self, jobId=info.jobId, appId=info.appId, jobType=info.jobType)

    async def async_rehydrateJob(self, *, jobId: str) -> "Job":
        """Rehydrate a ``Job`` from a known job id."""
        return await self.async_getJob(jobId=jobId)

    async def async_getJobStatus(self, *, jobId: str) -> JobStatus:
        """A job's current status."""
        return await self._async_getJobStatus(jobId, budgetSeconds=None)

    async def async_cancelJob(self, *, jobId: str, reason: str = "") -> CancelResult:
        """Request cancellation of a job. The job's record is kept.

        Raises:
            SyncCallOutcomeUnknownError: the exchange broke after the cancel
                was sent, or a proxy answered it with a server error: the
                cancellation may have been recorded.
            ClusterApiError: ``CLUSTER_NOT_REACHABLE`` (status 0): the
                cluster API could not be reached; nothing was sent.
        """
        cancelled = await self._async_lifecycleRequest(
            "POST",
            f"/v1/jobs/{jobId}:cancel",
            json={"reason": reason},
            outcomeUnknownAfterSend=True,
            action=JOBS_CANCEL_ACTION,
        )
        return CancelResult(jobId=cancelled["job_id"])

    async def async_deleteJob(self, *, jobId: str) -> DeleteResult:
        """Delete a terminal job: destroy its resources, debug-held or not, and its record.

        This is also how a debug hold is released before it runs out.

        Raises:
            ClusterApiError: ``FAILED_PRECONDITION`` for a job that is not
                terminal (cancel it first), ``NOT_FOUND`` for an unknown one.
            SyncCallOutcomeUnknownError: the exchange broke after the delete
                was sent, or a proxy answered it with a server error: the job
                may have been deleted.
            ClusterApiError: ``CLUSTER_NOT_REACHABLE`` (status 0): the
                cluster API could not be reached; nothing was sent.
        """
        deleted = await self._async_lifecycleRequest(
            "POST",
            f"/v1/jobs/{jobId}:delete",
            outcomeUnknownAfterSend=True,
            action=JOBS_CANCEL_ACTION,
        )
        return DeleteResult(jobId=deleted["job_id"])

    async def async_getPodHealth(self) -> dict[str, Any]:
        """The cluster's own services and their pods (``GET /v1/podhealth``): the route's JSON body.

        The pods of the cluster's control namespace, grouped by their ``app``
        label, each with its phase, readiness and restart count, as the
        managed cluster API boundary design's §9 gives the body::

            {"cluster_id": "<uuid>",
             "services": [{"app": "<app label, '' for none>",
                           "pods": [{"name": str, "phase": str,
                                     "ready": bool, "restart_count": int}]}]}

        ``services`` sorted by ``app``, each one's ``pods`` by name. On a
        ``lumesof`` cluster it needs a reusable capability with
        ``cluster.read`` from ``capability_token_provider``.

        Raises:
            ClusterApiError: ``UNAUTHENTICATED`` (401) without a capability the
                cluster accepts, ``PERMISSION_DENIED`` (403) for one without
                ``cluster.read``, ``UNAVAILABLE`` (503, retryable) when the
                cluster could not read its pods.
            ClusterApiError: ``CLUSTER_NOT_REACHABLE`` (status 0): the
                cluster API could not be reached; ``DEADLINE_EXCEEDED``
                (status 0, retryable): it did not answer.
        """
        return await self._async_lifecycleRequest(
            "GET", "/v1/podhealth", action=CLUSTER_READ_ACTION
        )

    async def async_injectMessage(
        self,
        *,
        appId: str,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int = int(opnet_types_pb2.OpNetPayloadType.PROTO),
        deadlineTsUnixMs: int = 0,
        timeoutMs: int = _SYNC_CALL_DEFAULT_TIMEOUT_MS,
        readyWaitSeconds: float = 0.0,
        idempotencyKey: str | None = None,
    ) -> InjectResult:
        """Hand one message to the app's running asynchronous job's injector link.

        Takes the same arguments as ``SyncJobClient.async_call``. Acceptance
        means the link took the message, not that operators processed it.

        Args:
            appId: The app whose job receives the message.
            payload: The serialized message.
            payloadTypeUrl: The message's type URL.
            payloadSerializationFormat: An ``OpNetPayloadType.SerializationFormat``
                value: ``PROTO`` (the default), ``JSON`` or ``CUSTOM``.
            deadlineTsUnixMs: An absolute deadline in unix milliseconds; 0 for none.
            timeoutMs: Relative timeout used when no absolute deadline is given.
                With ``idempotencyKey``, the deadline (and replay window) is
                fixed at the first attempt as ready-wait plus timeout: now +
                ``readyWaitSeconds`` + ``timeoutMs``, the deadline every
                attempt sends the time left to (``timeout_ms``), so the call still
                gets at least ``timeoutMs`` once the job has started; without
                one each attempt takes ``timeoutMs`` afresh.
            readyWaitSeconds: How long to keep retrying while the app's job
                is submitted but not started (``JOB_NOT_STARTED``); 0 raises
                that refusal at once. An absolute ``deadlineTsUnixMs`` also
                ends it: the last ``JOB_NOT_STARTED`` is raised rather than
                an attempt sent past that deadline. With ``idempotencyKey``,
                the deadline (and replay window) is fixed at the first
                attempt as ready-wait plus timeout.
            idempotencyKey: 1 to 256 bytes of UTF-8 naming this message, sent
                as ``idempotency_key`` on every attempt with the time left
                to one deadline as ``timeout_ms``; None (the default) sends none, and each
                inject is a new message. With a key, the deadline (and replay
                window) is fixed at the first attempt as ready-wait plus
                timeout, unless ``deadlineTsUnixMs`` gives one. A repeat of the
                key to the same job is stored once and answered
                ``accepted=True`` with the stored message's ``traceId`` (the
                first payload wins), within the substrate's deduplication
                horizon below, so after a ``SyncCallOutcomeUnknownError``
                resend with the same key. The
                key is scoped to the cluster and the job the app resolves to;
                the substrate remembers a count of recent ids, not a time
                (8192 per epoch, two epochs; managed cluster API boundary
                design §12), and a repeat past that is stored again.

        Raises:
            ValueError: ``idempotencyKey`` is not a str of 1 to 256 bytes of
                UTF-8, or without one the ``timeout_ms`` to send is above
                90 000 (the cluster API holds a request at most 90 s); nothing
                was sent.
            SyncCallOutcomeUnknownError: the exchange broke after the request
                was sent, or a proxy answered it with a server error: the
                message may have been delivered; resend with the same
                ``idempotencyKey`` to deliver it at most once within the
                substrate's deduplication horizon.
            ClusterApiError: any other refusal, e.g. ``JOB_NOT_STARTED`` once
                ``readyWaitSeconds`` has run out.
            ClusterApiError: ``CLUSTER_NOT_REACHABLE`` (status 0): the
                cluster API could not be reached; nothing was sent.
        """
        injected = await self._async_callApp(
            appId,
            "inject",
            payload=payload,
            payloadTypeUrl=payloadTypeUrl,
            payloadSerializationFormat=payloadSerializationFormat,
            deadlineTsUnixMs=deadlineTsUnixMs,
            timeoutMs=timeoutMs,
            readyWaitSeconds=readyWaitSeconds,
            idempotencyKey=idempotencyKey,
        )
        return InjectResult(accepted=bool(injected["accepted"]), traceId=injected["trace_id"])

    async def async_close(self) -> None:
        """Close the HTTP client this ``Client`` made; a caller's ``http_client`` stays open."""
        if self._ownsHttp:
            await self._http.aclose()

    # --------------------------------------------------------- internals

    async def _async_providedCapability(self, action: str) -> str | None:
        """The capability token provider's token for `action`; None without a provider."""
        if self._capabilityTokenProvider is None:
            return None
        return await self._capabilityTokenProvider(action)

    async def _async_listJobs(self, includeTerminal: bool, *, capabilityToken: Any) -> list[JobInfo]:
        listed = await self._async_lifecycleRequest(
            "GET",
            "/v1/jobs",
            params={"include_terminal": "true" if includeTerminal else "false"},
            action=JOBS_READ_ACTION,
            capabilityToken=capabilityToken,
        )
        return [_jobInfoFromJson(item) for item in listed["jobs"]]

    async def _async_findJob(self, jobId: str, *, capabilityToken: Any) -> JobInfo:
        for includeTerminal in (False, True):
            for info in await self._async_listJobs(includeTerminal, capabilityToken=capabilityToken):
                if info.jobId == jobId:
                    return info
        raise JobResolutionError(jobId=jobId, reason="job not found in the cluster's jobs")

    async def _async_getJobStatus(
        self,
        jobId: str,
        *,
        budgetSeconds: float | None,
        marginSeconds: float = _HTTP_MARGIN_SECONDS,
        capabilityToken: Any = _FROM_PROVIDER,
    ) -> JobStatus:
        status = await self._async_lifecycleRequest(
            "GET",
            f"/v1/jobs/{jobId}",
            budgetSeconds=budgetSeconds,
            marginSeconds=marginSeconds,
            action=JOBS_READ_ACTION,
            capabilityToken=capabilityToken,
        )
        return JobStatus(
            jobId=status["job_id"],
            status=status["status"],
            message=status.get("message", ""),
            updatedAt=status.get("updated_at"),
        )

    async def _async_sendStart(
        self,
        jobId: str,
        *,
        enableDebug: bool,
        debugHoldSeconds: int | None,
        budgetSeconds: float | None,
        capabilityToken: Any = _FROM_PROVIDER,
    ) -> None:
        body: dict[str, Any] = {"enable_debug": bool(enableDebug)}
        if enableDebug and debugHoldSeconds is None:
            # `enableDebug` is shorthand for a one-hour hold (design §9.2).
            debugHoldSeconds = _DEFAULT_DEBUG_HOLD_SECONDS
        if debugHoldSeconds is not None:
            body["debug_hold_seconds"] = debugHoldSeconds
        await self._async_lifecycleRequest(
            "POST",
            f"/v1/jobs/{jobId}:start",
            json=body,
            budgetSeconds=budgetSeconds,
            outcomeUnknownAfterSend=True,
            action=JOBS_CANCEL_ACTION,
            capabilityToken=capabilityToken,
        )

    async def _async_invoke(
        self,
        *,
        appId: str,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int,
        deadlineTsUnixMs: int,
        timeoutMs: int,
        readyWaitSeconds: float,
        idempotencyKey: str | None = None,
    ) -> bytes:
        answered = await self._async_callApp(
            appId,
            "invoke",
            payload=payload,
            payloadTypeUrl=payloadTypeUrl,
            payloadSerializationFormat=payloadSerializationFormat,
            deadlineTsUnixMs=deadlineTsUnixMs,
            timeoutMs=timeoutMs,
            readyWaitSeconds=readyWaitSeconds,
            idempotencyKey=idempotencyKey,
        )
        try:
            return base64.b64decode(answered["payload_base64"], validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ClusterApiError(
                code="INVALID_RESPONSE",
                message="the cluster API answered an invoke with a payload that is not base64",
                request_id="",
                retryable=False,
                status=200,
            ) from exc

    async def _async_callApp(
        self,
        appId: str,
        verb: Literal["invoke", "inject"],
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int,
        deadlineTsUnixMs: int,
        timeoutMs: int,
        readyWaitSeconds: float,
        idempotencyKey: str | None,
    ) -> Any:
        """One invoke or inject on the app's job, retried while it is not started.

        Without `idempotencyKey`, each attempt takes its deadline afresh from
        the arguments, as the gateway does from the body on arrival. With
        one, every attempt carries the same key and the time left to the same
        absolute deadline -- `deadlineTsUnixMs`, else now plus
        `readyWaitSeconds` plus `timeoutMs`, fixed before the first attempt --
        as its ``timeout_ms``, since a retry
        after ``JOB_NOT_STARTED`` is the same logical call and that deadline
        is also the key's replay window (boundary design §11, §14). The
        ready-wait ends before a deadline fixed that way, so the call still
        gets at least `timeoutMs` once the job has started; an explicit
        `deadlineTsUnixMs` also ends the ready-wait, and no attempt is sent
        once it has passed. Each attempt waits until its deadline plus a
        margin for the answer, and never more than the cluster API's 90 s
        request ceiling plus that margin: the gateway answers every request
        within its ceiling.

        A keyed invoke the cluster API answers 202 ``CALL_IN_PROGRESS`` (still
        running when its request reached the 90 s ceiling) is resent at once
        with the same key and the time left, until a final answer or the
        deadline. The 202 carries an opaque pin of the job the call runs on
        (``job_pin``, 32 lowercase hex characters); every later resend of the
        call carries it as ``expected_job_pin``, so the cluster API answers 504
        ``OUTCOME_UNKNOWN`` (`SyncCallOutcomeUnknownError`, not resent) rather
        than send it to another job of the app, or when the app has no started
        job. A 202 with no valid pin, or another pin than the first 202's, is
        ``INVALID_RESPONSE``. Once a 202 was seen the call was sent and is running: a
        resend that fails retryably -- an answer marked retryable (429, 503
        among them), ``CLUSTER_NOT_REACHABLE``, a connection that broke after
        the resend was sent, or a server error from something in front of the
        gateway (no envelope) -- is resent again after a pause (the answer's
        ``Retry-After``, else 1 s doubling to at most 10 s, never past the
        deadline). A deadline that passes after a 202 -- here, or the
        gateway's ``DEADLINE_EXCEEDED`` on a resend -- is
        `SyncCallOutcomeUnknownError`, naming the last failure. The gateway's
        own ``OUTCOME_UNKNOWN`` (it answers that when the call's outcome can no
        longer be learned: at its deadline, a reclaimed root or a stale key) and
        its other non-retryable answers to a resend are raised as they are.
        """
        if not math.isfinite(readyWaitSeconds):
            raise ValueError(f"readyWaitSeconds must be finite, got {readyWaitSeconds!r}")
        if readyWaitSeconds < 0:
            raise ValueError("readyWaitSeconds must be >= 0")
        if idempotencyKey is not None and deadlineTsUnixMs <= 0:
            deadlineTsUnixMs = (
                int(time.time() * 1000)
                + int(readyWaitSeconds * 1000)
                + max(int(timeoutMs), 1)
            )

        def build() -> tuple[dict[str, Any], int]:
            return _dataPlaneCall(
                payload=payload,
                payloadTypeUrl=payloadTypeUrl,
                payloadSerializationFormat=payloadSerializationFormat,
                deadlineTsUnixMs=deadlineTsUnixMs,
                timeoutMs=timeoutMs,
                idempotencyKey=idempotencyKey,
            )

        # Refused locally, before anything is sent.
        build()
        resendsInProgress = verb == "invoke" and idempotencyKey is not None
        inProgressSeen = False
        # The job pin the first 202 carried: every later resend carries it, on
        # any path that sends again, so a resend is never a new call on another job.
        pinnedJobPin: str | None = None
        # After a 202: the last resend's retryable failure, and the next pause.
        lastResendFailure: ClusterApiError | None = None
        resendBackoffSeconds = _IN_PROGRESS_RESEND_FIRST_BACKOFF_SECONDS

        def stillRunningPastTheDeadline(cause: str) -> SyncCallOutcomeUnknownError:
            return SyncCallOutcomeUnknownError(
                code=_OUTCOME_UNKNOWN,
                message=(
                    f"the call was still running when its deadline passed ({cause}); "
                    "it may have run"
                ),
                request_id="",
                retryable=False,
                status=0,
            )

        async def async_attempt() -> Any:
            nonlocal inProgressSeen, lastResendFailure, resendBackoffSeconds, pinnedJobPin
            while True:
                body, deadlineMs = build()
                if pinnedJobPin is not None:
                    body["expected_job_pin"] = pinnedJobPin
                if deadlineTsUnixMs > 0 and deadlineMs <= int(time.time() * 1000):
                    if lastResendFailure is not None:
                        raise stillRunningPastTheDeadline(
                            f"after the cluster API's 202; the last resend failed: {lastResendFailure}"
                        ) from lastResendFailure
                    if inProgressSeen:
                        raise stillRunningPastTheDeadline("after the cluster API's 202")
                    # The wire carries only the time left (boundary design §9), so
                    # a passed deadline is refused here, nothing sent, as the
                    # gateway refuses one that passes before it sends: not
                    # retryable with a key, whose window has closed.
                    raise ClusterApiError(
                        code="DEADLINE_EXCEEDED",
                        message="the deadline passed before the call was sent",
                        request_id="",
                        retryable=idempotencyKey is None,
                        status=504,
                    )
                remainingSeconds = max(deadlineMs - int(time.time() * 1000), 0) / 1000.0
                # The gateway answers within its request ceiling, so an answer
                # lost on the way is noticed then, not at a far deadline.
                attemptTimeoutSeconds = (
                    min(remainingSeconds, _REQUEST_CEILING_SECONDS) + _HTTP_MARGIN_SECONDS
                )
                if not resendsInProgress:
                    # A call that broke after it was sent may have run: the SDK
                    # says so rather than report it as unsent.
                    return await self._async_request(
                        "POST",
                        f"/v1/apps/{appId}:{verb}",
                        json=body,
                        timeoutSeconds=attemptTimeoutSeconds,
                        outcomeUnknownAfterSend=True,
                    )
                try:
                    status, answered = await self._async_request(
                        "POST",
                        f"/v1/apps/{appId}:{verb}",
                        json=body,
                        timeoutSeconds=attemptTimeoutSeconds,
                        outcomeUnknownAfterSend=True,
                        acceptInProgress=True,
                    )
                except ClusterApiError as exc:
                    if not inProgressSeen:
                        raise
                    if exc.code == _DEADLINE_EXCEEDED:
                        raise stillRunningPastTheDeadline("the cluster API's answer") from exc
                    # The SDK's own unknown outcome -- the connection broke
                    # after the resend was sent, or a proxy answered it with a
                    # server error -- says nothing new about a call the 202
                    # showed running; the gateway's own envelope does.
                    resendBroke = (
                        isinstance(exc, SyncCallOutcomeUnknownError)
                        and not exc._fromGatewayEnvelope
                    )
                    if not resendBroke and (
                        isinstance(exc, SyncCallOutcomeUnknownError)
                        or not (exc.retryable or _isNotReachable(exc))
                    ):
                        raise
                    # The call is running: this resend failed, not the call.
                    lastResendFailure = exc
                    pauseSeconds = (
                        exc._retryAfterSeconds
                        if exc._retryAfterSeconds is not None
                        else resendBackoffSeconds
                    )
                    resendBackoffSeconds = min(
                        resendBackoffSeconds * 2, _IN_PROGRESS_RESEND_MAX_BACKOFF_SECONDS
                    )
                    leftSeconds = max(deadlineMs - int(time.time() * 1000), 0) / 1000.0
                    _LOGGER.info(
                        f"A resend of the keyed call to app {appId} failed ({exc}); resending "
                        f"in {min(pauseSeconds, leftSeconds):.1f}s with {leftSeconds:.1f}s left"
                    )
                    await asyncio.sleep(min(pauseSeconds, leftSeconds))
                    continue
                if status != 202:
                    return answered
                if _envelopeCode(answered) != _CALL_IN_PROGRESS:
                    raise ClusterApiError(
                        code="INVALID_RESPONSE",
                        message=(
                            f"the cluster API answered a keyed {verb} 202 without "
                            f"{_CALL_IN_PROGRESS}"
                        ),
                        request_id="",
                        retryable=False,
                        status=status,
                    )
                namedJobPin = _inProgressJobPin(answered)
                if namedJobPin is None:
                    raise ClusterApiError(
                        code="INVALID_RESPONSE",
                        message=(
                            f"the cluster API answered a keyed {verb} {_CALL_IN_PROGRESS} "
                            "without a valid job_pin of the job it runs on"
                        ),
                        request_id="",
                        retryable=False,
                        status=status,
                    )
                if pinnedJobPin is not None and namedJobPin != pinnedJobPin:
                    raise ClusterApiError(
                        code="INVALID_RESPONSE",
                        message=(
                            f"the cluster API answered a resent keyed {verb} "
                            f"{_CALL_IN_PROGRESS} with another job_pin than its first"
                        ),
                        request_id="",
                        retryable=False,
                        status=status,
                    )
                pinnedJobPin = namedJobPin
                inProgressSeen = True
                lastResendFailure = None
                resendBackoffSeconds = _IN_PROGRESS_RESEND_FIRST_BACKOFF_SECONDS
                _LOGGER.info(
                    f"The keyed call to app {appId} is still running; resending its "
                    f"idempotency key with {remainingSeconds:.1f}s left"
                )

        return await _async_retryWhileNotStarted(
            async_attempt,
            readyWaitSeconds=readyWaitSeconds,
            callDeadlineUnixMs=max(int(deadlineTsUnixMs), 0),
        )

    async def _async_lifecycleRequest(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        budgetSeconds: float | None = None,
        marginSeconds: float = _HTTP_MARGIN_SECONDS,
        outcomeUnknownAfterSend: bool = False,
        action: str | None = None,
        capabilityToken: Any = _FROM_PROVIDER,
    ) -> Any:
        """A lifecycle request, under the earliest of the client's deadline, `budgetSeconds`
        and the cluster API's 90 s request ceiling.

        That deadline is sent as `X-Lumesof-Timeout-Ms`, and the SDK waits that
        long plus `marginSeconds`. With `action`, the route's
        reusable capability action, `capabilityToken` is sent as
        `X-Lumesof-Capability-Token`: by default the capability token
        provider's token for `action`, asked for here; a caller that asked
        for it itself (`async_submitJob`'s read-back) passes what it got.
        """
        requestHeaders = dict(headers or {})
        if action is not None:
            token = (
                await self._async_providedCapability(action)
                if capabilityToken is _FROM_PROVIDER
                else capabilityToken
            )
            if token:
                requestHeaders[_CAPABILITY_TOKEN_HEADER] = token
        bounds = [
            b for b in (self._timeoutSeconds, budgetSeconds, _REQUEST_CEILING_SECONDS) if b is not None
        ]
        deadlineSeconds = max(min(bounds), 0.001)
        requestHeaders[_TIMEOUT_HEADER] = str(
            min(max(int(deadlineSeconds * 1000), 1), _MAX_UNKEYED_TIMEOUT_MS)
        )
        timeoutSeconds = deadlineSeconds + marginSeconds
        return await self._async_request(
            method,
            path,
            json=json,
            params=params,
            headers=requestHeaders,
            timeoutSeconds=timeoutSeconds,
            outcomeUnknownAfterSend=outcomeUnknownAfterSend,
        )

    async def _async_request(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeoutSeconds: float | None,
        outcomeUnknownAfterSend: bool = False,
        acceptInProgress: bool = False,
    ) -> Any:
        """The answer's JSON body, or the refusal as a `ClusterApiError`.

        With `acceptInProgress` (only a keyed invoke) the answer is
        ``(status, body)`` instead, so the caller sees a 202
        ``CALL_IN_PROGRESS`` and resends; every other caller reads a 2xx as
        the reply.

        `timeoutSeconds` bounds the HTTP exchange; None leaves the HTTP
        client's own timeout in force (never none at all).
        Transport failures map to boundary design §14's codes, as
        `ClusterApiError`s with status 0: a failure to connect (DNS, refused,
        TLS, connect or pool timeout, proxy refusal) is `CLUSTER_NOT_REACHABLE`,
        not retryable -- nothing was sent; a failure once the request may have
        been sent is, with `outcomeUnknownAfterSend`,
        `SyncCallOutcomeUnknownError` (the call may have run), and otherwise --
        a read -- `DEADLINE_EXCEEDED`, retryable.
        """
        httpx = _importHttpx()
        requestHeaders = {SDK_VERSION_HEADER: SDK_VERSION, **(headers or {})}
        url = f"{self._baseUrl}{path}"
        try:
            response = await self._http.request(
                method,
                url,
                json=json,
                params=params,
                headers=requestHeaders,
                timeout=httpx.USE_CLIENT_DEFAULT if timeoutSeconds is None else timeoutSeconds,
            )
        except (
            httpx.ConnectError,
            httpx.ConnectTimeout,
            httpx.PoolTimeout,
            httpx.ProxyError,
        ) as exc:
            # Nothing was sent: no connection, no pooled connection free in
            # time, or the proxy refused the tunnel.
            raise ClusterApiError(
                code=_CLUSTER_NOT_REACHABLE,
                message=f"cannot reach the cluster API at {self._baseUrl}: {type(exc).__name__}",
                request_id="",
                retryable=False,
                status=0,
            ) from exc
        except httpx.TransportError as exc:
            if outcomeUnknownAfterSend:
                raise SyncCallOutcomeUnknownError(
                    code=_OUTCOME_UNKNOWN,
                    message=(
                        f"the connection to the cluster API failed after the call was sent "
                        f"({type(exc).__name__}); it may have run"
                    ),
                    request_id="",
                    retryable=False,
                    status=0,
                ) from exc
            # A read: sent, and not answered. Sending it again is safe.
            raise ClusterApiError(
                code=_DEADLINE_EXCEEDED,
                message=(
                    f"the cluster API at {self._baseUrl} did not answer {method} {path}: "
                    f"{type(exc).__name__}"
                ),
                request_id="",
                retryable=True,
                status=0,
            ) from exc
        if response.status_code >= 400:
            raise _errorFromResponse(response, outcomeUnknownAfterSend=outcomeUnknownAfterSend)
        try:
            answered = response.json()
        except ValueError as exc:
            raise ClusterApiError(
                code="INVALID_RESPONSE",
                message=f"the cluster API answered {method} {path} with a body that is not JSON",
                request_id=response.headers.get(_REQUEST_ID_HEADER, ""),
                retryable=False,
                status=response.status_code,
            ) from exc
        return (response.status_code, answered) if acceptInProgress else answered


def _envelopeCode(answered: Any) -> str:
    """The error envelope's `code` in `answered`, or empty when it has none."""
    try:
        return str(answered["error"]["code"])
    except (KeyError, TypeError):
        return ""


def _inProgressJobPin(answered: Any) -> str | None:
    """The ``job_pin`` a ``CALL_IN_PROGRESS`` envelope carries, or None unless 32 lowercase hex."""
    try:
        value = answered["error"]["job_pin"]
    except (KeyError, TypeError):
        return None
    if not isinstance(value, str) or not _JOB_PIN_PATTERN.fullmatch(value):
        return None
    return value


# -------------------------------------------------------------------- job


class Job:
    """Handle object representing one submitted job.

    ``Job`` provides typed client selection for sync/async jobs and
    convenience wrappers for status, start, cancel and delete operations.
    """

    def __init__(
        self,
        *,
        rootClient: Client,
        jobId: str,
        appId: str,
        jobType: str,
    ) -> None:
        self._rootClient = rootClient
        self._jobId = jobId
        self._appId = (appId or "").strip()
        self._jobType = _normalizeJobType(jobType)

    def id(self) -> str:
        """Return the job id."""
        return self._jobId

    def appId(self) -> str:
        """Return the job's application id."""
        return self._appId

    def type(self) -> JobType:
        """Return normalized job type: ``\"sync\"`` or ``\"async\"``."""
        return self._jobType

    def client(self, *, type: ClientType = "auto"):
        """Return a client suitable for this job.

        Args:
            type: ``\"auto\"``, ``\"sync\"``, or ``\"async\"``.

        Returns:
            ``SyncJobClient`` or ``AsyncJobClient``.
        """
        requestedType = (type or "").strip().lower()
        if requestedType not in ("auto", "sync", "async"):
            raise JobClientTypeError(requestedType=requestedType)
        resolvedType = self._jobType if requestedType == "auto" else requestedType
        if resolvedType == "sync":
            self._validateClientType(requestedType="sync")
            return SyncJobClient(rootClient=self._rootClient, appId=self._appId)
        self._validateClientType(requestedType="async")
        return AsyncJobClient(rootClient=self._rootClient, appId=self._appId)

    def syncClient(self):
        """Return a ``SyncJobClient`` for synchronous jobs."""
        return self.client(type="sync")

    def asyncClient(self):
        """Return an ``AsyncJobClient`` for asynchronous jobs."""
        return self.client(type="async")

    async def async_cancel(self, *, reason: str = "") -> CancelResult:
        """Request cancellation of this job."""
        return await self._rootClient.async_cancelJob(jobId=self._jobId, reason=reason)

    async def async_delete(self) -> DeleteResult:
        """Delete this job once it is terminal; see ``Client.async_deleteJob``."""
        return await self._rootClient.async_deleteJob(jobId=self._jobId)

    async def async_startWhenReady(
        self,
        *,
        timeoutSeconds: float = _START_JOB_READY_TIMEOUT_SECONDS,
        enableDebug: bool = False,
        debugHoldSeconds: int | None = None,
    ) -> JobStatus:
        """Start this job after it reaches ``CREATED``; see ``Client.async_startJobWhenReady``."""
        return await self._rootClient.async_startJobWhenReady(
            jobId=self._jobId,
            timeoutSeconds=timeoutSeconds,
            enableDebug=enableDebug,
            debugHoldSeconds=debugHoldSeconds,
        )

    async def async_getStatus(self) -> JobStatus:
        """Fetch current status for this job."""
        return await self._rootClient.async_getJobStatus(jobId=self._jobId)

    async def async_getStatusName(self) -> str:
        """Fetch current status and return its name, e.g. ``STARTED``."""
        return (await self.async_getStatus()).status

    async def async_waitForStatus(
        self,
        *,
        targetStatus: str,
        timeoutSeconds: float = _WAIT_FOR_STATUS_DEFAULT_TIMEOUT_SECONDS,
        pollIntervalSeconds: float = _STATUS_POLL_INTERVAL_SECONDS,
    ) -> JobStatus:
        """Poll until the job reaches ``targetStatus`` (e.g. ``"CANCELLED"``).

        Raises:
            RuntimeError: If the job first reaches a status it cannot leave for
                the target: ``FINISHED``, ``FAILED`` or ``CANCELLED``, or
                ``CANCEL_PENDING`` unless the target is ``CANCELLED``.
            TimeoutError: If timeout elapses before target status is reached.
        """
        targetName = _normalizeStatus(targetStatus)
        deadline = time.monotonic() + max(timeoutSeconds, 1.0)
        interval = max(pollIntervalSeconds, 0.05)
        dead = set(_FINAL_STATUSES)
        if targetName not in _CANCELLING_STATUSES:
            dead.add("CANCEL_PENDING")
        lastStatus = "UNKNOWN"
        while True:
            # Each read is bounded by the time left (at least a second), so
            # one unanswered read cannot outlast the wait.
            try:
                status = await self._rootClient._async_getJobStatus(
                    self._jobId,
                    budgetSeconds=max(deadline - time.monotonic(), _MIN_STATUS_READ_SECONDS),
                    marginSeconds=0.0,
                )
            except ClusterApiError as exc:
                # Any `DEADLINE_EXCEEDED` before the wait's deadline polls
                # again: the SDK's own (status 0), a read sent and unanswered
                # -- timed out, or its connection broke -- is safe to send
                # again; the gateway's held the read to the cluster API's 90 s
                # ceiling, short of the wait. Either way the wait keeps the
                # rest of its budget; at or after its deadline, TimeoutError.
                if exc.code != _DEADLINE_EXCEEDED:
                    raise
                if time.monotonic() < deadline:
                    _LOGGER.info(
                        f"A status read for job {self._jobId} ended unanswered ({exc.message}); "
                        "polling again"
                    )
                    await asyncio.sleep(min(interval, max(deadline - time.monotonic(), 0.0)))
                    continue
                raise TimeoutError(
                    f"Timed out waiting for job {self._jobId} to reach {targetName} "
                    f"(last_status={lastStatus})"
                ) from exc
            lastStatus = status.status
            if status.status == targetName:
                return status
            if status.status in dead:
                reason = status.message.strip()
                message = f"Job {self._jobId} reached {status.status} before {targetName}"
                raise RuntimeError(f"{message}: {reason}" if reason else message)
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out waiting for job {self._jobId} to reach {targetName} "
                    f"(last_status={status.status})"
                )
            await asyncio.sleep(interval)

    def _validateClientType(self, *, requestedType: JobType) -> None:
        if requestedType == self._jobType:
            return
        raise JobTypeMismatchError(
            jobId=self._jobId,
            requestedType=requestedType,
            actualType=self._jobType,
        )


class SyncJobClient:
    """Calls a running synchronous job: one HTTP request per call.

    The cluster API owns the substrate session behind the call; this client
    holds nothing to close. Get one from ``Job.syncClient()``.
    """

    def __init__(self, *, rootClient: Client | None = None, appId: str = "", **legacy: object) -> None:
        _refuseDirectTargets(
            "SyncJobClient",
            "get one from Job.syncClient() on a Client(base_url=...)",
            legacy,
        )
        if rootClient is None or not appId:
            raise TypeError("SyncJobClient requires rootClient and appId; use Job.syncClient()")
        self._rootClient = rootClient
        self._appId = appId

    async def async_call(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int = int(opnet_types_pb2.OpNetPayloadType.PROTO),
        deadlineTsUnixMs: int = 0,
        timeoutMs: int = _SYNC_CALL_DEFAULT_TIMEOUT_MS,
        readyWaitSeconds: float = 0.0,
        idempotencyKey: str | None = None,
    ) -> bytes:
        """Call the job once (``POST /v1/apps/{appId}:invoke``); its reply payload bytes.

        The caller encodes the request and decodes the reply with its own
        protobuf classes.

        Args:
            payload: The serialized request.
            payloadTypeUrl: The request's type URL, e.g.
                ``type.googleapis.com/example.Request``.
            payloadSerializationFormat: An ``OpNetPayloadType.SerializationFormat``
                value: ``PROTO`` (the default), ``JSON`` or ``CUSTOM``.
            deadlineTsUnixMs: An absolute deadline in unix milliseconds; 0 for none.
            timeoutMs: Relative timeout used when no absolute deadline is given.
                With ``idempotencyKey``, the deadline (and replay window) is
                fixed at the first attempt as ready-wait plus timeout: now +
                ``readyWaitSeconds`` + ``timeoutMs``, the deadline every
                attempt sends the time left to (``timeout_ms``), so the call still
                gets at least ``timeoutMs`` once the job has started; without
                one each attempt takes ``timeoutMs`` afresh, at most 90 000
                (the cluster API holds a request at most 90 s).
            readyWaitSeconds: How long to keep retrying while the app's job
                is submitted but not started (``JOB_NOT_STARTED``); 0 raises
                that refusal at once. An absolute ``deadlineTsUnixMs`` also
                ends it: the last ``JOB_NOT_STARTED`` is raised rather than
                an attempt sent past that deadline. With ``idempotencyKey``,
                the deadline (and replay window) is fixed at the first
                attempt as ready-wait plus timeout.
            idempotencyKey: 1 to 256 bytes of UTF-8 naming this call, sent as
                ``idempotency_key`` on every attempt with the time left
                to one deadline as ``timeout_ms``; None (the default) sends none, and each
                call runs. With a key, the deadline (and replay window) is
                fixed at the first attempt as ready-wait plus timeout, unless
                ``deadlineTsUnixMs`` gives one; that deadline is also the
                key's replay window. Every call with the key until then, the
                first still running or finished, returns the first call's
                reply, and the job runs it at most once within the
                substrate's deduplication horizon (managed cluster API
                boundary design §11, "Horizons"); a repeat while it runs waits
                for it. After a ``SyncCallOutcomeUnknownError`` or a retryable
                ``UNAVAILABLE``, resend with the same key and the same
                ``deadlineTsUnixMs``. The default deadline is fixed
                internally and not returned, so a caller who will resend by
                hand passes ``deadlineTsUnixMs`` itself; a resend with a later
                deadline is still answered, clamped to the first request's.
                The key is scoped to the cluster and the
                job the app resolves to (managed cluster API boundary design
                §11); see the API reference's "Idempotency keys" for every
                answer. A keyed call may run past the cluster API's 90 s
                request ceiling: when the cluster API answers 202
                ``CALL_IN_PROGRESS``, this resends the key with the time left
                until the reply or the deadline, only to the job the 202
                pinned (a job replaced or gone raises `SyncCallOutcomeUnknownError`).

        Raises:
            ValueError: ``idempotencyKey`` is not a str of 1 to 256 bytes of
                UTF-8, or without one the ``timeout_ms`` to send is above
                90 000; nothing was sent.
            SyncCallOutcomeUnknownError: The call may or may not have run;
                resend with the same ``idempotencyKey`` (and, with one, the
                same ``deadlineTsUnixMs``) to run it at most once.
            ClusterApiError: Any other refusal, e.g. ``FAILED_PRECONDITION``
                when the job is not running. With ``idempotencyKey``:
                ``FAILED_PRECONDITION`` (400, not retryable) with ``reason``
                ``IDEMPOTENT_REPLY_TOO_LARGE`` when the call ran but its reply
                is too large to retain, to every call with the key;
                ``ALREADY_EXISTS`` (409, not retryable) when the key was
                already used and its window has closed; ``RESOURCE_EXHAUSTED``
                (429, retryable) when the job retains too many keyed calls;
                ``UNAVAILABLE`` (503, retryable) when the cluster's substrate
                did not answer -- resend with the same key and deadline;
                ``DEADLINE_EXCEEDED`` (504, not retryable) when the deadline
                had passed before the call was sent.
        """
        return await self._rootClient._async_invoke(
            appId=self._appId,
            payload=payload,
            payloadTypeUrl=payloadTypeUrl,
            payloadSerializationFormat=payloadSerializationFormat,
            deadlineTsUnixMs=deadlineTsUnixMs,
            timeoutMs=timeoutMs,
            readyWaitSeconds=readyWaitSeconds,
            idempotencyKey=idempotencyKey,
        )


class AsyncJobClient:
    """Asynchronous-job client for direct message injection."""

    def __init__(self, *, rootClient: Client, appId: str) -> None:
        self._rootClient = rootClient
        self._appId = appId

    async def async_injectMessage(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int = int(opnet_types_pb2.OpNetPayloadType.PROTO),
        deadlineTsUnixMs: int = 0,
        timeoutMs: int = _SYNC_CALL_DEFAULT_TIMEOUT_MS,
        readyWaitSeconds: float = 0.0,
        idempotencyKey: str | None = None,
    ) -> InjectResult:
        """Inject one message into this app's job; the arguments are ``SyncJobClient.async_call``'s.

        See ``Client.async_injectMessage``.
        """
        return await self._rootClient.async_injectMessage(
            appId=self._appId,
            payload=payload,
            payloadTypeUrl=payloadTypeUrl,
            payloadSerializationFormat=payloadSerializationFormat,
            deadlineTsUnixMs=deadlineTsUnixMs,
            timeoutMs=timeoutMs,
            readyWaitSeconds=readyWaitSeconds,
            idempotencyKey=idempotencyKey,
        )


class _TestNamespace:
    # `standalone_operator_sidecar` was exported here and is not any more. It
    # named the packaged sidecar *binary's* entry point -- a module whose only
    # purpose was to be `__main__` inside an app image, and which is now
    # deleted along with the image. It never had a caller outside this repo's
    # own tests, and there is no replacement to point at: the sidecar the
    # driver runs is hosted in the caller's own process by
    # `StandaloneOperatorTestDriver`, which is exported here and needs no
    # module handed to it.
    #
    # This is an intentional break in `lumesof.actgraph.test`: the name only
    # described deleted standalone packaging and has no live replacement.
    # `actgraph_sdk_test.test_standaloneOperatorSidecarIsNoLongerExported` is
    # what keeps it removed.
    def __getattr__(self, name: str):
        if name == "FileBackedOpNetProxy":
            from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
                FileBackedOpNetProxy,
            )

            return FileBackedOpNetProxy
        if name == "encodeDelimitedMessage":
            from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
                _encodeDelimitedMessage,
            )

            return _encodeDelimitedMessage
        if name == "decodeDelimitedDeliverRequests":
            from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
                _decodeDelimitedDeliverRequests,
            )

            return _decodeDelimitedDeliverRequests
        if name in ("IngressGenerator", "EgressVerifier", "StandaloneOperatorTestDriver"):
            from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_test_driver import (
                EgressVerifier,
                IngressGenerator,
                StandaloneOperatorTestDriver,
            )

            lookup = {
                "IngressGenerator": IngressGenerator,
                "EgressVerifier": EgressVerifier,
                "StandaloneOperatorTestDriver": StandaloneOperatorTestDriver,
            }
            return lookup[name]
        if name in (
            "AsyncGeneratorAndVerifier",
            "BasePublisher",
            "FlowServerFactoryContext",
            "StandaloneGraphRunContext",
            "StandaloneGraphTestDriver",
            "SyncGeneratorAndVerifier",
        ):
            # The graph driver loads `python.runfiles` and finds
            # `braft_substrate_main` in runfiles, so it only works under Bazel.
            # The wheel ships neither. A partial install can miss either
            # `python` or `python.runfiles`, so both names are accepted.
            try:
                from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import (
                    AsyncGeneratorAndVerifier,
                    BasePublisher,
                    FlowServerFactoryContext,
                    StandaloneGraphRunContext,
                    StandaloneGraphTestDriver,
                    SyncGeneratorAndVerifier,
                )
            except ModuleNotFoundError as exc:
                if exc.name not in ("python", "python.runfiles"):
                    raise
                raise ImportError(
                    f"lumesof.actgraph.Test.{name} runs only under Bazel: it needs the runfiles library "
                    f"and the braft_substrate_main binary from runfiles, which the pip wheel does not ship"
                ) from exc

            lookup = {
                "AsyncGeneratorAndVerifier": AsyncGeneratorAndVerifier,
                "BasePublisher": BasePublisher,
                "FlowServerFactoryContext": FlowServerFactoryContext,
                "StandaloneGraphRunContext": StandaloneGraphRunContext,
                "StandaloneGraphTestDriver": StandaloneGraphTestDriver,
                "SyncGeneratorAndVerifier": SyncGeneratorAndVerifier,
            }
            return lookup[name]
        raise AttributeError(name)


Test = _TestNamespace()
# Backward-compatible alias; prefer `Test`.
test = Test
