from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
import errno
import hashlib
import logging
import time
import uuid

from google.protobuf import any_pb2
from google.protobuf.message import DecodeError
from grpclib import GRPCError
from grpclib.const import Status
from grpclib.exceptions import ProtocolError

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client import (
    ConfigKeyNotFoundError,
    async_getRequiredStringListConfigValue,
    async_getRequiredStringConfigValue,
)
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import FlowServerClient
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
    queue_common_pb2,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.ingress_promise_namespace import ingressPromiseNamespaceId
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import _channelFromTarget

logger = logging.getLogger(__name__)


def secretFingerprint(secret: str) -> str:
    """The log fingerprint of a connection ID or node bind token (substrate design §16).

    The first 8 hex characters of SHA-256 of the UTF-8 bytes, the same value as
    the C++ `braft_opnet/common:secret_fingerprint`. A connection ID or token
    never reaches a log line; this does.
    """
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()[:8]

_DEFAULT_SYNC_CALL_TIMEOUT_MS = 60_000
# The substrate's default redelivery lease; a cluster exports its own as
# `opnet.substrate.delivery_lease_ms`. A held gather delivery is renewed every
# lease/3 until its ack or nack.
_DEFAULT_DELIVERY_LEASE_MS = 10_000
_DELIVERY_LEASE_CONFIG_KEY = "opnet.substrate.delivery_lease_ms"
_DEFAULT_MAX_REDIRECT_HOPS = 16
_DEFAULT_DEQUEUE_POLL_INTERVAL_SECONDS = 0.02
_DEFAULT_RETRY_BACKOFF_BASE_SECONDS = 0.05
_DEFAULT_RETRY_BACKOFF_MAX_SECONDS = 1.0
# How long one data-plane operation attempt waits for its answer on an open
# stream. Not the connect: opening the stream and its hello take
# `reconnectAttemptDeadlineMs`.
_DEFAULT_DATA_PLANE_STREAM_ATTEMPT_TIMEOUT_MS = 5_000
# How long one attempt to open a data-plane stream to a replica may take:
# the connect, the stream start and the hello. The same default as the
# operator sidecar's `--opnet_substrate_stream_reconnect_attempt_deadline_ms`;
# a cluster exports its shape's `spec.opnet.timing.reconnectAttemptDeadline`
# as `opnet.substrate.reconnect_attempt_deadline_ms`.
_DEFAULT_RECONNECT_ATTEMPT_DEADLINE_MS = 1_000
_RECONNECT_ATTEMPT_DEADLINE_CONFIG_KEY = "opnet.substrate.reconnect_attempt_deadline_ms"
# How long a target whose attempt failed is tried after every other target:
# longer than a substrate election (2.3-3.5 s measured on GKE), so the dead
# leader is not dialled first again while the survivors still vote. The same
# default as the stream client's `--opnet_substrate_stream_failed_target_cooldown_ms`,
# and the same for every cluster shape.
_DEFAULT_FAILED_TARGET_COOLDOWN_MS = 5_000
# The least reconnect attempt deadline the sync client takes from a cluster.
# A shape's deadline was measured on the C++ sidecars' opens; this client's
# open (grpclib connect, TLS, stream start, hello) runs on the gateway's event
# loop, whose lag counts against it, and was not measured. The client logs an
# open latency summary (`_StreamOpenLatencyRecorder`) so a run measures it.
_MIN_SYNC_RECONNECT_ATTEMPT_DEADLINE_MS = 1_000
# How often the stream open latency summary is logged, at most.
_STREAM_OPEN_LATENCY_WINDOW_SECONDS = 60.0
# Which deadline an attempt's timeout ran out on (`_tagTimeoutPhase`): the
# stream open's, the send's, or the wait for the answer.
_TIMEOUT_PHASE_OPEN = "open"
_TIMEOUT_PHASE_SEND = "send"
_TIMEOUT_PHASE_ANSWER = "answer"
_DEFAULT_LONG_POLL_ATTEMPT_TIMEOUT_MS = 35_000
_DEFAULT_IN_FLIGHT_STALL_RECYCLE_SECONDS = 10.0
_DEFAULT_IDLE_RECYCLE_SECONDS = 0.0
_DEFAULT_STREAM_CLOSE_TIMEOUT_SECONDS = 1.0
_DEFAULT_STREAM_WATCHDOG_POLL_SECONDS = 0.25
# One `AwaitFuture` long poll of a keyed call. The server answers at the
# slice's end at the latest, so each attempt's transport timeout is the slice
# plus the ordinary per-attempt timeout.
_KEYED_AWAIT_SLICE_MS = 1_000
_AWAIT_FUTURE_OPERATION = "await_future"

#: The error a keyed call's Promise root holds when its reply was over the
#: substrate's inline outcome limit (boundary design section 11).
KEYED_REPLY_TOO_LARGE_MARKER = b"lumesof.sync.reply_too_large"

# The substrate's root id derivation (`deriveDeterministicCapabilityId` in
# `deterministic_capability_id.cc`, `PromiseArena::rootIdFor` in
# `promise_arena.cc`), ported so the gather worker can name a keyed call's root
# from the substrate job id (the job's OpNet controller id) and the reply's master message id alone.
_PROMISE_ROOT_CAPABILITY_NAMESPACE = "promise_root_capability_v1"
# Promise state design §6, call queues: the capability namespace of a SERVICE
# port's call queue id.
_PROMISE_CALL_QUEUE_CAPABILITY_NAMESPACE = "promise_call_queue_v1"
_FNV_OFFSET_BASIS = 14695981039346656037
_FNV_PRIME = 1099511628211
_FNV_SECOND_SEED_XOR = 0x9E3779B97F4A7C15
_UINT64_MASK = (1 << 64) - 1


@dataclass(frozen=True)
class SubstrateSyncClientConfig:
    nodeTarget: str
    producerHandle: str
    returnConsumerHandle: str
    returnQueueLinkRef: str
    nodeTargets: tuple[str, ...] = ()
    caCertPath: str = ""
    callTimeoutMs: int = _DEFAULT_SYNC_CALL_TIMEOUT_MS
    deliveryLeaseMs: int = _DEFAULT_DELIVERY_LEASE_MS
    maxRedirectHops: int = _DEFAULT_MAX_REDIRECT_HOPS
    dequeuePollIntervalSeconds: float = _DEFAULT_DEQUEUE_POLL_INTERVAL_SECONDS
    retryBackoffBaseSeconds: float = _DEFAULT_RETRY_BACKOFF_BASE_SECONDS
    retryBackoffMaxSeconds: float = _DEFAULT_RETRY_BACKOFF_MAX_SECONDS
    inFlightStallRecycleSeconds: float = _DEFAULT_IN_FLIGHT_STALL_RECYCLE_SECONDS
    idleRecycleSeconds: float = _DEFAULT_IDLE_RECYCLE_SECONDS
    streamCloseTimeoutSeconds: float = _DEFAULT_STREAM_CLOSE_TIMEOUT_SECONDS
    #: How long one attempt to open a data-plane stream to a replica may take
    #: (connect, stream start, hello). A dead replica's address that drops
    #: packets costs one of these, not an operation timeout.
    reconnectAttemptDeadlineMs: int = _DEFAULT_RECONNECT_ATTEMPT_DEADLINE_MS
    #: How long a replica whose attempt failed is tried after every other
    #: replica, by every call of this client.
    failedTargetCooldownMs: int = _DEFAULT_FAILED_TARGET_COOLDOWN_MS
    #: The job's OpNet controller id -- the substrate's job id; NOT Flow
    #: Server's job id. Keyed calls (`async_callKeyed`) and the gather worker's
    #: storing of their replies need it: it names the job's ingress Promise
    #: namespace and keys its roots. Empty for a client that makes no keyed calls.
    substrateJobId: str = ""

    def __post_init__(self) -> None:
        if self.callTimeoutMs <= 0:
            raise ValueError(f"callTimeoutMs must be > 0, got {self.callTimeoutMs}")
        if self.deliveryLeaseMs <= 0:
            raise ValueError(f"deliveryLeaseMs must be > 0, got {self.deliveryLeaseMs}")
        if len(self.nodeTargets) > 0 and any(not str(target).strip() for target in self.nodeTargets):
            raise ValueError("nodeTargets entries must be non-empty")
        if self.maxRedirectHops <= 0:
            raise ValueError(f"maxRedirectHops must be > 0, got {self.maxRedirectHops}")
        if self.dequeuePollIntervalSeconds <= 0:
            raise ValueError(
                "dequeuePollIntervalSeconds must be > 0, "
                f"got {self.dequeuePollIntervalSeconds}"
            )
        if self.retryBackoffBaseSeconds <= 0:
            raise ValueError(
                "retryBackoffBaseSeconds must be > 0, "
                f"got {self.retryBackoffBaseSeconds}"
            )
        if self.retryBackoffMaxSeconds <= 0:
            raise ValueError(
                "retryBackoffMaxSeconds must be > 0, "
                f"got {self.retryBackoffMaxSeconds}"
            )
        if self.retryBackoffMaxSeconds < self.retryBackoffBaseSeconds:
            raise ValueError(
                "retryBackoffMaxSeconds must be >= retryBackoffBaseSeconds, "
                f"got max={self.retryBackoffMaxSeconds} base={self.retryBackoffBaseSeconds}"
            )
        if self.inFlightStallRecycleSeconds <= 0:
            raise ValueError(
                "inFlightStallRecycleSeconds must be > 0, "
                f"got {self.inFlightStallRecycleSeconds}"
            )
        if self.idleRecycleSeconds < 0:
            raise ValueError(
                "idleRecycleSeconds must be >= 0, "
                f"got {self.idleRecycleSeconds}"
            )
        if self.streamCloseTimeoutSeconds <= 0:
            raise ValueError(
                "streamCloseTimeoutSeconds must be > 0, "
                f"got {self.streamCloseTimeoutSeconds}"
            )
        if self.reconnectAttemptDeadlineMs <= 0:
            raise ValueError(
                "reconnectAttemptDeadlineMs must be > 0, "
                f"got {self.reconnectAttemptDeadlineMs}"
            )
        if self.failedTargetCooldownMs <= 0:
            raise ValueError(
                "failedTargetCooldownMs must be > 0, "
                f"got {self.failedTargetCooldownMs}"
            )
        if self.substrateJobId.strip():
            try:
                uuid.UUID(self.substrateJobId.strip())
            except ValueError as exc:
                raise ValueError(f"substrateJobId must be a UUID, got {self.substrateJobId!r}") from exc


@dataclass(frozen=True)
class SyncReply:
    """A synchronous call's reply: its payload and what the payload is.

    `payloadTypeUrl` and `payloadSerializationFormat` are the reply's own
    `OpNetMessage.payload_type`. A reply delivered as a `google.protobuf.Any`
    carries the `Any`'s type URL and `PROTO`; one delivered as neither carries
    an empty type URL and `SERIALIZATION_FORMAT_UNSPECIFIED`.
    """

    payload: bytes
    payloadTypeUrl: str
    #: An `OpNetPayloadType.SerializationFormat` value.
    payloadSerializationFormat: int


@dataclass
class _PendingCall:
    event: asyncio.Event
    result: SyncReply | None
    error: Exception | None
    deadlineTsUnixMs: int


class _RetryableSessionRecycleError(RuntimeError):
    pass


class RetryableTransportError(RuntimeError):
    """A retryable transport failure that the retry loop did not record as post-send.

    `_AmbiguousTransportError` subclasses it for a failure after the request
    reached the wire; that one never escapes as itself, it ends as
    `OutcomeUnknownError` once the retry budget is spent.
    """


# The private name existing callers and tests import.
_RetryableTransportError = RetryableTransportError


class _AmbiguousTransportError(RetryableTransportError):
    """A transport failure that happened after the request reached the wire.

    The request may or may not have committed on the server, so the outcome of
    that attempt is unknown. A subsequent `ALREADY_EXISTS` for the same request
    is therefore evidence that it did commit, rather than evidence of a caller
    collision.
    """


class OutcomeUnknownError(RuntimeError):
    """The call ended while an attempt's outcome was still unknown.

    Raised only when at least one attempt failed after its request reached the
    wire and no later attempt produced either an OK response or duplicate
    confirmation. That happens in two ways: the retry budget is spent after an
    ambiguous attempt, or a later attempt fails with a non-retryable error
    after an ambiguous attempt. Either way the request may or may not have
    committed.
    """


class KeyedCallWindowClosedError(RuntimeError):
    """A keyed call's key was already used and its window has closed.

    `CreatePromise` answered `obsolete`: the key's Promise root was reclaimed
    at its deadline, so the first call's outcome is no longer retained.
    Nothing was scattered.
    """


class KeyedCallQuotaExceededError(RuntimeError):
    """The job's ingress namespace is at its live-root quota.

    `CreatePromise` answered `RESOURCE_EXHAUSTED`. Nothing was scattered, so the
    call may be retried.
    """


class KeyedCallStillRunningError(RuntimeError):
    """A keyed call's await ended at `awaitUntilMs` with the call still running.

    The call's deadline has not passed and its root is still pending: the call
    goes on, and the key's Promise root keeps its deadline. A resend with the
    same key and deadline awaits it again (boundary design section 11). Neither
    an `OutcomeUnknownError` nor a `RetryableTransportError`.
    """


class KeyedReplyTooLargeError(RuntimeError):
    """A keyed call was performed, but its reply is too large to retain.

    The reply was over the substrate's inline outcome limit, so its Promise
    root holds `KEYED_REPLY_TOO_LARGE_MARKER` instead. Every request with the
    key gets this, the first included.
    """


_RETRYABLE_GRPC_STATUSES = frozenset(
    {
        Status.CANCELLED,
        Status.DEADLINE_EXCEEDED,
        Status.UNAVAILABLE,
        Status.UNKNOWN,
    }
)

_RETRYABLE_OS_ERROR_NUMBERS = frozenset(
    {
        errno.ECONNREFUSED,
        errno.ECONNRESET,
        errno.ECONNABORTED,
        errno.ETIMEDOUT,
        errno.EPIPE,
        errno.EHOSTUNREACH,
        errno.ENETUNREACH,
    }
)


def _iterExceptionChain(error: Exception):
    current: BaseException | None = error
    seenIds: set[int] = set()
    while current is not None and id(current) not in seenIds:
        seenIds.add(id(current))
        yield current
        current = current.__cause__ or current.__context__


def _isRetryableOSError(error: OSError) -> bool:
    if isinstance(
        error,
        (
            ConnectionRefusedError,
            ConnectionResetError,
            BrokenPipeError,
            TimeoutError,
        ),
    ):
        return True
    return getattr(error, "errno", None) in _RETRYABLE_OS_ERROR_NUMBERS


def _messageLooksRetryableTransport(message: str) -> bool:
    upperMessage = message.upper()
    return (
        "UNAVAILABLE" in upperMessage or
        "CANCELLED" in upperMessage or
        "DEADLINE_EXCEEDED" in upperMessage or
        "CLOSED WITHOUT RESPONSE" in upperMessage or
        "CLOSED BEFORE HELLO RESPONSE" in upperMessage or
        "SESSION CLOSED" in upperMessage or
        "SESSION IS CLOSED" in upperMessage or
        "TIMED OUT" in upperMessage or
        "TIMEOUT" in upperMessage or
        "CONNECTION LOST" in upperMessage or
        "CONNECT CALL FAILED" in upperMessage or
        "CONNECTION REFUSED" in upperMessage or
        "CONNECTION RESET" in upperMessage or
        "BROKEN PIPE" in upperMessage
    )


def _tagTimeoutPhase(error: Exception, phase: str) -> Exception:
    """Mark `error` as a timeout of `phase` (open, send or answer).

    The retry loop reads it to tell a timeout that ran its full deadline (the
    target's failure) from one cut short by the caller's remaining deadline.
    """

    error.substrateTimeoutPhase = phase  # type: ignore[attr-defined]
    return error


def _timeoutPhaseOf(error: Exception) -> str:
    for current in _iterExceptionChain(error):
        phase = getattr(current, "substrateTimeoutPhase", "")
        if phase:
            return phase
    return ""


def _percentileMs(sortedSeconds: list[float], fraction: float) -> int:
    index = min(len(sortedSeconds) - 1, max(0, int(round(fraction * len(sortedSeconds))) - 1))
    return int(round(sortedSeconds[index] * 1000))


class _StreamOpenLatencyRecorder:
    """A summary of this client's data-plane stream opens (connect, TLS,
    stream start, hello), logged at INFO once per window.

    The window is flushed by the first open or call after it ends, and by the
    client's close, so a quiet client's last window is not lost. `clock` is
    injectable for tests; it times the window, not the opens.
    """

    def __init__(
        self,
        *,
        deadlineMs: int,
        windowSeconds: float = _STREAM_OPEN_LATENCY_WINDOW_SECONDS,
        clock=time.monotonic,  # type: ignore[no-untyped-def]
    ) -> None:
        self._deadlineMs = deadlineMs
        self._windowSeconds = windowSeconds
        self._clock = clock
        self._windowStart = clock()
        self._succeededSeconds: list[float] = []
        self._failed = 0

    def recordOpen(self, *, elapsedSeconds: float, succeeded: bool) -> None:
        if succeeded:
            self._succeededSeconds.append(max(elapsedSeconds, 0.0))
        else:
            self._failed += 1
        self.maybeFlush()

    def maybeFlush(self) -> None:
        if self._clock() - self._windowStart >= self._windowSeconds:
            self.flush()

    def flush(self) -> None:
        now = self._clock()
        windowSeconds = now - self._windowStart
        self._windowStart = now
        succeeded = sorted(self._succeededSeconds)
        failed = self._failed
        self._succeededSeconds = []
        self._failed = 0
        if not succeeded and failed == 0:
            return
        if succeeded:
            logger.info(
                "substrate sync stream open latency window_s=%.1f opened=%d failed=%d "
                "p50_ms=%d p90_ms=%d p99_ms=%d max_ms=%d deadline_ms=%d",
                windowSeconds,
                len(succeeded),
                failed,
                _percentileMs(succeeded, 0.50),
                _percentileMs(succeeded, 0.90),
                _percentileMs(succeeded, 0.99),
                int(round(succeeded[-1] * 1000)),
                self._deadlineMs,
            )
        else:
            logger.info(
                "substrate sync stream open latency window_s=%.1f opened=0 failed=%d deadline_ms=%d",
                windowSeconds,
                failed,
                self._deadlineMs,
            )


@dataclass
class _ReturnConsumerState:
    #: Gather requests in flight and deliveries received but not yet acked or
    #: nacked, over every client of this process.
    active: int = 0
    #: Set while a release (`nack_all`) is in flight; gathers wait for it.
    releaseDone: asyncio.Event | None = None


class _ReturnConsumerActivity:
    """What every client in this process holds on each return consumer.

    A `nack_all` returns every delivery the substrate holds for the consumer
    to ready, including one a client has received and not yet acked, and one
    whose gather answer is still on its way. So a client releases a consumer
    only while no client here has a gather in flight or a delivery unacked on
    it, and no gather starts while the release is in flight.
    """

    def __init__(self) -> None:
        self._stateByConsumer: dict[str, _ReturnConsumerState] = {}

    async def async_enter(self, consumerHandle: str) -> None:
        while True:
            state = self._stateByConsumer.setdefault(consumerHandle, _ReturnConsumerState())
            if state.releaseDone is None:
                state.active += 1
                return
            await state.releaseDone.wait()

    def exit(self, consumerHandle: str) -> None:
        state = self._stateByConsumer.get(consumerHandle)
        if state is None:
            return
        state.active = max(state.active - 1, 0)
        self._dropIfIdle(consumerHandle, state)

    def activeCount(self, consumerHandle: str) -> int:
        state = self._stateByConsumer.get(consumerHandle)
        return 0 if state is None else state.active

    def tryBeginRelease(self, consumerHandle: str) -> bool:
        """Claim the consumer for a release; False while anything is active or releasing."""

        state = self._stateByConsumer.setdefault(consumerHandle, _ReturnConsumerState())
        if state.active != 0 or state.releaseDone is not None:
            self._dropIfIdle(consumerHandle, state)
            return False
        state.releaseDone = asyncio.Event()
        return True

    def endRelease(self, consumerHandle: str) -> None:
        state = self._stateByConsumer.get(consumerHandle)
        if state is None or state.releaseDone is None:
            return
        state.releaseDone.set()
        state.releaseDone = None
        self._dropIfIdle(consumerHandle, state)

    def _dropIfIdle(self, consumerHandle: str, state: _ReturnConsumerState) -> None:
        if state.active == 0 and state.releaseDone is None:
            self._stateByConsumer.pop(consumerHandle, None)


_RETURN_CONSUMER_ACTIVITY = _ReturnConsumerActivity()


async def _async_readReconnectAttemptDeadlineMs(
    *,
    configServiceTarget: str,
    caCertPath: str,
    readConfigValue=None,  # type: ignore[no-untyped-def]
) -> int:
    """The sync client's stream open deadline from the cluster's config.

    The shape's exported `opnet.substrate.reconnect_attempt_deadline_ms`, or
    the default when the shape sets none, and never below
    `_MIN_SYNC_RECONNECT_ATTEMPT_DEADLINE_MS`: the shape's value was measured
    on the sidecars' C++ opens, not on this client's. `readConfigValue` has
    `async_getRequiredStringConfigValue`'s shape (the default); tests pass
    their own.
    """

    if readConfigValue is None:
        readConfigValue = async_getRequiredStringConfigValue
    try:
        deadlineMs = int(
            await readConfigValue(
                configServiceTarget=configServiceTarget,
                key=_RECONNECT_ATTEMPT_DEADLINE_CONFIG_KEY,
                caCertPath=caCertPath,
            )
        )
    except ConfigKeyNotFoundError:
        # Exported only when the cluster's shape sets
        # `spec.opnet.timing.reconnectAttemptDeadline`; otherwise the
        # default, as the operator sidecar's flag default.
        deadlineMs = _DEFAULT_RECONNECT_ATTEMPT_DEADLINE_MS
    return max(deadlineMs, _MIN_SYNC_RECONNECT_ATTEMPT_DEADLINE_MS)


def _wrapTransportError(*, prefix: str, error: Exception) -> Exception:
    message = f"{prefix}: {error}"
    if OpNetSubstrateSyncClient._isRetryableTransportException(error):
        return _RetryableTransportError(message)
    return RuntimeError(message)


def _fnv1a64(data: bytes, seed: int) -> int:
    value = seed
    for byte in data:
        value ^= byte
        value = (value * _FNV_PRIME) & _UINT64_MASK
    return value


def _deriveDeterministicCapabilityId(capabilityNamespace: str, payload: str) -> str:
    """The substrate's `deriveDeterministicCapabilityId`, byte for byte."""
    tupleBytes = f"namespace={capabilityNamespace}|payload={payload}".encode("utf-8")
    firstHash = _fnv1a64(tupleBytes, _FNV_OFFSET_BASIS)
    secondHash = _fnv1a64(tupleBytes, _FNV_OFFSET_BASIS ^ _FNV_SECOND_SEED_XOR)
    idBytes = bytearray(firstHash.to_bytes(8, "big") + secondHash.to_bytes(8, "big"))
    idBytes[6] = (idBytes[6] & 0x0F) | 0x50
    idBytes[8] = (idBytes[8] & 0x3F) | 0x80
    return str(uuid.UUID(bytes=bytes(idBytes)))


def callQueueId(*, jobId: str, calleeNamespaceId: str, servicePort: str) -> str:
    """The id of the call queue `RegisterCallLink` registers for a SERVICE port.

    Promise state design §6, call queues: `deriveDeterministicCapabilityId(
    "promise_call_queue_v1", "job_id=<j>|namespace_id=<callee n>|service_port=<p>")`.
    `jobId` is the substrate job id (the job's OpNet controller id); both ids are
    canonical lowercase UUID text, as the substrate holds them.
    """
    canonicalJobId = str(uuid.UUID(jobId))
    canonicalNamespaceId = str(uuid.UUID(calleeNamespaceId))
    return _deriveDeterministicCapabilityId(
        _PROMISE_CALL_QUEUE_CAPABILITY_NAMESPACE,
        f"job_id={canonicalJobId}|namespace_id={canonicalNamespaceId}|service_port={servicePort}",
    )


def _keyedRootId(*, jobId: str, masterMessageId: str) -> str:
    """The id of the Promise root a keyed call with this master id creates.

    `PromiseArena::rootIdFor` with the job's ingress namespace, the master
    message id as activation and ordinal 0. Both ids are canonical lowercase
    UUID text, as the namespace key holds them.
    """
    canonicalJobId = str(uuid.UUID(jobId))
    namespaceId = str(ingressPromiseNamespaceId(canonicalJobId))
    return _deriveDeterministicCapabilityId(
        _PROMISE_ROOT_CAPABILITY_NAMESPACE,
        f"job_id={canonicalJobId}|namespace_id={namespaceId}"
        f"|activation_id={masterMessageId}|ordinal=0|kind=create",
    )


def _encodeKeyedReply(reply: SyncReply) -> bytes:
    """The value a keyed call's root stores: the reply as an `OpNetMessage`."""
    return opnet_types_pb2.OpNetMessage(
        payload_type=opnet_types_pb2.OpNetPayloadType(
            serialization_format=reply.payloadSerializationFormat,
            type_url=reply.payloadTypeUrl,
        ),
        payload=reply.payload,
    ).SerializeToString()


def _decodeKeyedReply(value: bytes) -> SyncReply:
    message = opnet_types_pb2.OpNetMessage()
    message.ParseFromString(value)
    return SyncReply(
        payload=message.payload,
        payloadTypeUrl=message.payload_type.type_url,
        payloadSerializationFormat=int(message.payload_type.serialization_format),
    )


@dataclass(frozen=True)
class _KeyedOutcome:
    """A keyed call's root outcome: the stored reply, or the stored error."""

    isError: bool
    data: bytes


class _DataPlaneStreamSession:
    def __init__(
        self,
        *,
        target: str,
        caCertPath: str = "",
        closeTimeoutSeconds: float,
        inFlightStallRecycleSeconds: float,
        idleRecycleSeconds: float,
        connectDeadlineSeconds: float = _DEFAULT_RECONNECT_ATTEMPT_DEADLINE_MS / 1000.0,
        openLatencyRecorder: _StreamOpenLatencyRecorder | None = None,
    ) -> None:
        self._target = target
        self._connectDeadlineSeconds = connectDeadlineSeconds
        self._openLatencyRecorder = openLatencyRecorder
        self._caCertPath = caCertPath.strip()
        self._closeTimeoutSeconds = closeTimeoutSeconds
        self._inFlightStallRecycleSeconds = inFlightStallRecycleSeconds
        self._idleRecycleSeconds = idleRecycleSeconds

        self._channel = None
        self._streamContext = None
        self._stream = None

        self._started = False
        self._closed = False

        self._startLock = asyncio.Lock()
        self._sendLock = asyncio.Lock()
        self._pendingLock = asyncio.Lock()
        self._closeLock = asyncio.Lock()

        self._pendingByRequestId: dict[str, asyncio.Future] = {}
        self._inFlightCount = 0
        self._lastProgressMono = time.monotonic()

        self._readerTask: asyncio.Task[None] | None = None
        self._watchdogTask: asyncio.Task[None] | None = None

    @property
    def target(self) -> str:
        return self._target

    def isClosed(self) -> bool:
        return self._closed

    def _isRetryableCloseReason(self, *, reason: str) -> bool:
        return (
            reason.startswith("target switch to ") or
            reason == "in-flight stall" or
            reason == "idle recycle"
        )

    def _errorForCloseReason(self, *, reason: str) -> Exception:
        if self._isRetryableCloseReason(reason=reason):
            return _RetryableSessionRecycleError(
                f"substrate DataPlaneStream session recycled: {reason}"
            )
        return RuntimeError(f"substrate DataPlaneStream session closed: {reason}")

    async def async_request(
        self,
        *,
        request: opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest,
        rpcTimeoutMs: int,
        canonicalReachableAddress: str,
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse:
        timeoutSeconds = max(int(rpcTimeoutMs), 1) / 1000.0
        # Opening the stream (connect, stream start, hello) has its own
        # deadline, apart from the operation's: a replica that is gone costs
        # one connect deadline, not an operation or long-poll timeout.
        startupTimeoutSeconds = min(timeoutSeconds, self._connectDeadlineSeconds)
        sendTimeoutSeconds = min(
            timeoutSeconds,
            _DEFAULT_DATA_PLANE_STREAM_ATTEMPT_TIMEOUT_MS / 1000.0,
        )
        activeTimeoutMs = int(sendTimeoutSeconds * 1000)
        startupResponse = await self._async_ensureStarted(
            timeoutSeconds=startupTimeoutSeconds,
            canonicalReachableAddress=canonicalReachableAddress,
        )
        if startupResponse is not None:
            return startupResponse

        requestId = request.request_id.strip()
        if not requestId:
            raise RuntimeError("substrate DataPlaneStream request_id must be non-empty")

        loop = asyncio.get_running_loop()
        future: asyncio.Future | None = None
        requestRegistered = False
        # Once the request bytes reach the stream the server may have applied
        # them, so any later failure leaves this attempt's outcome unknown rather
        # than known-failed. The retry loop needs that distinction to decide what
        # a later ALREADY_EXISTS means.
        sendCompleted = False
        # Set just before the send is awaited. A failure while it is set and
        # `sendCompleted` is not came out of the send itself.
        sendStarted = False

        def _transportError(message: str) -> Exception:
            if sendCompleted:
                return _AmbiguousTransportError(message)
            return _RetryableTransportError(message)

        try:
            async with self._sendLock:
                if self._closed:
                    # The session was closed or recycled before this request could be
                    # written, so it provably never reached the server and retrying it on a
                    # fresh session is unambiguously safe. Raise a typed error rather than
                    # relying on message matching to classify it.
                    raise _RetryableSessionRecycleError(
                        "substrate DataPlaneStream session is closed"
                    )
                if self._stream is None:
                    raise RuntimeError("substrate DataPlaneStream not initialized")
                future = loop.create_future()
                async with self._pendingLock:
                    if self._closed:
                        # The session was closed or recycled before this request could be
                        # written, so it provably never reached the server and retrying it on a
                        # fresh session is unambiguously safe. Raise a typed error rather than
                        # relying on message matching to classify it.
                        raise _RetryableSessionRecycleError(
                            "substrate DataPlaneStream session is closed"
                        )
                    if requestId in self._pendingByRequestId:
                        raise RuntimeError(f"duplicate request_id on stream session: {requestId}")
                    self._pendingByRequestId[requestId] = future
                    if self._inFlightCount == 0:
                        # The stall watchdog measures from the last progress. On
                        # an idle session that is the last response, possibly
                        # long ago; restart the clock when work starts so a tick
                        # during this send does not read the idle gap as a stall.
                        self._markProgress()
                    self._inFlightCount += 1
                    requestRegistered = True
                sendStarted = True
                await asyncio.wait_for(
                    self._stream.send_message(request),
                    timeout=sendTimeoutSeconds,
                )
                sendCompleted = True
                activeTimeoutMs = int(rpcTimeoutMs)
            self._markProgress()
            assert future is not None
            return await asyncio.wait_for(future, timeout=timeoutSeconds)
        except TimeoutError as exc:
            if requestRegistered:
                await self._async_removePending(requestId=requestId)
                self._drainCompletedFuture(future)
            await self.async_close(reason=f"request timed out request_id={requestId}")
            raise _tagTimeoutPhase(
                _transportError(f"substrate DataPlaneStream timed out after {activeTimeoutMs}ms"),
                _TIMEOUT_PHASE_ANSWER if sendCompleted else _TIMEOUT_PHASE_SEND,
            ) from exc
        except GRPCError as exc:
            if requestRegistered:
                await self._async_removePending(requestId=requestId)
                self._drainCompletedFuture(future)
            await self.async_close(reason=f"grpc error status={exc.status} request_id={requestId}")
            raise _transportError(
                f"substrate DataPlaneStream GRPCError status={exc.status} message={exc.message}"
            ) from exc
        except OSError as exc:
            if requestRegistered:
                await self._async_removePending(requestId=requestId)
                self._drainCompletedFuture(future)
            await self.async_close(reason=f"transport error request_id={requestId}")
            raise _transportError(
                f"substrate DataPlaneStream transport error: {exc}"
            ) from exc
        except Exception as exc:
            if requestRegistered:
                await self._async_removePending(requestId=requestId)
                self._drainCompletedFuture(future)
            # A session closed while this request awaits its answer (reader
            # failure, watchdog recycle, target switch, explicit close) fails the
            # pending future through `_async_failPending`, which bypasses
            # `_transportError`. Apply the post-send classification here: once the
            # request was on the wire the server may have applied it, so any
            # failure, whatever its class, is an unknown outcome rather than a
            # known one. `_AmbiguousTransportError` is retryable, and a retried
            # scatter is protected by the ALREADY_EXISTS commit check.
            if (
                sendCompleted
                and not OpNetSubstrateSyncClient._isAmbiguousTransportException(exc)
            ):
                raise _AmbiguousTransportError(
                    f"substrate DataPlaneStream closed after send request_id={requestId}: {exc}"
                ) from exc
            # A session closed while this request's send is in progress (watchdog
            # recycle, reader failure, target switch, explicit close) ends the
            # stream under the send, which then fails with whatever the transport
            # raises for an ended stream, for example grpclib's ProtocolError
            # "Stream is ended". The send did not complete, so this is a
            # transport failure of this session, retryable on a fresh one.
            if sendStarted and not sendCompleted and self._closed:
                raise _RetryableTransportError(
                    f"substrate DataPlaneStream closed during send request_id={requestId}: {exc}"
                ) from exc
            raise

    async def _async_ensureStarted(
        self,
        *,
        timeoutSeconds: float,
        canonicalReachableAddress: str,
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse | None:
        if self._closed:
            # The session was closed or recycled before this request could be
            # written, so it provably never reached the server and retrying it on a
            # fresh session is unambiguously safe. Raise a typed error rather than
            # relying on message matching to classify it.
            raise _RetryableSessionRecycleError(
                "substrate DataPlaneStream session is closed"
            )
        if self._started:
            return None

        async with self._startLock:
            if self._closed:
                # The session was closed or recycled before this request could be
                # written, so it provably never reached the server and retrying it on a
                # fresh session is unambiguously safe. Raise a typed error rather than
                # relying on message matching to classify it.
                raise _RetryableSessionRecycleError(
                    "substrate DataPlaneStream session is closed"
                )
            if self._started:
                return None

            channel = _channelFromTarget(self._target, caCertPath=self._caCertPath)
            stub = opnet_substrate_grpc.OpNetSubstrateNodeServiceStub(channel)
            streamContext = stub.DataPlaneStream.open()
            stream = None

            logger.debug(
                "substrate sync stream open begin target=%s timeout_seconds=%.3f",
                self._target,
                timeoutSeconds,
            )

            # One deadline for the whole start: connect, stream start and hello.
            startMono = time.monotonic()
            startDeadlineMono = startMono + timeoutSeconds
            openSucceeded = False

            def _remainingStartSeconds() -> float:
                return max(startDeadlineMono - time.monotonic(), 0.0)

            try:
                stream = await asyncio.wait_for(
                    streamContext.__aenter__(), timeout=_remainingStartSeconds()
                )
                helloRequest = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id=f"sync-hello-{uuid.uuid4()}",
                    hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloRequest(
                        reachable_address=canonicalReachableAddress
                    ),
                )
                logger.debug(
                    "substrate sync stream hello send target=%s request_id=%s reachable_address=%s",
                    self._target,
                    helloRequest.request_id,
                    canonicalReachableAddress,
                )
                await asyncio.wait_for(
                    stream.send_message(helloRequest),
                    timeout=_remainingStartSeconds(),
                )
                self._markProgress()

                helloResponse = await asyncio.wait_for(
                    stream.recv_message(), timeout=_remainingStartSeconds()
                )
                if helloResponse is None:
                    raise RuntimeError("substrate DataPlaneStream closed before hello response")
                self._markProgress()
                helloOutcome = helloResponse.WhichOneof("outcome")
                logger.debug(
                    "substrate sync stream hello response target=%s request_id=%s outcome=%s",
                    self._target,
                    helloRequest.request_id,
                    helloOutcome,
                )

                if helloOutcome == "redirect":
                    await self._async_closeTransport(
                        streamContext=streamContext,
                        channel=channel,
                        reason="hello redirect",
                    )
                    # The replica answered the hello: the open itself worked.
                    openSucceeded = True
                    return helloResponse

                if helloOutcome != "hello":
                    raise RuntimeError(
                        f"substrate DataPlaneStream unexpected hello outcome: {helloOutcome}"
                    )

                self._channel = channel
                self._streamContext = streamContext
                self._stream = stream
                self._started = True

                self._readerTask = asyncio.create_task(self._async_readerLoop())
                self._watchdogTask = asyncio.create_task(self._async_watchdogLoop())
                openSucceeded = True
                return None
            except TimeoutError as exc:
                await self._async_closeTransport(
                    streamContext=streamContext,
                    stream=stream,
                    channel=channel,
                    reason="startup timeout",
                )
                raise _tagTimeoutPhase(
                    RuntimeError(
                        f"substrate DataPlaneStream timed out after {int(timeoutSeconds * 1000)}ms"
                    ),
                    _TIMEOUT_PHASE_OPEN,
                ) from exc
            except GRPCError as exc:
                await self._async_closeTransport(
                    streamContext=streamContext,
                    stream=stream,
                    channel=channel,
                    reason="startup grpc error",
                )
                raise _wrapTransportError(
                    prefix=(
                        "substrate DataPlaneStream GRPCError "
                        f"status={exc.status} message={exc.message}"
                    ),
                    error=exc,
                ) from exc
            except OSError as exc:
                await self._async_closeTransport(
                    streamContext=streamContext,
                    stream=stream,
                    channel=channel,
                    reason="startup transport error",
                )
                raise _wrapTransportError(
                    prefix="substrate DataPlaneStream transport error",
                    error=exc,
                ) from exc
            except Exception:
                await self._async_closeTransport(
                    streamContext=streamContext,
                    stream=stream,
                    channel=channel,
                    reason="startup exception",
                )
                raise
            finally:
                if self._openLatencyRecorder is not None:
                    self._openLatencyRecorder.recordOpen(
                        elapsedSeconds=time.monotonic() - startMono,
                        succeeded=openSucceeded,
                    )

    async def _async_readerLoop(self) -> None:
        assert self._stream is not None
        try:
            while True:
                response = await self._stream.recv_message()
                if response is None:
                    raise RuntimeError("substrate DataPlaneStream closed without response")
                self._markProgress()

                requestId = response.request_id.strip()
                if not requestId:
                    logger.warning(
                        "substrate sync stream response missing request_id target=%s",
                        self._target,
                    )
                    continue

                future = await self._async_removePending(requestId=requestId)
                if future is None:
                    logger.info(
                        "substrate sync stream response unmatched target=%s request_id=%s outcome=%s",
                        self._target,
                        requestId,
                        response.WhichOneof("outcome"),
                    )
                    continue
                if not future.done():
                    future.set_result(response)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self._closed:
                # Close this generation before yielding control. Scheduling the
                # close left a window where new requests could attach after the
                # only reader had already exited and wait out their full timeout.
                await self.async_close(
                    reason=f"reader failure: {exc}",
                    pendingError=_wrapTransportError(
                        prefix="substrate DataPlaneStream reader failure",
                        error=exc,
                    ),
                )

    async def _async_watchdogLoop(self) -> None:
        try:
            while True:
                await asyncio.sleep(_DEFAULT_STREAM_WATCHDOG_POLL_SECONDS)
                if self._closed:
                    return

                async with self._pendingLock:
                    inFlightCount = self._inFlightCount
                    lastProgressMono = self._lastProgressMono

                elapsedSeconds = time.monotonic() - lastProgressMono
                if (
                    inFlightCount > 0
                    and elapsedSeconds >= self._inFlightStallRecycleSeconds
                ):
                    logger.warning(
                        "substrate sync stream recycling after in-flight stall target=%s in_flight=%d elapsed_s=%.3f threshold_s=%.3f",
                        self._target,
                        inFlightCount,
                        elapsedSeconds,
                        self._inFlightStallRecycleSeconds,
                    )
                    await self.async_close(reason="in-flight stall")
                    return
                if (
                    inFlightCount == 0
                    and self._idleRecycleSeconds > 0
                    and elapsedSeconds >= self._idleRecycleSeconds
                ):
                    logger.info(
                        "substrate sync stream recycling due to idle duration target=%s elapsed_s=%.3f threshold_s=%.3f",
                        self._target,
                        elapsedSeconds,
                        self._idleRecycleSeconds,
                    )
                    await self.async_close(reason="idle recycle")
                    return
        except asyncio.CancelledError:
            raise

    async def _async_removePending(self, *, requestId: str) -> asyncio.Future | None:
        async with self._pendingLock:
            future = self._pendingByRequestId.pop(requestId, None)
            if future is not None and self._inFlightCount > 0:
                self._inFlightCount -= 1
            return future

    @staticmethod
    def _drainCompletedFuture(future: asyncio.Future | None) -> None:
        if future is not None and future.done():
            # asyncio.wait_for() cancels the response future when its internal
            # timeout expires. Inspecting that future raises CancelledError,
            # which must not replace the typed transport error being prepared
            # by async_request(). This is deliberately narrow: cancellation of
            # the caller task is still allowed to propagate from async_request.
            with contextlib.suppress(asyncio.CancelledError, Exception):
                future.exception()

    async def _async_failPending(self, error: Exception) -> None:
        async with self._pendingLock:
            futures = list(self._pendingByRequestId.values())
            self._pendingByRequestId.clear()
            self._inFlightCount = 0
        for future in futures:
            if not future.done():
                future.set_exception(error)

    async def async_close(
        self,
        *,
        reason: str,
        pendingError: Exception | None = None,
    ) -> None:
        async with self._closeLock:
            if self._closed:
                return
            self._closed = True

            readerTask = self._readerTask
            watchdogTask = self._watchdogTask
            self._readerTask = None
            self._watchdogTask = None

            streamContext = self._streamContext
            stream = self._stream
            channel = self._channel
            self._streamContext = None
            self._stream = None
            self._channel = None

        await self._async_failPending(
            pendingError or self._errorForCloseReason(reason=reason)
        )

        currentTask = asyncio.current_task()
        if readerTask is not None and readerTask is not currentTask:
            readerTask.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await readerTask
        if watchdogTask is not None and watchdogTask is not currentTask:
            watchdogTask.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await watchdogTask

        await self._async_closeTransport(
            streamContext=streamContext,
            stream=stream,
            channel=channel,
            reason=reason,
        )

    async def _async_closeTransport(self, *, streamContext, stream, channel, reason: str) -> None:
        if streamContext is not None:
            try:
                if stream is not None:
                    with contextlib.suppress(ProtocolError):
                        await stream.end()
                await asyncio.wait_for(
                    streamContext.__aexit__(None, None, None),
                    timeout=self._closeTimeoutSeconds,
                )
            except TimeoutError:
                logger.warning(
                    "substrate sync stream close timed out target=%s timeout_s=%.3f reason=%s",
                    self._target,
                    self._closeTimeoutSeconds,
                    reason,
                )
            except Exception as exc:
                logger.warning(
                    "substrate sync stream close failed target=%s reason=%s error=%s",
                    self._target,
                    reason,
                    exc,
                )
        if channel is not None:
            channel.close()

    def _markProgress(self) -> None:
        self._lastProgressMono = time.monotonic()


class OpNetSubstrateSyncClient:
    def __init__(self, *, config: SubstrateSyncClientConfig, requireHandles: bool = True) -> None:
        if not config.nodeTarget.strip():
            raise ValueError("nodeTarget must be non-empty")
        if requireHandles and not config.producerHandle.strip():
            raise ValueError("producerHandle must be non-empty")
        if requireHandles and not config.returnConsumerHandle.strip():
            raise ValueError("returnConsumerHandle must be non-empty")
        if requireHandles and not config.returnQueueLinkRef.strip():
            raise ValueError("returnQueueLinkRef must be non-empty")
        self._config = config
        self._requireHandles = requireHandles
        self._candidateTargets = self._buildCandidateTargets(
            primaryTarget=config.nodeTarget,
            extraTargets=config.nodeTargets,
        )
        self._leaderHint = self._candidateTargets[0]
        # When each recently failed target's cool-down ends (monotonic
        # seconds), for every call of this client: a target whose attempt
        # failed in transport is tried after every other target until then,
        # or until it answers. Entries are dropped when they expire.
        self._coolDownEndByTarget: dict[str, float] = {}
        self._failedTargetCooldownSeconds = config.failedTargetCooldownMs / 1000.0
        self._openLatencyRecorder = _StreamOpenLatencyRecorder(
            deadlineMs=config.reconnectAttemptDeadlineMs
        )
        # Set when a gather attempt failed after its request reached the wire:
        # the replica may have handed a delivery out whose answer was lost.
        # The gather worker releases the return consumer (`nack_all`) before
        # its next gather, once nothing here holds the consumer.
        self._gatherReleasePending = False
        # What builds each data-plane stream session; None is
        # `_DataPlaneStreamSession`. Tests set a subclass that records opens.
        self._sessionFactory = None
        self._pendingByTraceId: dict[str, _PendingCall] = {}
        # Keyed calls awaiting their root in this client, by master message id.
        # The gather worker resolves them with the root's outcome once its
        # fulfil or fail answered; the await converges without them.
        self._keyedWaitersByMasterId: dict[str, list[asyncio.Future]] = {}
        self._pendingLock = asyncio.Lock()
        self._workerLock = asyncio.Lock()
        self._closeLock = asyncio.Lock()
        self._sessionLock = asyncio.Lock()
        self._workerTask: asyncio.Task[None] | None = None
        self._dataPlaneSession: _DataPlaneStreamSession | None = None
        self._closed = False
        self._lastGatherWorkerFailure = ""

    @classmethod
    def fromNodeTargetForDataPlane(
        cls,
        *,
        nodeTarget: str,
        caCertPath: str = "",
    ) -> "OpNetSubstrateSyncClient":
        cleanedNodeTarget = nodeTarget.strip()
        if not cleanedNodeTarget:
            raise ValueError("nodeTarget must be non-empty")
        return cls(
            config=SubstrateSyncClientConfig(
                nodeTarget=cleanedNodeTarget,
                nodeTargets=(cleanedNodeTarget,),
                caCertPath=caCertPath,
                producerHandle="",
                returnConsumerHandle="",
                returnQueueLinkRef="",
            ),
            requireHandles=False,
        )

    @classmethod
    async def async_fromFlowServerAndConfigService(
        cls,
        *,
        appId: str,
        flowServerTarget: str,
        configServiceTarget: str,
        caCertPath: str = "",
    ) -> "OpNetSubstrateSyncClient":
        if not configServiceTarget.strip():
            raise ValueError("configServiceTarget must be non-empty")
        flowServerClient = FlowServerClient(
            target=flowServerTarget,
            caCertPath=caCertPath,
        )
        ingress = await flowServerClient.async_getJobIngressLinkRefByAppId(
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(app_id=appId)
        )
        producerHandle, returnConsumerHandle, returnQueueLinkRef = cls._getRequiredIngressHandles(
            ingress=ingress,
            appId=appId,
        )

        nodeTarget = await async_getRequiredStringConfigValue(
            configServiceTarget=configServiceTarget,
            key="opnet.substrate.data_plane_target",
            caCertPath=caCertPath,
        )
        try:
            nodeTargets = tuple(
                await async_getRequiredStringListConfigValue(
                    configServiceTarget=configServiceTarget,
                    key="opnet.substrate.data_plane_targets",
                    caCertPath=caCertPath,
                )
            )
        except ConfigKeyNotFoundError:
            # The plural key is exported only where there is more than one
            # data-plane endpoint to order. A GKE cluster whose executor is not
            # the VM one has no substrate load balancers and so exports none,
            # and the single target is the whole failover list. Matching on
            # message text missed this: an unqualified key comes back as
            # NOT_FOUND `Unknown config key`, not as an absent entry.
            nodeTargets = (nodeTarget,)
        try:
            deliveryLeaseMs = int(
                await async_getRequiredStringConfigValue(
                    configServiceTarget=configServiceTarget,
                    key=_DELIVERY_LEASE_CONFIG_KEY,
                    caCertPath=caCertPath,
                )
            )
        except ConfigKeyNotFoundError:
            # A cluster rendered before the key was exported runs the
            # substrate's default lease.
            deliveryLeaseMs = _DEFAULT_DELIVERY_LEASE_MS
        reconnectAttemptDeadlineMs = await _async_readReconnectAttemptDeadlineMs(
            configServiceTarget=configServiceTarget,
            caCertPath=caCertPath,
        )
        return cls(
            config=SubstrateSyncClientConfig(
                nodeTarget=nodeTarget,
                nodeTargets=nodeTargets,
                producerHandle=producerHandle,
                returnConsumerHandle=returnConsumerHandle,
                returnQueueLinkRef=returnQueueLinkRef,
                caCertPath=caCertPath,
                substrateJobId=ingress.controller_id.strip(),
                deliveryLeaseMs=deliveryLeaseMs,
                reconnectAttemptDeadlineMs=reconnectAttemptDeadlineMs,
            )
        )

    @classmethod
    async def async_fromFlowServerAndNodeTarget(
        cls,
        *,
        appId: str,
        flowServerTarget: str,
        nodeTarget: str,
        caCertPath: str = "",
    ) -> "OpNetSubstrateSyncClient":
        cleanedNodeTarget = nodeTarget.strip()
        if not cleanedNodeTarget:
            raise ValueError("nodeTarget must be non-empty")
        flowServerClient = FlowServerClient(
            target=flowServerTarget,
            caCertPath=caCertPath,
        )
        ingress = await flowServerClient.async_getJobIngressLinkRefByAppId(
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(app_id=appId)
        )
        producerHandle, returnConsumerHandle, returnQueueLinkRef = cls._getRequiredIngressHandles(
            ingress=ingress,
            appId=appId,
        )
        return cls(
            config=SubstrateSyncClientConfig(
                nodeTarget=cleanedNodeTarget,
                nodeTargets=(cleanedNodeTarget,),
                producerHandle=producerHandle,
                returnConsumerHandle=returnConsumerHandle,
                returnQueueLinkRef=returnQueueLinkRef,
                caCertPath=caCertPath,
                substrateJobId=ingress.controller_id.strip(),
            )
        )

    @staticmethod
    def _getRequiredIngressHandles(
        *,
        ingress: flow_server_pb2.GetJobIngressLinkRefByAppIdResponse,
        appId: str,
    ) -> tuple[str, str, str]:
        producerHandle = ingress.producer_handle.strip()
        returnConsumerHandle = ingress.return_consumer_handle.strip()
        returnQueueLinkRef = ingress.return_queue_link_ref.strip()
        missingFields: list[str] = []
        if not producerHandle:
            missingFields.append("producer_handle")
        if not returnConsumerHandle:
            missingFields.append("return_consumer_handle")
        if not returnQueueLinkRef:
            missingFields.append("return_queue_link_ref")
        if missingFields:
            joined = ", ".join(missingFields)
            raise RuntimeError(
                f"GetJobIngressLinkRefByAppId for app_id={appId} missing required field(s): {joined}"
            )
        return producerHandle, returnConsumerHandle, returnQueueLinkRef

    async def async_call(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int,
        deadlineTsUnixMs: int = 0,
        timeoutMs: int | None = None,
    ) -> bytes:
        """The reply's payload bytes; `async_callForReply` also says what they are."""
        reply = await self.async_callForReply(
            payload=payload,
            payloadTypeUrl=payloadTypeUrl,
            payloadSerializationFormat=payloadSerializationFormat,
            deadlineTsUnixMs=deadlineTsUnixMs,
            timeoutMs=timeoutMs,
        )
        return reply.payload

    async def async_callForReply(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int,
        deadlineTsUnixMs: int = 0,
        timeoutMs: int | None = None,
    ) -> SyncReply:
        """One synchronous call; the reply's payload with its type URL and format.

        `deadlineTsUnixMs` (above 0) is the call's deadline; `timeoutMs`, or
        the configured `callTimeoutMs` when it is None, sets one only when no
        deadline is given. The gather waits for the reply until that deadline
        and no longer: neither timeout cuts a caller's longer deadline short.
        """
        self._ensureSyncHandlesConfigured()
        if self._closed:
            raise RuntimeError("OpNetSubstrateSyncClient is closed")
        nowMs = int(time.time() * 1000)
        resolvedDeadline = int(deadlineTsUnixMs)
        if resolvedDeadline <= 0:
            resolvedDeadline = nowMs + int(
                self._config.callTimeoutMs if timeoutMs is None else max(int(timeoutMs), 1)
            )
        # The gather's expiry is the deadline's, not a separate timeout.
        resolvedTimeoutMs = max(resolvedDeadline - nowMs, 1)
        # The queue drops a request whose deadline has passed, so a request
        # whose caller already timed out is not run.
        deadlineUnixMicros = resolvedDeadline * 1000
        traceId = str(uuid.uuid4())
        pending = _PendingCall(
            event=asyncio.Event(),
            result=None,
            error=None,
            deadlineTsUnixMs=resolvedDeadline,
        )
        async with self._pendingLock:
            self._pendingByTraceId[traceId] = pending

        await self._async_ensureWorkerStarted()

        childQueueMessage, masterContextMessage, subportName = self._buildScatterMessages(
            payload=payload,
            payloadTypeUrl=payloadTypeUrl,
            payloadSerializationFormat=payloadSerializationFormat,
            traceId=traceId,
            deadlineUnixMicros=deadlineUnixMicros,
            masterMessageId=str(uuid.uuid4()),
        )

        logger.info(
            "substrate sync scatter begin trace_id=%s scatterer_connection_fp=%s gatherer_consumer_fp=%s subport=%s",
            traceId,
            secretFingerprint(self._config.producerHandle),
            secretFingerprint(self._config.returnConsumerHandle),
            subportName,
        )

        try:
            await self._async_scatter(
                childQueueMessage=childQueueMessage,
                masterContextMessage=masterContextMessage,
                subportName=subportName,
                timeoutMillisOverride=resolvedTimeoutMs,
                deadlineTsUnixMs=resolvedDeadline,
            )
            waitSeconds = max((resolvedDeadline - int(time.time() * 1000)) / 1000.0, 0.001)
            try:
                await asyncio.wait_for(pending.event.wait(), timeout=waitSeconds)
            except TimeoutError as exc:
                async with self._pendingLock:
                    pendingCount = len(self._pendingByTraceId)
                worker = self._workerTask
                workerState = (
                    "missing"
                    if worker is None
                    else "done"
                    if worker.done()
                    else "running"
                )
                activeSession = self._dataPlaneSession
                sessionStates = (
                    ""
                    if activeSession is None
                    else f"{activeSession.target}:"
                    f"{'closed' if activeSession.isClosed() else 'open'}"
                )
                logger.warning(
                    "substrate sync timeout trace_id=%s leader_hint=%s "
                    "pending_calls=%d gather_worker=%s last_worker_failure=%s sessions=%s",
                    traceId,
                    self._leaderHint or "<empty>",
                    pendingCount,
                    workerState,
                    self._lastGatherWorkerFailure or "<none>",
                    sessionStates or "<none>",
                )
                raise TimeoutError(
                    "Timed out waiting for sync response "
                    f"trace_id={traceId} timeout_ms={resolvedTimeoutMs}"
                ) from exc
            if pending.error is not None:
                raise pending.error
            if pending.result is None:
                raise RuntimeError(f"Sync call completed without payload trace_id={traceId}")
            return pending.result
        finally:
            async with self._pendingLock:
                self._pendingByTraceId.pop(traceId, None)

    async def async_callKeyed(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int,
        deadlineTsUnixMs: int,
        masterMessageId: str,
        traceId: str,
        awaitUntilMs: int | None = None,
    ) -> SyncReply:
        """One keyed call: its reply is the first call's, on every request with the key.

        Boundary design section 11, "Idempotency keys". Every request, first
        or repeat, creates the key's task-less Promise root in the job's
        ingress namespace (`activation_id` = `masterMessageId`, ordinal 0,
        deadline `deadlineTsUnixMs`). A replayed create reads the root
        first: a settled root answers without a scatter. A new root, or a
        replayed one still pending, scatters the call under `masterMessageId`
        and awaits the root until `deadlineTsUnixMs`, clamped to the root's
        stored deadline. A scatter receipt (`ALREADY_EXISTS`) means another
        request carried the call; this one awaits it. After a replayed
        create, `FAILED_PRECONDITION` (the receipt forgotten while the
        first scatter's gatherer ticket is still open) is awaited the same way.
        The gather worker stores the reply in the root before acking it.
        Nothing is registered in `_pendingByTraceId`, so `traceId` only
        correlates telemetry.

        `awaitUntilMs` (unix ms; None for none) bounds only this request's
        wait, never the call: the root keeps `deadlineTsUnixMs`, as do the
        scatter's message deadline and timeout. The create, the scatter and
        each read get no more transport time than the earlier of the two, and
        the await's slices end at it; an `awaitUntilMs` already passed when
        the await starts still reads the root once (timeout 0). A call still
        running then raises `KeyedCallStillRunningError`; the deadline
        reached at the same moment raises `OutcomeUnknownError` instead.

        Raises:
            KeyedCallWindowClosedError: the create answered `obsolete`.
            KeyedCallQuotaExceededError: the create answered
                `RESOURCE_EXHAUSTED`; nothing was scattered.
            KeyedReplyTooLargeError: the call was performed and its reply
                was over the substrate's inline limit.
            OutcomeUnknownError: the deadline was reached, or the root was
                reclaimed while it was awaited, or a step got no answer
                once the deadline had passed.
            RetryableTransportError: exactly this type, never a subclass,
                when the create, the scatter or the await got no answer, after
                the client's own redirects and retries, before the deadline.
                Resending the same key and deadline is safe.
            KeyedCallStillRunningError: `awaitUntilMs` came while the call
                was still running, before its deadline.
        """
        self._ensureSyncHandlesConfigured()
        if self._closed:
            raise RuntimeError("OpNetSubstrateSyncClient is closed")
        jobId = self._config.substrateJobId.strip()
        if not jobId:
            raise ValueError("a keyed call needs SubstrateSyncClientConfig.substrateJobId")
        cleanedMasterMessageId = masterMessageId.strip()
        if not cleanedMasterMessageId:
            raise ValueError("masterMessageId must be non-empty")
        cleanedTraceId = traceId.strip()
        if not cleanedTraceId:
            raise ValueError("traceId must be non-empty")
        resolvedDeadline = int(deadlineTsUnixMs)
        if resolvedDeadline <= 0:
            raise ValueError(f"a keyed call needs deadlineTsUnixMs > 0, got {deadlineTsUnixMs}")
        resolvedAwaitUntil = None if awaitUntilMs is None else int(awaitUntilMs)
        rootId = _keyedRootId(jobId=jobId, masterMessageId=cleanedMasterMessageId)

        def transportBound(deadline: int) -> int:
            """The transport time of a step: to `deadline`, or `awaitUntilMs` if earlier."""
            return deadline if resolvedAwaitUntil is None else min(deadline, resolvedAwaitUntil)

        await self._async_ensureWorkerStarted()
        # Registered before the scatter, so a reply this client's gather worker
        # stores at once still wakes this call.
        localOutcome = self._registerKeyedWaiter(masterMessageId=cleanedMasterMessageId)
        try:
            storedDeadlineUnixMicros, replayed = await self._async_createKeyedRoot(
                rootId=rootId,
                masterMessageId=cleanedMasterMessageId,
                deadlineTsUnixMs=resolvedDeadline,
                transportDeadlineTsUnixMs=transportBound(resolvedDeadline),
                traceId=cleanedTraceId,
            )
            effectiveDeadline = resolvedDeadline
            if storedDeadlineUnixMicros is not None:
                effectiveDeadline = min(resolvedDeadline, storedDeadlineUnixMicros // 1000)
            deadlinePassed = effectiveDeadline <= self._nowUnixMs()
            if replayed or deadlinePassed:
                # A settled root answers without a scatter: the call ran, and a
                # scatter whose receipt is forgotten could run it again.
                settledReply = await self._async_readKeyedRoot(
                    rootId=rootId,
                    masterMessageId=cleanedMasterMessageId,
                    traceId=cleanedTraceId,
                    deadlineTsUnixMs=effectiveDeadline,
                    transportDeadlineTsUnixMs=transportBound(effectiveDeadline),
                )
                if settledReply is not None:
                    return settledReply
            if deadlinePassed:
                raise OutcomeUnknownError(
                    "keyed call deadline reached before its scatter "
                    f"master_message_id={cleanedMasterMessageId} deadline_unix_ms={effectiveDeadline}"
                )
            await self._async_scatterKeyed(
                payload=payload,
                payloadTypeUrl=payloadTypeUrl,
                payloadSerializationFormat=payloadSerializationFormat,
                masterMessageId=cleanedMasterMessageId,
                traceId=cleanedTraceId,
                deadlineTsUnixMs=effectiveDeadline,
                transportDeadlineTsUnixMs=transportBound(effectiveDeadline),
                replayed=replayed,
            )
            return await self._async_awaitKeyedRoot(
                rootId=rootId,
                masterMessageId=cleanedMasterMessageId,
                traceId=cleanedTraceId,
                deadlineTsUnixMs=effectiveDeadline,
                awaitUntilMs=resolvedAwaitUntil,
                localOutcome=localOutcome,
            )
        finally:
            self._unregisterKeyedWaiter(
                masterMessageId=cleanedMasterMessageId,
                future=localOutcome,
            )

    @staticmethod
    def _nowUnixMs() -> int:
        return int(time.time() * 1000)

    def _registerKeyedWaiter(self, *, masterMessageId: str) -> asyncio.Future:
        future = asyncio.get_running_loop().create_future()
        self._keyedWaitersByMasterId.setdefault(masterMessageId, []).append(future)
        return future

    def _unregisterKeyedWaiter(self, *, masterMessageId: str, future: asyncio.Future) -> None:
        waiters = self._keyedWaitersByMasterId.get(masterMessageId)
        if waiters is None:
            return
        with contextlib.suppress(ValueError):
            waiters.remove(future)
        if not waiters:
            del self._keyedWaitersByMasterId[masterMessageId]

    def _resolveKeyedWaiters(self, *, masterMessageId: str, outcome: _KeyedOutcome) -> None:
        for future in self._keyedWaitersByMasterId.pop(masterMessageId, []):
            if not future.done():
                future.set_result(outcome)

    async def _async_keyedDataPlaneCall(
        self,
        *,
        request: opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest,
        operationName: str,
        deadlineTsUnixMs: int,
        callDeadlineTsUnixMs: int | None = None,
        duplicateConfirmsCommit: bool = False,
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse:
        """One request of a keyed call; no answer is `RetryableTransportError`.

        Whatever ends the request without an answer (a transport failure
        before or after the request reached the wire, a leader change, the
        budget spent) is raised as exactly `RetryableTransportError`, which
        the gateway answers as retryable: every step of a keyed call is safe
        to repeat with the same key and deadline. Once the call's deadline
        (`callDeadlineTsUnixMs`, by default `deadlineTsUnixMs`) has passed a
        repeat can no longer help, so it is `OutcomeUnknownError` instead.
        """
        if callDeadlineTsUnixMs is None:
            callDeadlineTsUnixMs = deadlineTsUnixMs
        try:
            return await self._async_dataPlaneCallWithRedirects(
                request=request,
                operationName=operationName,
                duplicateConfirmsCommit=duplicateConfirmsCommit,
                deadlineTsUnixMs=deadlineTsUnixMs,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "substrate sync keyed %s got no answer request_id=%s error=%s: %s",
                operationName,
                request.request_id,
                type(exc).__name__,
                exc,
            )
            if self._nowUnixMs() >= callDeadlineTsUnixMs:
                raise OutcomeUnknownError(
                    f"keyed {operationName} got no answer by the call's deadline "
                    f"request_id={request.request_id}: {exc}"
                ) from exc
            raise RetryableTransportError(
                f"keyed {operationName} got no answer request_id={request.request_id}: {exc}"
            ) from exc

    async def _async_createKeyedRoot(
        self,
        *,
        rootId: str,
        masterMessageId: str,
        deadlineTsUnixMs: int,
        transportDeadlineTsUnixMs: int,
        traceId: str,
    ) -> tuple[int | None, bool]:
        """Creates or replays the key's root; returns its stored deadline in micros and `replayed`.

        The root's deadline is `deadlineTsUnixMs`; the create gets transport
        time to `transportDeadlineTsUnixMs` (never later).
        """
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-create-promise-{uuid.uuid4()}",
            create_promise=opnet_substrate_pb2.OpNetSubstrateCreatePromiseRequest(
                connection_id=self._config.producerHandle,
                activation_id=masterMessageId,
                ordinal=0,
                deadline_unix_micros=deadlineTsUnixMs * 1000,
            ),
        )
        response = await self._async_keyedDataPlaneCall(
            request=request,
            operationName="create_promise",
            deadlineTsUnixMs=transportDeadlineTsUnixMs,
            callDeadlineTsUnixMs=deadlineTsUnixMs,
        )
        outcome = response.WhichOneof("outcome")
        if outcome == "promise":
            promise = response.promise
            if promise.obsolete:
                logger.info(
                    "substrate sync keyed create obsolete trace_id=%s master_message_id=%s root_id=%s",
                    traceId,
                    masterMessageId,
                    rootId,
                )
                raise KeyedCallWindowClosedError(
                    "this key was already used and its window has closed "
                    f"master_message_id={masterMessageId}"
                )
            if promise.root_id != rootId:
                raise RuntimeError(
                    "keyed create returned a root id other than the derived one "
                    f"derived={rootId} returned={promise.root_id}"
                )
            storedDeadline = (
                int(promise.deadline_unix_micros)
                if promise.HasField("deadline_unix_micros")
                else None
            )
            logger.info(
                "substrate sync keyed create trace_id=%s master_message_id=%s root_id=%s "
                "replayed=%s stored_deadline_unix_micros=%s",
                traceId,
                masterMessageId,
                rootId,
                promise.replayed,
                storedDeadline,
            )
            return storedDeadline, bool(promise.replayed)
        if outcome == "result":
            result = response.result
            if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_RESOURCE_EXHAUSTED:
                logger.info(
                    "substrate sync keyed create over quota trace_id=%s master_message_id=%s message=%s",
                    traceId,
                    masterMessageId,
                    result.message,
                )
                raise KeyedCallQuotaExceededError(
                    f"ingress Promise namespace is at its live-root quota: {result.message}"
                )
            raise RuntimeError(
                f"keyed create failed code={result.code} message={result.message}"
            )
        raise RuntimeError(f"keyed create returned unexpected outcome {outcome}")

    async def _async_scatterKeyed(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int,
        masterMessageId: str,
        traceId: str,
        deadlineTsUnixMs: int,
        transportDeadlineTsUnixMs: int,
        replayed: bool,
    ) -> None:
        """Scatters the call under the key's master id; a receipt is not an error.

        The message carries `deadlineTsUnixMs`; the scatter gets transport
        time to `transportDeadlineTsUnixMs` (never later).

        After a replayed create (`replayed`), `FAILED_PRECONDITION` is not
        an error either: it is what the scatter answers when the first scatter's
        receipt is forgotten while its gatherer ticket is still open, so the
        call was already scattered. After a new create no earlier scatter exists,
        and `FAILED_PRECONDITION` (a missing scatterer or gatherer) fails.
        """
        await self._async_ensureWorkerStarted()
        childQueueMessage, masterContextMessage, subportName = self._buildScatterMessages(
            payload=payload,
            payloadTypeUrl=payloadTypeUrl,
            payloadSerializationFormat=payloadSerializationFormat,
            traceId=traceId,
            deadlineUnixMicros=deadlineTsUnixMs * 1000,
            masterMessageId=masterMessageId,
        )
        request = self._buildScatterRequest(
            childQueueMessage=childQueueMessage,
            masterContextMessage=masterContextMessage,
            subportName=subportName,
            timeoutMillisOverride=max(deadlineTsUnixMs - self._nowUnixMs(), 1),
        )
        response = await self._async_keyedDataPlaneCall(
            request=request,
            operationName="scatter",
            deadlineTsUnixMs=transportDeadlineTsUnixMs,
            callDeadlineTsUnixMs=deadlineTsUnixMs,
            duplicateConfirmsCommit=True,
        )
        result = response.result
        if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
            logger.info(
                "substrate sync keyed scatter carried the call trace_id=%s master_message_id=%s",
                traceId,
                masterMessageId,
            )
            return
        if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS:
            # Another request with this key carried the call, possibly one
            # that replayed this request's create before this scatter: await it.
            logger.info(
                "substrate sync keyed scatter already carried by another request "
                "trace_id=%s master_message_id=%s",
                traceId,
                masterMessageId,
            )
            return
        if replayed and result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION:
            logger.info(
                "substrate sync keyed scatter of a replayed root answered failed precondition; "
                "the call was already scattered, awaiting it trace_id=%s master_message_id=%s message=%s",
                traceId,
                masterMessageId,
                result.message,
            )
            return
        raise RuntimeError(
            "keyed scatter failed "
            f"code={result.code} message={result.message} leader_target={result.leader_target}"
        )

    async def _async_awaitKeyedRoot(
        self,
        *,
        rootId: str,
        masterMessageId: str,
        traceId: str,
        deadlineTsUnixMs: int,
        awaitUntilMs: int | None,
        localOutcome: asyncio.Future,
    ) -> SyncReply:
        """Reads the root in `AwaitFuture` slices until it is ready, the deadline, or `awaitUntilMs`.

        The deadline is checked first, so `OutcomeUnknownError` wins a tie
        with `awaitUntilMs`. A slice never runs past `awaitUntilMs`; one
        already passed gets a single read with timeout 0, and the call still
        pending after it, or when `awaitUntilMs` comes mid-slice, raises
        `KeyedCallStillRunningError`.
        """
        finalReadSent = False
        while True:
            nowMs = self._nowUnixMs()
            remainingMs = deadlineTsUnixMs - nowMs
            if remainingMs <= 0:
                logger.info(
                    "substrate sync keyed await reached its deadline trace_id=%s master_message_id=%s",
                    traceId,
                    masterMessageId,
                )
                raise OutcomeUnknownError(
                    "keyed call deadline reached while the call was outstanding "
                    f"master_message_id={masterMessageId}"
                )
            sliceMs = min(_KEYED_AWAIT_SLICE_MS, remainingMs)
            waitSeconds: float | None = None
            transportDeadline = deadlineTsUnixMs
            if awaitUntilMs is not None:
                holdRemainingMs = awaitUntilMs - nowMs
                if holdRemainingMs <= 0:
                    if finalReadSent:
                        raise self._keyedStillRunning(traceId=traceId, masterMessageId=masterMessageId)
                    # One read, not cut short: a root settled by now still answers.
                    finalReadSent = True
                    sliceMs = 0
                else:
                    sliceMs = min(sliceMs, holdRemainingMs)
                    waitSeconds = holdRemainingMs / 1000.0
                transportDeadline = max(min(deadlineTsUnixMs, awaitUntilMs), nowMs)
            if not self._closed:
                await self._async_ensureWorkerStarted()
            request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id=f"sync-await-future-{uuid.uuid4()}",
                await_future=opnet_substrate_pb2.OpNetSubstrateAwaitFutureRequest(
                    connection_id=self._config.producerHandle,
                    root_id=rootId,
                    timeout_millis=sliceMs,
                ),
            )
            # The transport budget runs past the deadline (or `awaitUntilMs`)
            # by one attempt, so the last slice's answer is not cut off by its
            # own deadline.
            awaitTask = asyncio.create_task(
                self._async_keyedDataPlaneCall(
                    request=request,
                    operationName=_AWAIT_FUTURE_OPERATION,
                    deadlineTsUnixMs=transportDeadline + _DEFAULT_DATA_PLANE_STREAM_ATTEMPT_TIMEOUT_MS,
                    callDeadlineTsUnixMs=deadlineTsUnixMs,
                )
            )
            try:
                done, _ = await asyncio.wait(
                    {awaitTask, localOutcome},
                    timeout=waitSeconds,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            except asyncio.CancelledError:
                awaitTask.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await awaitTask
                raise
            if not done:
                # `awaitUntilMs` came mid-slice.
                awaitTask.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await awaitTask
                if self._nowUnixMs() >= deadlineTsUnixMs:
                    raise OutcomeUnknownError(
                        "keyed call deadline reached while the call was outstanding "
                        f"master_message_id={masterMessageId}"
                    )
                raise self._keyedStillRunning(traceId=traceId, masterMessageId=masterMessageId)
            if awaitTask not in done:
                awaitTask.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await awaitTask
                logger.info(
                    "substrate sync keyed await woken locally trace_id=%s master_message_id=%s",
                    traceId,
                    masterMessageId,
                )
                return self._replyFromKeyedOutcome(
                    outcome=localOutcome.result(),
                    masterMessageId=masterMessageId,
                )
            reply = self._replyFromAwaitResponse(
                response=awaitTask.result(),
                masterMessageId=masterMessageId,
                traceId=traceId,
            )
            if reply is not None:
                return reply

    @staticmethod
    def _keyedStillRunning(*, traceId: str, masterMessageId: str) -> KeyedCallStillRunningError:
        logger.info(
            "substrate sync keyed await ended at its await bound with the call still running "
            "trace_id=%s master_message_id=%s",
            traceId,
            masterMessageId,
        )
        return KeyedCallStillRunningError(
            "keyed call still running at the await bound "
            f"master_message_id={masterMessageId}"
        )

    async def _async_readKeyedRoot(
        self,
        *,
        rootId: str,
        masterMessageId: str,
        traceId: str,
        deadlineTsUnixMs: int,
        transportDeadlineTsUnixMs: int,
    ) -> SyncReply | None:
        """Reads the root once (`AwaitFuture` with timeout 0); None while it is pending.

        A settled root returns its reply or raises as the await does
        (`KeyedReplyTooLargeError`), and so do `obsolete` and `NOT_FOUND`
        (`OutcomeUnknownError`). The read gets one attempt's transport time
        even when the call's deadline (`deadlineTsUnixMs`) has passed, since
        a settled root still answers then; it is counted from
        `transportDeadlineTsUnixMs`, the deadline or an earlier await bound.
        """
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-await-future-{uuid.uuid4()}",
            await_future=opnet_substrate_pb2.OpNetSubstrateAwaitFutureRequest(
                connection_id=self._config.producerHandle,
                root_id=rootId,
                timeout_millis=0,
            ),
        )
        response = await self._async_keyedDataPlaneCall(
            request=request,
            operationName=_AWAIT_FUTURE_OPERATION,
            deadlineTsUnixMs=(
                max(transportDeadlineTsUnixMs, self._nowUnixMs())
                + _DEFAULT_DATA_PLANE_STREAM_ATTEMPT_TIMEOUT_MS
            ),
            callDeadlineTsUnixMs=deadlineTsUnixMs,
        )
        reply = self._replyFromAwaitResponse(
            response=response,
            masterMessageId=masterMessageId,
            traceId=traceId,
        )
        if reply is None:
            logger.info(
                "substrate sync keyed replayed root still pending trace_id=%s master_message_id=%s",
                traceId,
                masterMessageId,
            )
        return reply

    def _replyFromAwaitResponse(
        self,
        *,
        response: opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse,
        masterMessageId: str,
        traceId: str,
    ) -> SyncReply | None:
        """The reply an `AwaitFuture` answer gives, or None when the root is not ready."""
        outcome = response.WhichOneof("outcome")
        if outcome == "promise":
            promise = response.promise
            if promise.obsolete:
                logger.info(
                    "substrate sync keyed root reclaimed while awaited trace_id=%s master_message_id=%s",
                    traceId,
                    masterMessageId,
                )
                raise OutcomeUnknownError(
                    "keyed call's root was reclaimed while it was awaited "
                    f"master_message_id={masterMessageId}"
                )
            if not promise.ready:
                return None
            if promise.node_state == multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE:
                keyedOutcome = _KeyedOutcome(isError=False, data=promise.outcome.inline_bytes)
            elif promise.node_state == multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR:
                keyedOutcome = _KeyedOutcome(isError=True, data=promise.outcome.inline_bytes)
            else:
                raise RuntimeError(
                    f"keyed root ready in unexpected state {promise.node_state} "
                    f"master_message_id={masterMessageId}"
                )
            logger.info(
                "substrate sync keyed await ready trace_id=%s master_message_id=%s error=%s",
                traceId,
                masterMessageId,
                keyedOutcome.isError,
            )
            return self._replyFromKeyedOutcome(
                outcome=keyedOutcome,
                masterMessageId=masterMessageId,
            )
        if outcome == "result":
            result = response.result
            if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND:
                # Reclaimed and past the tombstone horizon.
                raise OutcomeUnknownError(
                    "keyed call's root no longer exists "
                    f"master_message_id={masterMessageId}: {result.message}"
                )
            raise RuntimeError(
                f"keyed await failed code={result.code} message={result.message}"
            )
        raise RuntimeError(f"keyed await returned unexpected outcome {outcome}")

    @staticmethod
    def _replyFromKeyedOutcome(*, outcome: _KeyedOutcome, masterMessageId: str) -> SyncReply:
        if outcome.isError:
            if outcome.data == KEYED_REPLY_TOO_LARGE_MARKER:
                raise KeyedReplyTooLargeError(
                    "performed; its reply is too large to retain for an idempotent call "
                    f"master_message_id={masterMessageId}"
                )
            raise RuntimeError(
                f"keyed root holds an unknown error master_message_id={masterMessageId}"
            )
        return _decodeKeyedReply(outcome.data)

    def _buildScatterMessages(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int,
        traceId: str,
        deadlineUnixMicros: int,
        masterMessageId: str,
    ) -> tuple[queue_common_pb2.QueueMessage, queue_common_pb2.QueueMessage, str]:
        """The child and master messages of one sync scatter, and the subport.

        The child id is random; the master id is the caller's.
        """
        bridgeLinkRef = self._config.returnQueueLinkRef
        subportName = self._subportNameFromGathererSubportRef(
            gathererSubportRef=bridgeLinkRef
        )

        opnetMessage = opnet_types_pb2.OpNetMessage(
            payload_type=opnet_types_pb2.OpNetPayloadType(
                serialization_format=payloadSerializationFormat,
                type_url=payloadTypeUrl,
            ),
            payload=payload,
            message_context=opnet_types_pb2.MessageContext(
                trace_id=traceId,
                bridge_link_refs=[bridgeLinkRef],
                deadline_ts=deadlineUnixMicros,
            ),
        )
        childQueueMessage = queue_common_pb2.QueueMessage(
            message_id=str(uuid.uuid4()),
            payload=opnetMessage.SerializeToString(),
            trace_id=traceId,
            deadline_unix_micros=deadlineUnixMicros,
        )
        masterContextMessage = queue_common_pb2.QueueMessage(
            message_id=masterMessageId,
            payload=opnet_types_pb2.OpNetMessage(
                payload_type=opnet_types_pb2.OpNetPayloadType(
                    serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                    type_url="type.googleapis.com/lumecode.lumeflow.runtime.v1.MessageContext",
                ),
                payload=opnetMessage.message_context.SerializeToString(),
                message_context=opnet_types_pb2.MessageContext(
                    trace_id=traceId,
                    bridge_link_refs=[bridgeLinkRef],
                    deadline_ts=deadlineUnixMicros,
                ),
            ).SerializeToString(),
            trace_id=traceId,
            deadline_unix_micros=deadlineUnixMicros,
        )
        return childQueueMessage, masterContextMessage, subportName

    async def async_close(self) -> None:
        async with self._closeLock:
            if self._closed:
                return
            self._closed = True
            workerTask = self._workerTask
            self._workerTask = None

        if workerTask is not None:
            workerTask.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await workerTask

        await self._async_closeSession(reason="client shutdown")
        self._openLatencyRecorder.flush()

        pendingToWake: list[_PendingCall]
        async with self._pendingLock:
            pendingToWake = list(self._pendingByTraceId.values())
            self._pendingByTraceId.clear()
        for pending in pendingToWake:
            pending.error = RuntimeError("OpNetSubstrateSyncClient shutdown")
            pending.event.set()

    def getLeaderHint(self) -> str:
        return self._leaderHint

    def setLeaderHint(self, target: str) -> None:
        cleaned = self._canonicalizeTarget(target=target)
        if not cleaned:
            logger.warning("substrate sync ignoring invalid leader hint target=%s", target)
            return
        if cleaned == self._leaderHint:
            return
        logger.info("substrate sync redirect leader target=%s", cleaned)
        self._leaderHint = cleaned

    async def async_callNodeDataPlaneWithRedirects(
        self,
        *,
        request: opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest,
        operationName: str,
        duplicateConfirmsCommit: bool = False,
        deadlineTsUnixMs: int = 0,
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse:
        """Send one data-plane request, following redirects and retrying.

        Set `duplicateConfirmsCommit` for enqueue and scatter requests, whose message
        identity makes a duplicate meaningful. Leave it unset for operations where
        `ALREADY_EXISTS` carries no commit information.
        """

        return await self._async_dataPlaneCallWithRedirects(
            request=request,
            operationName=operationName,
            duplicateConfirmsCommit=duplicateConfirmsCommit,
            deadlineTsUnixMs=deadlineTsUnixMs,
        )

    def _ensureSyncHandlesConfigured(self) -> None:
        if not self._requireHandles:
            raise RuntimeError(
                "sync call path is not configured for this client instance; "
                "use async_callNodeDataPlaneWithRedirects for data-plane only usage"
            )

    @staticmethod
    def _canonicalizeTarget(*, target: str) -> str:
        cleaned = (target or "").strip()
        if not cleaned:
            return ""
        scheme = "tcp://"
        if cleaned.startswith("tls://"):
            scheme = "tls://"
        if "://" not in cleaned and ":" in cleaned:
            cleaned = f"tcp://{cleaned}"
        try:
            parsed = NetTarget.parseTarget(cleaned)
        except ValueError:
            return ""
        path = parsed.getPath()
        if path is not None:
            return f"unix://{path}"
        host = parsed.getHost()
        port = parsed.getPort()
        if host is None or port is None:
            return ""
        return f"{scheme}{host}:{port}"

    @classmethod
    def _buildCandidateTargets(
        cls,
        *,
        primaryTarget: str,
        extraTargets: Sequence[str],
    ) -> tuple[str, ...]:
        orderedTargets: list[str] = []
        seenTargets: set[str] = set()
        for target in [primaryTarget, *list(extraTargets)]:
            canonicalTarget = cls._canonicalizeTarget(target=target)
            if not canonicalTarget or canonicalTarget in seenTargets:
                continue
            orderedTargets.append(canonicalTarget)
            seenTargets.add(canonicalTarget)
        if len(orderedTargets) == 0:
            raise ValueError("at least one valid candidate target is required")
        return tuple(orderedTargets)

    def _orderedTargetsForAttempt(self) -> tuple[str, ...]:
        """The targets in the order a new attempt tries them.

        The leader hint unless it is cooling down, then every candidate that is
        not, in configured order, then the cooling-down ones, the one that
        failed longest ago first. A target that just failed is demoted, never
        skipped: once every other target has failed too, it is tried again.
        """

        coolingDown = self._coolingDownTargets()
        orderedTargets: list[str] = []
        preferredTarget = self._canonicalizeTarget(target=self._leaderHint)
        if preferredTarget and preferredTarget not in coolingDown:
            orderedTargets.append(preferredTarget)
        orderedTargets.extend(
            target
            for target in self._candidateTargets
            if target not in coolingDown and target not in orderedTargets
        )
        orderedTargets.extend(
            sorted(
                (target for target in coolingDown if target in self._candidateTargets),
                key=lambda target: coolingDown[target],
            )
        )
        if preferredTarget in coolingDown and preferredTarget not in orderedTargets:
            orderedTargets.append(preferredTarget)
        return tuple(orderedTargets)

    def _coolingDownTargets(self) -> dict[str, float]:
        """The targets whose cool-down has not ended, with when it ends."""

        now = time.monotonic()
        expired = [
            target for target, coolDownEnd in self._coolDownEndByTarget.items() if coolDownEnd <= now
        ]
        for target in expired:
            del self._coolDownEndByTarget[target]
        return dict(self._coolDownEndByTarget)

    def _isCoolingDown(self, *, target: str) -> bool:
        return target in self._coolingDownTargets()

    def _noteTargetFailed(self, *, target: str) -> None:
        """Start (or restart) `target`'s cool-down after a failed attempt.

        A leader hint naming it is dropped at once: the next attempt of every
        call starts at a target that has not just failed.
        """

        self._coolDownEndByTarget[target] = (
            time.monotonic() + self._failedTargetCooldownSeconds
        )
        if self._leaderHint == target:
            logger.info(
                "substrate sync leader hint dropped after its target failed target=%s "
                "cooldown_ms=%d",
                target,
                int(self._failedTargetCooldownSeconds * 1000),
            )
            self._leaderHint = ""

    def _noteTargetAnswered(self, *, target: str) -> None:
        """A target that answered, whatever it answered, ends its cool-down."""

        self._coolDownEndByTarget.pop(target, None)

    def _noteAnsweringTarget(self, *, target: str) -> None:
        """Remember the replica that answered as the leader hint.

        Any answer that is neither a redirect nor an UNAVAILABLE result comes
        from the replica serving this client's redirect group as leader, so
        later calls start there instead of at a hint that a failed transport
        attempt left behind. The hint is per client, and a client talks to one
        redirect group's targets.
        """

        cleaned = self._canonicalizeTarget(target=target)
        if not cleaned or cleaned == self._leaderHint:
            return
        logger.info(
            "substrate sync leader hint set to answering target=%s previous=%s",
            cleaned,
            self._leaderHint or "<empty>",
        )
        self._leaderHint = cleaned

    def _firstTargetNotIn(self, *, excludedTargets: set[str]) -> str:
        for candidateTarget in self._orderedTargetsForAttempt():
            if candidateTarget not in excludedTargets:
                return candidateTarget
        return ""

    def _rotateLeaderHintAwayFromTarget(self, *, currentTarget: str) -> None:
        for candidateTarget in self._candidateTargets:
            if candidateTarget == currentTarget:
                continue
            self.setLeaderHint(candidateTarget)
            return

    @staticmethod
    def _redirectTargetFromResponse(
        *,
        response: opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse,
    ) -> str:
        outcome = response.WhichOneof("outcome")
        if outcome != "redirect":
            return ""
        target = (response.redirect.target or "").strip()
        if not target:
            return ""
        return OpNetSubstrateSyncClient._canonicalizeTarget(target=target)

    @staticmethod
    def _isRetryableTransportException(error: Exception) -> bool:
        for current in _iterExceptionChain(error):
            if isinstance(current, (_RetryableSessionRecycleError, _RetryableTransportError)):
                return True
            if isinstance(current, GRPCError) and current.status in _RETRYABLE_GRPC_STATUSES:
                return True
            if isinstance(current, OSError) and _isRetryableOSError(current):
                return True
            if _messageLooksRetryableTransport(str(current or "")):
                return True
        return False

    @staticmethod
    def _isAmbiguousTransportException(error: Exception) -> bool:
        for current in _iterExceptionChain(error):
            if isinstance(current, _AmbiguousTransportError):
                return True
        return False

    @staticmethod
    def _isRetryableSessionRecycleException(error: Exception) -> bool:
        for current in _iterExceptionChain(error):
            if isinstance(current, _RetryableSessionRecycleError):
                return True
        return False

    @staticmethod
    def _isRetryableSessionHandoffException(error: Exception) -> bool:
        if OpNetSubstrateSyncClient._isRetryableSessionRecycleException(error):
            return True
        for current in _iterExceptionChain(error):
            if "SESSION IS CLOSED" in str(current or "").upper():
                return True
        return False

    def _isTimeoutCutShortByCallerDeadline(
        self,
        *,
        error: Exception,
        rpcTimeoutMs: int,
        fullAttemptRpcTimeoutMs: int,
    ) -> bool:
        """Whether `error` is a timeout whose phase had less than its own deadline.

        An attempt's budget is its own timeout cut to the call's remaining
        deadline. The stream open's own deadline is the reconnect attempt
        deadline, the send's the operation timeout, the answer's the full
        per-attempt timeout; a timeout counts against the target only when its
        phase had all of it.
        """

        phase = _timeoutPhaseOf(error)
        if phase == _TIMEOUT_PHASE_OPEN:
            ownTimeoutMs = self._config.reconnectAttemptDeadlineMs
        elif phase == _TIMEOUT_PHASE_SEND:
            ownTimeoutMs = min(fullAttemptRpcTimeoutMs, _DEFAULT_DATA_PLANE_STREAM_ATTEMPT_TIMEOUT_MS)
        elif phase == _TIMEOUT_PHASE_ANSWER:
            ownTimeoutMs = fullAttemptRpcTimeoutMs
        else:
            return False
        return rpcTimeoutMs < ownTimeoutMs

    def _perAttemptRpcTimeoutMs(self, *, operationName: str) -> int:
        if operationName == "gather":
            return _DEFAULT_LONG_POLL_ATTEMPT_TIMEOUT_MS
        if operationName == _AWAIT_FUTURE_OPERATION:
            return _KEYED_AWAIT_SLICE_MS + _DEFAULT_DATA_PLANE_STREAM_ATTEMPT_TIMEOUT_MS
        return _DEFAULT_DATA_PLANE_STREAM_ATTEMPT_TIMEOUT_MS

    def _retryBackoffSeconds(self, attempt: int) -> float:
        return min(
            self._config.retryBackoffBaseSeconds * (2 ** max(attempt, 0)),
            self._config.retryBackoffMaxSeconds,
        )

    async def _async_ensureWorkerStarted(self) -> None:
        if self._workerTask is not None and not self._workerTask.done():
            return
        async with self._workerLock:
            if self._workerTask is not None and not self._workerTask.done():
                return
            self._workerTask = asyncio.create_task(self._async_runGatherWorker())

    async def _async_runGatherWorker(self) -> None:
        self._lastGatherWorkerFailure = ""
        try:
            while True:
                if self._closed:
                    return
                if self._gatherReleasePending:
                    await self._async_releaseLostGathers()
                consumerHandle = self._config.returnConsumerHandle
                # From the gather to the delivery's ack or nack, this client
                # holds the consumer: no release runs meanwhile.
                await _RETURN_CONSUMER_ACTIVITY.async_enter(consumerHandle)
                try:
                    received = await self._async_gatherAndHandleOnce()
                finally:
                    _RETURN_CONSUMER_ACTIVITY.exit(consumerHandle)
                if not received:
                    await asyncio.sleep(self._config.dequeuePollIntervalSeconds)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._lastGatherWorkerFailure = f"{type(exc).__name__}: {exc}"
            logger.exception("substrate sync gather worker failed")
            pendingToWake: list[_PendingCall]
            async with self._pendingLock:
                pendingToWake = list(self._pendingByTraceId.values())
                self._pendingByTraceId.clear()
            for pending in pendingToWake:
                pending.error = RuntimeError("substrate gather worker terminated")
                pending.event.set()
        finally:
            currentTask = asyncio.current_task()
            async with self._workerLock:
                if self._workerTask is currentTask:
                    self._workerTask = None

    async def _async_gatherAndHandleOnce(self) -> bool:
        """Gather once and handle the delivery to its ack or nack; False when none came."""

        gatherResponse = await self._async_gatherOnce()
        if gatherResponse is None:
            return False

        gatherDelivery = gatherResponse.gather_delivery
        gatherMessageId = gatherDelivery.gather_message_id.strip()
        # Renewal belongs to the process doing the work: this client
        # renews the delivery from receipt until just before its ack or
        # nack, so a gather held across a store that waits out a
        # failover is not redelivered, no extend races the ack, and a
        # client that dies stops renewing. The `finally` covers a hold
        # that ends without an ack (a reply left for redelivery, a
        # cancelled worker).
        renewal = self._startGatherRenewal(gatherMessageId)
        try:
            traceId = self._traceIdFromGatherDelivery(delivery=gatherDelivery)

            pending: _PendingCall | None = None
            if traceId:
                async with self._pendingLock:
                    pending = self._pendingByTraceId.get(traceId)

            if pending is None and self._config.substrateJobId.strip():
                # A keyed call's reply, or an unkeyed orphan: store it in
                # the key's root first, ack only once that answered.
                await self._async_storeUnmatchedReply(
                    delivery=gatherDelivery,
                    traceId=traceId,
                    gatherMessageId=gatherMessageId,
                    renewal=renewal,
                )
                return True

            if pending is None:
                logger.info(
                    "substrate sync gather unknown trace_id=%s gather_message_id=%s; acking orphaned delivery",
                    traceId or "<empty>",
                    gatherMessageId or "<empty>",
                )
                await self._async_stopGatherRenewal(renewal)
                try:
                    await self._async_ackMessage(messageId=gatherMessageId)
                except Exception:
                    logger.exception(
                        "substrate sync ack failed for orphaned gather delivery "
                        "trace_id=%s gather_message_id=%s",
                        traceId or "<empty>",
                        gatherMessageId or "<empty>",
                    )
                return True

            try:
                reply = self._extractGatheredReply(delivery=gatherDelivery)
                logger.info(
                    "substrate sync gather matched trace_id=%s gather_message_id=%s",
                    traceId,
                    gatherMessageId,
                )
                pending.result = reply
                pending.event.set()
                await self._async_stopGatherRenewal(renewal)
                try:
                    await self._async_ackMessage(messageId=gatherMessageId)
                except Exception:
                    logger.exception(
                        "substrate sync ack failed for matched gather delivery "
                        "trace_id=%s gather_message_id=%s",
                        traceId or "<empty>",
                        gatherMessageId or "<empty>",
                    )
            except Exception as exc:
                pending.error = exc
                pending.event.set()
                await self._async_stopGatherRenewal(renewal)
                try:
                    await self._async_nackMessage(messageId=gatherMessageId)
                except Exception:
                    logger.exception(
                        "substrate sync nack failed for errored gather delivery "
                        "trace_id=%s gather_message_id=%s",
                        traceId or "<empty>",
                        gatherMessageId or "<empty>",
                    )
                return True
        finally:
            await self._async_stopGatherRenewal(renewal)
        return True

    def _startGatherRenewal(self, messageId: str) -> tuple[asyncio.Event, asyncio.Task[None]] | None:
        """Start renewing a held gather delivery every lease/3; None for one without an id."""

        if not messageId:
            return None
        stop = asyncio.Event()
        return stop, asyncio.create_task(self._async_renewGatherDelivery(messageId, stop))

    async def _async_stopGatherRenewal(self, renewal: tuple[asyncio.Event, asyncio.Task[None]] | None) -> None:
        """Stop renewing; called just before the delivery's ack or nack, and again (a no-op) when the hold ends.

        The renewal is stopped, not cancelled, so an extend already in flight
        finishes before this returns and no extend is sent beside the ack.
        """

        if renewal is None:
            return
        stop, task = renewal
        stop.set()
        await asyncio.gather(task, return_exceptions=True)

    async def _async_renewGatherDelivery(self, messageId: str, stop: asyncio.Event) -> None:
        """Extend the delivery's lease every lease/3 until `stop`; each extend is bounded by the lease."""

        leaseSeconds = self._config.deliveryLeaseMs / 1000
        while True:
            if await self._async_waitRenewalInterval(leaseSeconds / 3, stop):
                return
            try:
                await asyncio.wait_for(self._async_extendAckMessage(messageId=messageId), leaseSeconds)
            except Exception as exc:  # noqa: BLE001 - a failed renewal must not end the hold
                logger.warning(
                    "substrate sync gather renewal failed gather_message_id=%s: %r", messageId, exc
                )

    async def _async_waitRenewalInterval(self, seconds: float, stop: asyncio.Event) -> bool:
        """Wait one renewal interval; True when `stop` was set first. Tests replace it."""

        try:
            await asyncio.wait_for(stop.wait(), seconds)
        except TimeoutError:
            return stop.is_set()
        return True

    async def _async_extendAckMessage(self, *, messageId: str) -> None:
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-extend-{uuid.uuid4()}",
            extend_ack=opnet_substrate_pb2.OpNetSubstrateExtendAckRequest(
                connection_id=self._config.returnConsumerHandle,
                message_id=messageId,
            ),
        )
        response = await self._async_dataPlaneCallWithRedirects(
            request=request,
            operationName="extend_ack",
        )
        result = response.result
        if result.code != opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
            raise RuntimeError(
                "extend_ack failed "
                f"code={result.code} message={result.message} leader_target={result.leader_target}"
            )

    async def _async_storeUnmatchedReply(
        self,
        *,
        delivery: opnet_substrate_pb2.OpNetSubstrateGatherDelivery,
        traceId: str,
        gatherMessageId: str,
        renewal: tuple[asyncio.Event, asyncio.Task[None]] | None,
    ) -> None:
        """Stores a reply no pending call waits for in its keyed root, then acks.

        Boundary design section 11, "Reply path". The root is named by the
        job and the reply's master message id. `FulfillPromise` stores the
        reply; one refused `INVALID_ARGUMENT` (over the inline limit) becomes
        `FailPromise` with `KEYED_REPLY_TOO_LARGE_MARKER`. The delivery is acked
        only once that answered OK, `NOT_FOUND` (an unkeyed orphan, whose
        master id names no root) or `obsolete` (the root's deadline passed).
        Any other failure leaves it unacked, to be delivered again.
        """
        masterMessageId = delivery.master_message_context.message_id.strip()
        if not masterMessageId:
            logger.info(
                "substrate sync gather unknown trace_id=%s gather_message_id=%s has no master id; "
                "acking orphaned delivery",
                traceId or "<empty>",
                gatherMessageId or "<empty>",
            )
            await self._async_ackStoredReply(traceId=traceId, gatherMessageId=gatherMessageId, renewal=renewal)
            return
        try:
            reply = self._extractGatheredReply(delivery=delivery)
        except Exception as exc:
            logger.warning(
                "substrate sync gather unknown trace_id=%s gather_message_id=%s master_message_id=%s "
                "carries no reply to store (%s); acking orphaned delivery",
                traceId or "<empty>",
                gatherMessageId or "<empty>",
                masterMessageId,
                exc,
            )
            await self._async_ackStoredReply(traceId=traceId, gatherMessageId=gatherMessageId, renewal=renewal)
            return
        rootId = _keyedRootId(jobId=self._config.substrateJobId.strip(), masterMessageId=masterMessageId)
        storedOutcome = _KeyedOutcome(isError=False, data=_encodeKeyedReply(reply))
        answer = await self._async_completeKeyedRoot(
            rootId=rootId,
            outcome=storedOutcome,
            traceId=traceId,
            masterMessageId=masterMessageId,
        )
        if answer == "too_large":
            storedOutcome = _KeyedOutcome(isError=True, data=KEYED_REPLY_TOO_LARGE_MARKER)
            answer = await self._async_completeKeyedRoot(
                rootId=rootId,
                outcome=storedOutcome,
                traceId=traceId,
                masterMessageId=masterMessageId,
            )
        if answer == "accepted":
            self._resolveKeyedWaiters(masterMessageId=masterMessageId, outcome=storedOutcome)
        if answer == "not_found":
            logger.info(
                "substrate sync gather unknown trace_id=%s gather_message_id=%s master_message_id=%s "
                "names no keyed root; acking orphaned delivery",
                traceId or "<empty>",
                gatherMessageId or "<empty>",
                masterMessageId,
            )
        if answer in ("accepted", "replayed", "obsolete", "not_found"):
            await self._async_ackStoredReply(traceId=traceId, gatherMessageId=gatherMessageId, renewal=renewal)
            return
        logger.warning(
            "substrate sync gather reply not stored trace_id=%s gather_message_id=%s "
            "master_message_id=%s answer=%s; leaving it unacked for redelivery",
            traceId or "<empty>",
            gatherMessageId or "<empty>",
            masterMessageId,
            answer,
        )

    async def _async_completeKeyedRoot(
        self,
        *,
        rootId: str,
        outcome: _KeyedOutcome,
        traceId: str,
        masterMessageId: str,
    ) -> str:
        """Fulfils or fails the root at epoch 0; returns what the substrate answered.

        One of `accepted`, `replayed`, `obsolete`, `not_found`, `too_large`
        (`INVALID_ARGUMENT`), or `failed` for anything else, a transport
        failure after the client's own retries included.
        """
        operationName = "fail_promise" if outcome.isError else "fulfill_promise"
        stored = multi_queue_common_pb2.MultiQueuePromiseOutcome(inline_bytes=outcome.data)
        if outcome.isError:
            stored.error_kind = multi_queue_common_pb2.APPLICATION
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-{operationName.replace('_', '-')}-{uuid.uuid4()}"
        )
        if outcome.isError:
            request.fail_promise.CopyFrom(
                opnet_substrate_pb2.OpNetSubstrateFailPromiseRequest(
                    connection_id=self._config.producerHandle,
                    root_id=rootId,
                    index=0,
                    epoch=0,
                    error=stored,
                )
            )
        else:
            request.fulfill_promise.CopyFrom(
                opnet_substrate_pb2.OpNetSubstrateFulfillPromiseRequest(
                    connection_id=self._config.producerHandle,
                    root_id=rootId,
                    index=0,
                    epoch=0,
                    value=stored,
                )
            )
        try:
            response = await self._async_dataPlaneCallWithRedirects(
                request=request,
                operationName=operationName,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "substrate sync %s got no answer trace_id=%s master_message_id=%s root_id=%s error=%s",
                operationName,
                traceId or "<empty>",
                masterMessageId,
                rootId,
                exc,
            )
            return "failed"
        responseOutcome = response.WhichOneof("outcome")
        answer = "failed"
        detail = ""
        if responseOutcome == "promise":
            promise = response.promise
            if promise.obsolete:
                answer = "obsolete"
            elif promise.accepted:
                answer = "accepted"
            elif promise.replayed:
                answer = "replayed"
        elif responseOutcome == "result":
            detail = response.result.message
            if response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND:
                answer = "not_found"
            elif response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT:
                answer = "too_large"
            else:
                detail = f"code={response.result.code} message={response.result.message}"
        logger.info(
            "substrate sync %s answered %s trace_id=%s master_message_id=%s root_id=%s detail=%s",
            operationName,
            answer,
            traceId or "<empty>",
            masterMessageId,
            rootId,
            detail or "<none>",
        )
        return answer

    async def _async_ackStoredReply(
        self,
        *,
        traceId: str,
        gatherMessageId: str,
        renewal: tuple[asyncio.Event, asyncio.Task[None]] | None,
    ) -> None:
        # The delivery's renewal stops before its ack, so no extend races it.
        await self._async_stopGatherRenewal(renewal)
        try:
            await self._async_ackMessage(messageId=gatherMessageId)
        except Exception:
            logger.exception(
                "substrate sync ack failed for unmatched gather delivery "
                "trace_id=%s gather_message_id=%s",
                traceId or "<empty>",
                gatherMessageId or "<empty>",
            )

    @staticmethod
    def _extractResponseReply(rawPayload: bytes) -> SyncReply:
        # `ParseFromString` raises `DecodeError` on bytes that are not the
        # message, rather than returning false: each shape is tried in turn.
        opnetMessage = opnet_types_pb2.OpNetMessage()
        try:
            parsedOpNetMessage = opnetMessage.ParseFromString(rawPayload)
        except DecodeError:
            parsedOpNetMessage = False
        if (
            parsedOpNetMessage
            and opnetMessage.HasField("payload_type")
            and opnetMessage.payload_type.type_url
        ):
            return SyncReply(
                payload=opnetMessage.payload,
                payloadTypeUrl=opnetMessage.payload_type.type_url,
                payloadSerializationFormat=int(opnetMessage.payload_type.serialization_format),
            )
        wrapped = any_pb2.Any()
        try:
            parsedAny = wrapped.ParseFromString(rawPayload)
        except DecodeError:
            parsedAny = False
        if parsedAny:
            return SyncReply(
                payload=wrapped.value,
                payloadTypeUrl=wrapped.type_url,
                payloadSerializationFormat=int(opnet_types_pb2.OpNetPayloadType.PROTO),
            )
        return SyncReply(
            payload=rawPayload,
            payloadTypeUrl="",
            payloadSerializationFormat=int(
                opnet_types_pb2.OpNetPayloadType.SERIALIZATION_FORMAT_UNSPECIFIED
            ),
        )

    @staticmethod
    def _subportNameFromGathererSubportRef(*, gathererSubportRef: str) -> str:
        parts = [part for part in gathererSubportRef.strip().split("/") if part]
        if len(parts) < 3:
            raise RuntimeError(
                "sync gatherer bridge ref must have format <job_id>/<gatherer_id>/<subport_name>: "
                f"{gathererSubportRef}"
            )
        return parts[-1]

    @staticmethod
    def _traceIdFromGatherDelivery(
        *,
        delivery: opnet_substrate_pb2.OpNetSubstrateGatherDelivery,
    ) -> str:
        masterTraceId = delivery.master_message_context.trace_id.strip()
        if masterTraceId:
            return masterTraceId
        for subportMessage in delivery.subport_messages:
            childTraceId = subportMessage.message.trace_id.strip()
            if childTraceId:
                return childTraceId
        return ""

    @classmethod
    def _extractGatheredReply(
        cls,
        *,
        delivery: opnet_substrate_pb2.OpNetSubstrateGatherDelivery,
    ) -> SyncReply:
        if not delivery.subport_messages:
            raise RuntimeError(
                "gather delivery completed without gathered subport messages"
            )
        return cls._extractResponseReply(delivery.subport_messages[0].message.payload)

    async def _async_scatter(
        self,
        *,
        childQueueMessage: queue_common_pb2.QueueMessage,
        masterContextMessage: queue_common_pb2.QueueMessage,
        subportName: str,
        timeoutMillisOverride: int,
        deadlineTsUnixMs: int,
    ) -> None:
        request = self._buildScatterRequest(
            childQueueMessage=childQueueMessage,
            masterContextMessage=masterContextMessage,
            subportName=subportName,
            timeoutMillisOverride=timeoutMillisOverride,
        )
        response = await self._async_dataPlaneCallWithRedirects(
            request=request,
            operationName="scatter",
            duplicateConfirmsCommit=True,
            deadlineTsUnixMs=deadlineTsUnixMs,
        )
        result = response.result
        if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS:
            # Scatter receipts are keyed by the exact framework-generated master
            # message ID. A receipt therefore confirms that this logical scatter
            # committed, even if the transport layer did not retain evidence of
            # which earlier attempt became ambiguous.
            logger.info(
                "substrate sync scatter receipt confirms commit trace_id=%s "
                "master_message_id=%s detail=%s",
                childQueueMessage.trace_id,
                masterContextMessage.message_id,
                result.message or "<none>",
            )
            return
        if result.code != opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
            raise RuntimeError(
                "scatter failed "
                f"code={result.code} message={result.message} leader_target={result.leader_target}"
            )
        logger.info(
            "substrate sync scatter success trace_id=%s message_id=%s",
            childQueueMessage.trace_id,
            childQueueMessage.message_id,
        )

    def _buildScatterRequest(
        self,
        *,
        childQueueMessage: queue_common_pb2.QueueMessage,
        masterContextMessage: queue_common_pb2.QueueMessage,
        subportName: str,
        timeoutMillisOverride: int,
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest:
        return opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-scatter-{uuid.uuid4()}",
            scatter=opnet_substrate_pb2.OpNetSubstrateScatterRequest(
                connection_id=self._config.producerHandle,
                subport_messages=[
                    opnet_substrate_pb2.OpNetSubstrateScatterSubportMessage(
                        subport_name=subportName,
                        message=childQueueMessage,
                    )
                ],
                master_message_context=masterContextMessage,
                timeout_millis_override=timeoutMillisOverride,
            ),
        )

    async def _async_gatherOnce(self) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse | None:
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-gather-{uuid.uuid4()}",
            gather=opnet_substrate_pb2.OpNetSubstrateGatherRequest(
                connection_id=self._config.returnConsumerHandle,
            ),
        )
        try:
            response = await self._async_dataPlaneCallWithRedirects(
                request=request,
                operationName="gather",
                stopOnAmbiguousAttempt=True,
            )
        except Exception as exc:
            if self._isAmbiguousTransportException(exc):
                # The replica may have handed a delivery out and lost its
                # answer with the stream; nothing would release it before its
                # lease. Release the consumer before the next gather.
                logger.info(
                    "substrate sync gather lost after send; releasing the return consumer "
                    "before the next gather consumer=%s error=%s",
                    secretFingerprint(self._config.returnConsumerHandle),
                    exc,
                )
                self._gatherReleasePending = True
                return None
            if self._isRetryableTransportException(exc):
                logger.debug("substrate sync gather transient transport failure error=%s", exc)
                return None
            raise
        outcome = response.WhichOneof("outcome")
        if outcome == "gather_delivery":
            return response
        if outcome == "result":
            result = response.result
            if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND:
                return None
            raise RuntimeError(
                "gather failed "
                f"code={result.code} message={result.message} leader_target={result.leader_target}"
            )
        if outcome == "redirect":
            raise RuntimeError("gather returned redirect outcome after redirect resolution")
        if outcome == "hello":
            raise RuntimeError("gather returned unexpected hello outcome")
        raise RuntimeError("gather returned response with unset outcome")

    async def _async_releaseLostGathers(self) -> None:
        """Release the return consumer (`nack_all`) after a gather was lost.

        Only while no client in this process has a gather in flight or a
        delivery unacked on the consumer: `nack_all` returns every delivery
        the substrate holds for it, a held one too, which would then be handed
        out twice. Otherwise the release waits for a later turn of the worker;
        the lost delivery waits for it, or at worst for its lease. A failed
        release is retried the same way.

        A `nack_all` attempt that fails after its send (a timeout, a lost
        stream) may still be queued on the replica when this returns and the
        worker gathers again. It cannot release a delivery that later gather
        is handed, because it is proposed first:
        - the replica takes requests off one FIFO queue (its request executor)
          and `nack_all` proposes at once (`nackAllWithOutcome` goes straight
          to `_submitCommand`, with no wait a gather does not share), while
          the next gather leaves this client only after the failed attempt's
          retry backoff, on a new stream;
        - a gather the replica redirects reaches the leader later still, and
          entries a deposed leader proposed precede every entry of the new
          term, so a late `nack_all` on an old leader is applied before, or
          never.
        What this leaves is a thread of the replica's multi-threaded executor
        stalling between taking the `nack_all` off the queue and proposing it
        for longer than the backoff and a new stream's open; the gate here
        does not cover that. Across processes the gate relies on one process
        per return consumer (`sync_adapter.py`).
        """

        consumerHandle = self._config.returnConsumerHandle
        if not _RETURN_CONSUMER_ACTIVITY.tryBeginRelease(consumerHandle):
            logger.info(
                "substrate sync gather release deferred: the return consumer is held "
                "consumer=%s active=%d",
                secretFingerprint(consumerHandle),
                _RETURN_CONSUMER_ACTIVITY.activeCount(consumerHandle),
            )
            return
        try:
            request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id=f"sync-nack-all-{uuid.uuid4()}",
                nack_all=opnet_substrate_pb2.OpNetSubstrateNackAllRequest(
                    connection_id=consumerHandle,
                ),
            )
            try:
                response = await self._async_dataPlaneCallWithRedirects(
                    request=request,
                    operationName="nack_all",
                )
            except Exception as exc:  # noqa: BLE001 - retried before the next gather
                logger.warning(
                    "substrate sync gather release failed consumer=%s error=%s",
                    secretFingerprint(consumerHandle),
                    exc,
                )
                return
            result = response.result
            if result.code != opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
                # A refusal (for example an unknown connection) would repeat on
                # every try; the lease still releases the delivery.
                logger.warning(
                    "substrate sync gather release refused consumer=%s code=%s message=%s",
                    secretFingerprint(consumerHandle),
                    result.code,
                    result.message,
                )
            else:
                logger.info(
                    "substrate sync released the return consumer after a lost gather consumer=%s",
                    secretFingerprint(consumerHandle),
                )
            self._gatherReleasePending = False
        finally:
            _RETURN_CONSUMER_ACTIVITY.endRelease(consumerHandle)

    async def _async_ackMessage(self, *, messageId: str) -> None:
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-ack-{uuid.uuid4()}",
            ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                connection_id=self._config.returnConsumerHandle,
                message_id=messageId,
            ),
        )
        response = await self._async_dataPlaneCallWithRedirects(
            request=request,
            operationName="ack",
        )
        result = response.result
        if result.code != opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
            raise RuntimeError(
                "ack failed "
                f"code={result.code} message={result.message} leader_target={result.leader_target}"
            )

    async def _async_nackMessage(self, *, messageId: str) -> None:
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=f"sync-nack-{uuid.uuid4()}",
            nack=opnet_substrate_pb2.OpNetSubstrateNackRequest(
                connection_id=self._config.returnConsumerHandle,
                message_id=messageId,
            ),
        )
        response = await self._async_dataPlaneCallWithRedirects(
            request=request,
            operationName="nack",
        )
        result = response.result
        if result.code != opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
            raise RuntimeError(
                "nack failed "
                f"code={result.code} message={result.message} leader_target={result.leader_target}"
            )

    async def _async_dataPlaneCallWithRedirects(
        self,
        *,
        request: opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest,
        operationName: str,
        duplicateConfirmsCommit: bool = False,
        deadlineTsUnixMs: int = 0,
        stopOnAmbiguousAttempt: bool = False,
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse:
        """Drive one data-plane request through redirects and retries.

        The same request object is reused for every attempt, so the request ID and
        every message ID inside it are identical on every hop. That stability is
        what makes duplicate confirmation meaningful.

        Args:
            request: Request to send; reused verbatim across all attempts.
            operationName: Operation label used for logging and timeouts.
            duplicateConfirmsCommit: Set for operations whose identity makes a
                duplicate meaningful (enqueue and scatter). When set, an
                `ALREADY_EXISTS` result that arrives *after* an attempt failed
                post-send is treated as confirmation that the attempt committed,
                and is reported as OK. An `ALREADY_EXISTS` with no preceding
                ambiguous attempt stays visible to the caller, because that is a
                real collision on an ID the caller chose.
            deadlineTsUnixMs: Optional owning-call deadline. Every transport
                attempt and retry delay is bounded by its remaining budget.
            stopOnAmbiguousAttempt: Raise the first attempt failure after the
                request reached the wire instead of retrying it. A gather sets
                it: the replica may have handed a delivery out, and the caller
                releases the consumer before it gathers again.
        """

        lastError: Exception | None = None
        sawAmbiguousAttempt = False
        visitedTargets: set[str] = set()
        # Targets that failed in transport during this call, and targets that
        # redirected this call back to one of them. A replica still replaying
        # after a leader change can name the dead leader; following it would
        # spend the call's budget on a target that just failed.
        transportFailedTargets: set[str] = set()
        redirectedToFailedTargets: set[str] = set()
        candidateOffset = 0
        lastPreferredTarget = ""
        # A redirect's target, tried by the next hop even while it cools down:
        # the redirect logic below has already decided to follow it.
        followTarget = ""
        for hop in range(self._config.maxRedirectHops):
            remainingDeadlineMs = self._remainingDeadlineMs(
                deadlineTsUnixMs=deadlineTsUnixMs
            )
            if remainingDeadlineMs == 0:
                lastError = lastError or TimeoutError(
                    f"{operationName} deadline exhausted request_id={request.request_id}"
                )
                break
            orderedTargets = self._orderedTargetsForAttempt()
            if orderedTargets[0] != lastPreferredTarget:
                candidateOffset = 0
                lastPreferredTarget = orderedTargets[0]
            if followTarget:
                target = followTarget
                followTarget = ""
            else:
                target = orderedTargets[candidateOffset % len(orderedTargets)]
            fullAttemptRpcTimeoutMs = self._perAttemptRpcTimeoutMs(
                operationName=operationName
            )
            perAttemptRpcTimeoutMs = fullAttemptRpcTimeoutMs
            if remainingDeadlineMs is not None:
                perAttemptRpcTimeoutMs = min(
                    perAttemptRpcTimeoutMs,
                    remainingDeadlineMs,
                )
            logger.debug(
                "substrate sync %s attempt begin hop=%d target=%s request_id=%s timeout_ms=%d",
                operationName,
                hop,
                target,
                request.request_id,
                perAttemptRpcTimeoutMs,
            )
            try:
                response = await self._async_dataPlaneCallOnce(
                    target=target,
                    request=request,
                    rpcTimeoutMs=perAttemptRpcTimeoutMs,
                )
                logger.debug(
                    "substrate sync %s attempt response hop=%d target=%s request_id=%s outcome=%s",
                    operationName,
                    hop,
                    target,
                    request.request_id,
                    response.WhichOneof("outcome"),
                )
            except Exception as exc:
                lastError = exc
                if self._isRetryableSessionHandoffException(exc):
                    logger.debug(
                        "substrate sync %s session handoff hop=%d target=%s timeout_ms=%d reason=%s",
                        operationName,
                        hop,
                        target,
                        perAttemptRpcTimeoutMs,
                        exc,
                    )
                else:
                    logger.warning(
                        "substrate sync %s transport failure hop=%d target=%s timeout_ms=%d error=%s",
                        operationName,
                        hop,
                        target,
                        perAttemptRpcTimeoutMs,
                        exc,
                    )
                if self._isAmbiguousTransportException(exc):
                    # The request reached the wire before this failed, so the
                    # server may have applied it. Remember that for as long as
                    # this call keeps retrying.
                    sawAmbiguousAttempt = True
                    if duplicateConfirmsCommit:
                        logger.info(
                            "substrate sync %s attempt outcome unknown hop=%d target=%s request_id=%s; "
                            "a later ALREADY_EXISTS will be read as commit confirmation",
                            operationName,
                            hop,
                            target,
                            request.request_id,
                        )
                    else:
                        logger.info(
                            "substrate sync %s attempt outcome unknown hop=%d target=%s request_id=%s",
                            operationName,
                            hop,
                            target,
                            request.request_id,
                        )
                if self._isRetryableTransportException(exc):
                    transportFailedTargets.add(target)
                    if self._isRetryableSessionHandoffException(exc):
                        # The session was recycled or replaced under the
                        # request, not refused by the target.
                        candidateOffset += 1
                    elif self._isTimeoutCutShortByCallerDeadline(
                        error=exc,
                        rpcTimeoutMs=perAttemptRpcTimeoutMs,
                        fullAttemptRpcTimeoutMs=fullAttemptRpcTimeoutMs,
                    ):
                        # The attempt ran out of the caller's deadline, not
                        # of its own: that says nothing about the target, so
                        # the client's routing (cool-down, hint) stays.
                        logger.info(
                            "substrate sync %s timeout cut short by the call's deadline "
                            "hop=%d target=%s timeout_ms=%d own_timeout_ms=%d; no cool-down",
                            operationName,
                            hop,
                            target,
                            perAttemptRpcTimeoutMs,
                            fullAttemptRpcTimeoutMs,
                        )
                        candidateOffset += 1
                    else:
                        # Every call of this client now tries the target
                        # last, and the next attempt starts at the first
                        # target that has not just failed.
                        self._noteTargetFailed(target=target)
                        candidateOffset = 0
                        lastPreferredTarget = ""
                    if stopOnAmbiguousAttempt and self._isAmbiguousTransportException(exc):
                        raise
                    if not await self._async_waitForRetry(
                        hop=hop,
                        deadlineTsUnixMs=deadlineTsUnixMs,
                    ):
                        break
                    continue
                if sawAmbiguousAttempt:
                    # An earlier attempt reached the wire and was never resolved,
                    # so this non-retryable failure (for example the client
                    # closing under a sent request) does not make the outcome
                    # known.
                    raise OutcomeUnknownError(
                        f"{operationName} outcome unknown after a non-retryable failure "
                        f"request_id={request.request_id}: {exc}"
                    ) from exc
                raise RuntimeError(
                    f"{operationName} non-retryable transport failure target={target}: {exc}"
                ) from exc

            self._noteTargetAnswered(target=target)
            redirectedTarget = self._redirectTargetFromResponse(response=response)
            if redirectedTarget:
                logger.debug(
                    "substrate sync %s redirect hop=%d from=%s to=%s request_id=%s",
                    operationName,
                    hop,
                    target,
                    redirectedTarget,
                    request.request_id,
                )
                if redirectedTarget == target:
                    logger.warning(
                        "substrate sync %s self-redirect hop=%d target=%s request_id=%s; rotating to alternate target",
                        operationName,
                        hop,
                        target,
                        request.request_id,
                    )
                    visitedTargets.add(target)
                    self._rotateLeaderHintAwayFromTarget(currentTarget=target)
                    candidateOffset += 1
                    if not await self._async_waitForRetry(
                        hop=hop,
                        deadlineTsUnixMs=deadlineTsUnixMs,
                    ):
                        lastError = TimeoutError(
                            f"{operationName} deadline exhausted "
                            f"request_id={request.request_id}"
                        )
                        break
                    continue
                if (
                    redirectedTarget in transportFailedTargets
                    or self._isCoolingDown(target=redirectedTarget)
                ):
                    redirectedToFailedTargets.add(target)
                    alternateTarget = self._firstTargetNotIn(
                        excludedTargets=(
                            transportFailedTargets
                            | redirectedToFailedTargets
                            | {redirectedTarget}
                        ),
                    )
                    if alternateTarget:
                        logger.info(
                            "substrate sync %s redirect to failed target not followed "
                            "hop=%d from=%s to=%s request_id=%s; trying %s first",
                            operationName,
                            hop,
                            target,
                            redirectedTarget,
                            request.request_id,
                            alternateTarget,
                        )
                        visitedTargets.add(target)
                        self.setLeaderHint(alternateTarget)
                        candidateOffset = 0
                        # Back off like any other retry: replicas still
                        # converging on a leader can keep pointing at the dead
                        # one, and an unbounded hop rate would spend the whole
                        # budget before they agree.
                        if not await self._async_waitForRetry(
                            hop=hop,
                            deadlineTsUnixMs=deadlineTsUnixMs,
                        ):
                            lastError = TimeoutError(
                                f"{operationName} deadline exhausted "
                                f"request_id={request.request_id}"
                            )
                            break
                        continue
                    # Every other target failed or pointed back here as well,
                    # so the failed target may be the leader after all.
                    redirectedToFailedTargets.clear()
                if redirectedTarget in visitedTargets:
                    # During an election, reachable followers can briefly point
                    # at one another as their leader views converge. This is a
                    # transient topology cycle, not a terminal request error.
                    logger.warning(
                        "substrate sync %s transient redirect cycle hop=%d "
                        "from=%s to=%s request_id=%s; retrying",
                        operationName,
                        hop,
                        target,
                        redirectedTarget,
                        request.request_id,
                    )
                    visitedTargets.clear()
                    self.setLeaderHint(redirectedTarget)
                    followTarget = redirectedTarget
                    candidateOffset = 0
                    if not await self._async_waitForRetry(
                        hop=hop,
                        deadlineTsUnixMs=deadlineTsUnixMs,
                    ):
                        lastError = TimeoutError(
                            f"{operationName} deadline exhausted "
                            f"request_id={request.request_id}"
                        )
                        break
                    continue
                visitedTargets.add(target)
                self.setLeaderHint(redirectedTarget)
                followTarget = redirectedTarget
                candidateOffset = 0
                continue
            outcome = response.WhichOneof("outcome")
            if (
                duplicateConfirmsCommit
                and sawAmbiguousAttempt
                and outcome == "result"
                and response.result.code
                == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS
            ):
                # An earlier attempt of this exact request failed after reaching
                # the wire; the server now says the identity already exists.
                # That is the response to that earlier attempt, arriving late.
                # The caller's request did commit, so complete it successfully
                # rather than surfacing a duplicate it did not cause.
                logger.info(
                    "substrate sync %s duplicate confirms earlier commit hop=%d target=%s "
                    "request_id=%s detail=%s",
                    operationName,
                    hop,
                    target,
                    request.request_id,
                    response.result.message or "<none>",
                )
                confirmedResponse = opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse()
                confirmedResponse.CopyFrom(response)
                confirmedResponse.result.code = (
                    opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                )
                self._noteAnsweringTarget(target=target)
                return confirmedResponse
            if (
                outcome == "result" and
                response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE
            ):
                logger.warning(
                    "substrate sync %s retrying transient unavailable result hop=%d target=%s message=%s",
                    operationName,
                    hop,
                    target,
                    response.result.message,
                )
                # The substrate refused the call without running it (a leader
                # election, or the mutation fence: substrate design section 14.1),
                # so a run that spends its budget here ends as the retryable
                # transport error rather than an unresolved redirect.
                lastError = _RetryableTransportError(
                    f"{operationName} unavailable result hop={hop} target={target}: "
                    f"{response.result.message}"
                )
                candidateOffset += 1
                if not await self._async_waitForRetry(
                    hop=hop,
                    deadlineTsUnixMs=deadlineTsUnixMs,
                ):
                    lastError = TimeoutError(
                        f"{operationName} deadline exhausted "
                        f"request_id={request.request_id}"
                    )
                    break
                continue
            self._noteAnsweringTarget(target=target)
            return response

        if lastError is not None:
            if sawAmbiguousAttempt:
                # Budget exhausted with at least one attempt whose outcome was
                # never resolved, and no OK or duplicate confirmation since. The
                # request may or may not have committed, and saying so is more
                # useful than implying it failed.
                raise OutcomeUnknownError(
                    f"{operationName} outcome unknown after "
                    f"{self._config.maxRedirectHops} attempts request_id={request.request_id}: "
                    f"{lastError}"
                ) from lastError
            if self._isRetryableTransportException(lastError):
                if isinstance(lastError, TimeoutError):
                    raise lastError
                raise _RetryableTransportError(
                    f"{operationName} failed after {self._config.maxRedirectHops} attempts: {lastError}"
                ) from lastError
            raise RuntimeError(
                f"{operationName} failed after {self._config.maxRedirectHops} attempts: {lastError}"
            ) from lastError
        raise RuntimeError(
            f"{operationName} failed after {self._config.maxRedirectHops} attempts "
            "with unresolved redirect"
        )

    @staticmethod
    def _remainingDeadlineMs(*, deadlineTsUnixMs: int) -> int | None:
        if deadlineTsUnixMs <= 0:
            return None
        return max(deadlineTsUnixMs - int(time.time() * 1000), 0)

    async def _async_waitForRetry(
        self,
        *,
        hop: int,
        deadlineTsUnixMs: int,
    ) -> bool:
        delaySeconds = self._retryBackoffSeconds(hop)
        remainingDeadlineMs = self._remainingDeadlineMs(
            deadlineTsUnixMs=deadlineTsUnixMs
        )
        if remainingDeadlineMs is not None:
            if remainingDeadlineMs <= 0:
                return False
            delaySeconds = min(delaySeconds, remainingDeadlineMs / 1000.0)
        await asyncio.sleep(delaySeconds)
        remainingDeadlineMs = self._remainingDeadlineMs(
            deadlineTsUnixMs=deadlineTsUnixMs
        )
        return remainingDeadlineMs is None or remainingDeadlineMs > 0

    async def _async_closeSession(self, *, reason: str) -> None:
        async with self._sessionLock:
            session = self._dataPlaneSession
            self._dataPlaneSession = None
        if session is not None:
            await session.async_close(reason=reason)

    async def _async_getOrCreateSession(self, *, target: str) -> _DataPlaneStreamSession:
        async with self._sessionLock:
            existing = self._dataPlaneSession
            if (
                existing is not None
                and existing.target == target
                and not existing.isClosed()
            ):
                return existing
            oldSession = self._dataPlaneSession
            self._dataPlaneSession = None
            # Keep replacement serialized under the generation lock. Previously
            # concurrent target switches could each observe no active session,
            # install different replacements, and leave requests attached to an
            # untracked generation.
            if oldSession is not None:
                await oldSession.async_close(reason=f"target switch to {target}")

            sessionFactory = self._sessionFactory or _DataPlaneStreamSession
            newSession = sessionFactory(
                target=target,
                caCertPath=self._config.caCertPath,
                closeTimeoutSeconds=self._config.streamCloseTimeoutSeconds,
                inFlightStallRecycleSeconds=self._config.inFlightStallRecycleSeconds,
                idleRecycleSeconds=self._config.idleRecycleSeconds,
                connectDeadlineSeconds=self._config.reconnectAttemptDeadlineMs / 1000.0,
                openLatencyRecorder=self._openLatencyRecorder,
            )
            if self._closed:
                await newSession.async_close(reason="client closed before session install")
                raise RuntimeError("OpNetSubstrateSyncClient is closed")
            self._dataPlaneSession = newSession
            return newSession

    async def _async_dataPlaneCallOnce(
        self,
        *,
        target: str,
        request: opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest,
        rpcTimeoutMs: int,
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse:
        requestStart = time.monotonic()
        self._openLatencyRecorder.maybeFlush()
        canonicalReachableAddress = self._canonicalizeTarget(target=target) or target
        session = await self._async_getOrCreateSession(target=target)
        response = await session.async_request(
            request=request,
            rpcTimeoutMs=rpcTimeoutMs,
            canonicalReachableAddress=canonicalReachableAddress,
        )
        elapsedMs = int((time.monotonic() - requestStart) * 1000.0)
        logger.debug(
            "substrate sync stream request response target=%s request_id=%s outcome=%s elapsed_ms=%d",
            target,
            request.request_id,
            response.WhichOneof("outcome"),
            elapsedMs,
        )
        return response
