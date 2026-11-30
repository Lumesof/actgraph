"""Operator base utilities for binding event handlers."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import contextvars
import hashlib
import inspect
import logging
import math
import os
import random
import re
import socket
import time
import traceback
import types
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterator, Mapping, Optional

from google.protobuf import message_factory, symbol_database, text_format
from google.protobuf.any_pb2 import Any as AnyMessage
from google.protobuf.message import Message
from grpclib import exceptions as grpclib_exceptions
from grpclib.client import Channel, Stream
from grpclib.const import Status as GrpcStatus
from google.rpc import status_pb2

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.grpc_tls import buildChannelForTarget
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.operator import operator_grpc, operator_pb2
from lumecode.actgraph.runtime.v1.operator.kv_store import KvStore
from lumecode.actgraph.runtime.v1.operator.sidecar_codes import SIDECAR_TRANSPORT_CODES
from lumecode.actgraph.runtime.v1.operator.lease_keeper import (
    DEFAULT_DELIVERY_LEASE_MS,
    DeliveryLeaseKeeper,
    LeaseClock,
    ShortDeadlineWarner,
    SystemLeaseClock,
    currentDeliveryDeadlinePassed,
)
from lumecode.actgraph.runtime.v1.operator.operator_relay import (
    OperatorDownstream,
    OperatorRelay,
    OperatorUpstream,
)
from lumecode.actgraph.runtime.v1.operator import promise as promise_api
from lumecode.actgraph.runtime.v1.operator.promise import (
    CallDeadlockError,
    Future,
    Promise,
    PromiseCallResult,
    PromiseError,
    PromiseErrorKind,
    PromiseFailedError,
    PromiseQuotaError,
    PromiseValue,
    RegisteredTask,
    StalePromiseError,
    TaskCall,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import (
    MessageContext,
    OpNetPayloadType,
    Result,
)

LOG = logging.getLogger(__name__)


def _resolveDeliveryLeaseMs() -> int:
    """The delivery lease from `LUMEFLOW_OPERATOR_DELIVERY_LEASE_MS`, or the substrate's default.

    A value that is not a positive integer stops the operator: renewing on a
    guessed lease could let every held delivery expire while it runs.
    """

    raw = os.environ.get(OPERATOR_DELIVERY_LEASE_MS_ENV, "").strip()
    if not raw:
        return DEFAULT_DELIVERY_LEASE_MS
    try:
        leaseMs = int(raw)
    except ValueError:
        leaseMs = 0
    if leaseMs <= 0:
        raise ValueError(f"{OPERATOR_DELIVERY_LEASE_MS_ENV}={raw!r} must be a positive integer of milliseconds")
    return leaseMs

_OPERATOR_CONNECT_MAX_ATTEMPTS_ENV = "LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS"
_OPERATOR_CONNECT_BACKOFF_MS_ENV = "LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS"
_DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS = 60
_DEFAULT_OPERATOR_CONNECT_BACKOFF_MS = 500
_OPERATOR_CONNECT_ATTEMPT_TIMEOUT_SECONDS = 5.0
_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS_ENV = "LUMEFLOW_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS"
_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS_ENV = "LUMEFLOW_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS"
_DEFAULT_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS = 100
_DEFAULT_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS = 5_000
# Each AwaitFuture read asks the sidecar to wait at most this long; the
# operator repeats the read until the caller's own timeout (Promise state
# design section 7).
_PROMISE_AWAIT_SLICE_MILLIS = 1000
# How long an AwaitFuture read waits before it reads again after a slice that
# ran past its deadline, and the first wait after a transport failure of the
# read; consecutive transport failures double it up to the max.
_PROMISE_AWAIT_RETRY_BACKOFF_SECONDS = 0.2
_PROMISE_AWAIT_RETRY_MAX_BACKOFF_SECONDS = 2.0
# The largest `deadline_unix_micros` the wire can carry.
_INT64_MAX = 2**63 - 1
_PROMISE_TERMINAL_NODE_STATES = frozenset(
    {
        multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE,
        multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR,
        multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED,
    }
)
_PROMISE_TASK_SCOPE_MESSAGE = "a task may only fulfill or fail its own Promise"
# The substrate's redelivery lease (`--pending-ack-max-duration-millis`), in ms.
# Flow Server sets it on every operator it launches from the cluster's runtime
# ConfigMap; the SDK renews every held delivery every lease/3 (lease_keeper.py).
OPERATOR_DELIVERY_LEASE_MS_ENV = "LUMEFLOW_OPERATOR_DELIVERY_LEASE_MS"
_OPERATOR_EMIT_READY_WAIT_MS_ENV = "LUMEFLOW_OPERATOR_EMIT_READY_WAIT_MS"
_DEFAULT_OPERATOR_EMIT_READY_WAIT_MS = 5_000
# PromiseArena::kMaxExplicitKeyBytes: the longest key a keyed CreatePromise accepts.
_PROMISE_EXPLICIT_KEY_MAX_BYTES = 512
_OPERATOR_PORTS_ATTR = "__lumesof_operator_ports__"
_OPERATOR_PORTS_SCHEMA_VERSION = 1
_OPERATOR_PORTS_REQUIRED_KEYS = frozenset({"ingress", "egress"})
_OPERATOR_PORTS_OPTIONAL_KEYS = frozenset({"scatter", "gather", "call", "service", "kv"})
_OPERATOR_PORTS_ALLOWED_KEYS = _OPERATOR_PORTS_REQUIRED_KEYS | _OPERATOR_PORTS_OPTIONAL_KEYS
_OPERATOR_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "serialization_format", "type_url"})
_SCATTER_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "egress"})
_GATHER_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "ingress"})
# Dataflow model §7.1: a CALL or SERVICE port is `{name, request, response}`,
# each of `request` and `response` being `{serialization_format, type_url}`.
_CALL_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "request", "response"})
# A `call` entry (not a `service` one) may also carry a `description` string.
_CALL_PORT_SPEC_OPTIONAL_KEYS = frozenset({"description"})
_CALL_PAYLOAD_SPEC_REQUIRED_KEYS = frozenset({"serialization_format", "type_url"})
# Dataflow model §6.1 (declared KV stores): a KV name, as the substrate's AttachKv
# accepts it.
_KV_STORE_NAME_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,128}")
# Versioned domain separator for deterministic output slot derivation. Golden
# vectors pin this string permanently: a future output identity model takes a new
# domain rather than redefining this one.
_OUTPUT_SLOT_DOMAIN = "lumeflow.output_slot.v1"
_GOOGLE_RPC_CODE_ALREADY_EXISTS = 6
_GOOGLE_RPC_CODE_DEADLINE_EXCEEDED = 4
_SERIALIZATION_FORMAT_PROTO = int(OpNetPayloadType.PROTO)
_SERIALIZATION_FORMAT_NAME_BY_VALUE = {
    _SERIALIZATION_FORMAT_PROTO: "PROTO",
}
# --- Operator process log identity ------------------------------------------
# The `service.name` prefix every operator process stamps on its own records.
# Compound, in the shape the C++ sidecar already uses for the other container of
# the same Pod (`braft-opnet-sidecar.<operator>`): the prefix says what kind of
# process wrote the line, the suffix says which operator it was running. A bare
# class name -- `Sorter`, `Main` -- would collide with unrelated services in a
# log sink that collects the whole cluster.
_OPERATOR_SERVICE_NAME_PREFIX = "lumeflow-operator"

try:  # Prefer the explicitly named OperatorSidecarStub when available.
    OperatorSidecarStubType = operator_grpc.OperatorSidecarStub
except AttributeError:  # pragma: no cover - fallback for generated name
    OperatorSidecarStubType = operator_grpc.OperatorStub  # type: ignore[attr-defined]


def _resolveOperatorServiceName(operatorClassName: str) -> str:
    """The `service.name` one operator process stamps on every JSON log record.

    Derived from the operator class rather than injected as environment. Two
    reasons, and the usual one about customer-supplied images reading no
    variable is *not* among them -- this function reads
    `LUMESOF_OTEL_SERVICE_NAME` a few lines down, and it ships in the wheel, so
    an injected value would be read.

    The first is that injecting it would silently outrank an author who set the
    variable themselves: the override below cannot tell a value the deployment
    put there from one the operator's own image did, so the launch path would
    quietly win every such conflict.

    The second is that the DAG operator name already reaches the log agent for
    this container, as the Pod's `lumeflow-operator-name` label, so a second
    copy in `service.name` buys nothing a query cannot already reach. What the
    class name adds is the half the label cannot: the identity the process
    holds itself, on every launch path, so the field is present for a
    `bazel run` and a local test as well as for a Pod.

    `LUMESOF_OTEL_SERVICE_NAME` still wins when it is set. That is the variable
    the sidecar container already reads for the same field, so a deployment that
    wants the two halves of one Pod to report the same `service.name` has a way
    to say so without a new name entering the operator image's contract.
    """
    configuredServiceName = os.environ.get(
        lumesof_logging.LUMESOF_OTEL_SERVICE_NAME_ENV, ""
    ).strip()
    if configuredServiceName:
        return configuredServiceName
    normalizedClassName = (operatorClassName or "").strip()
    if not normalizedClassName:
        return _OPERATOR_SERVICE_NAME_PREFIX
    return f"{_OPERATOR_SERVICE_NAME_PREFIX}.{normalizedClassName}"


def _resolveOperatorServiceInstanceId(serviceName: str) -> str:
    """The `service.instance.id` distinguishing one operator process from its peers.

    The platform services use `<service>:<pid>`, which works because they run one
    process per host-like environment and their pids differ. An operator runs as
    pid 1 in its own Pod, so a pid alone names every replica identically. The
    hostname is what separates them: inside a Pod it *is* the Pod name, the same
    value the log agent reports as the resource's `pod_name`, so the field joins
    against the rest of the record instead of standing on its own. The pid is
    kept after it for the local case, where several operators share one machine's
    hostname.
    """
    try:
        instanceHost = socket.gethostname().strip()
    except OSError:  # pragma: no cover - gethostname does not fail in practice
        instanceHost = ""
    if instanceHost:
        return f"{serviceName}:{instanceHost}:{os.getpid()}"
    return f"{serviceName}:{os.getpid()}"


def _deterministicOutputMessageId(
    *,
    idempotency_root: str,
    output_port: str,
    emission_sequence: int,
) -> str:
    """Derive the deterministic output slot ID for one framework-generated output.

    The slot is a function of the versioned domain, the invocation's idempotency
    root (its input message ID), the output port name, and the invocation-local
    emission sequence on that port. Replaying the same invocation with the same
    output call ordering therefore reproduces the same IDs, which is what lets
    OpNet recognize a replayed output as a duplicate instead of delivering it
    twice.

    Fields are length-delimited rather than concatenated so no combination of
    field values can be reinterpreted as a different combination. Golden vectors
    in the test suite pin this encoding; changing it changes every output
    identity in the system.
    """

    if not isinstance(idempotency_root, str) or not idempotency_root:
        raise ValueError("idempotency_root must be a non-empty string")
    if not isinstance(output_port, str) or not output_port:
        raise ValueError("output_port must be a non-empty string")
    if isinstance(emission_sequence, bool) or not isinstance(emission_sequence, int):
        raise TypeError("emission_sequence must be an integer")
    if emission_sequence < 0:
        raise ValueError("emission_sequence must be >= 0")

    hasher = hashlib.sha256()
    for field in (
        _OUTPUT_SLOT_DOMAIN.encode("utf-8"),
        idempotency_root.encode("utf-8"),
        output_port.encode("utf-8"),
        emission_sequence.to_bytes(8, "big"),
    ):
        hasher.update(len(field).to_bytes(8, "big"))
        hasher.update(field)
    return str(uuid.UUID(bytes=hasher.digest()[:16]))


class _InvocationOutputContext:
    """Per-invocation output slot bookkeeping.

    One instance exists per handler invocation (or per explicit idempotency
    scope). Each output port carries its own sequence starting at zero, so
    outputs on different ports never interact.
    """

    __slots__ = ("idempotencyRoot", "_sequenceByPort", "_nextPromiseOrdinal")

    def __init__(self, *, idempotency_root: str) -> None:
        self.idempotencyRoot = idempotency_root
        self._sequenceByPort: Dict[str, int] = {}
        self._nextPromiseOrdinal = 0

    def reservePromiseOrdinal(self) -> int:
        """Consume and return the next CreatePromise ordinal of this invocation.

        The ordinal starts at zero for every delivery, so a redelivery derives
        the same root ids (Promise state design section 3).
        """

        reservedOrdinal = self._nextPromiseOrdinal
        self._nextPromiseOrdinal = reservedOrdinal + 1
        return reservedOrdinal

    def reserveSlot(self, *, output_port: str) -> int:
        """Consume and return the next sequence for `output_port`."""

        reservedSequence = self._sequenceByPort.get(output_port, 0)
        self._sequenceByPort[output_port] = reservedSequence + 1
        return reservedSequence


def _isPromiseCallNotAccepted(exc: BaseException) -> bool:
    """Whether a failed task command nacks the delivery and leaves its Promise pending.

    True for every failure except FAILED_PRECONDITION and RESOURCE_EXHAUSTED,
    in the response or raised as a `GRPCError`. A lost connection, a timeout,
    or any other code means the state machine did not refuse the command, so
    the redelivery tries it again.
    """

    if isinstance(exc, grpclib_exceptions.GRPCError):
        return exc.status not in (GrpcStatus.FAILED_PRECONDITION, GrpcStatus.RESOURCE_EXHAUSTED)
    return not isinstance(exc, (StalePromiseError, PromiseQuotaError))


# Set on an exception that is an infrastructure failure, not the handler's:
# - a Promise RPC to the sidecar that got no answer or failed in transport
#   (`_isPromiseCallNotAccepted`: anything but FAILED_PRECONDITION and
#   RESOURCE_EXHAUSTED);
# - a Promise command the sidecar answered with a transport code
#   (`sidecar_codes.SIDECAR_TRANSPORT_CODES`: CANCELLED, UNKNOWN,
#   DEADLINE_EXCEEDED, ABORTED, INTERNAL, UNAVAILABLE), except a Future read,
#   which reads again until its timeout or the activation's deadline;
# - a publish whose stream was down or closed, or that the sidecar refused
#   with any code other than INVALID_ARGUMENT;
# - a KV operation (dataflow model section 6.1) whose Kv RPC failed in
#   transport, or that the sidecar answered with a code in the same set.
# Not tagged: a publish refused as INVALID_ARGUMENT and a publish on a slot
# already in flight, which are programming errors. A service handler that lets
# a tagged exception escape nacks its delivery for redelivery instead of
# failing the call (ActGraph dataflow model section 7.4, sidecar design
# section 13.2).
_NOT_ACCEPTED_ATTR = "_lumesof_sidecar_command_not_accepted"


def _markNotAccepted(exc: BaseException) -> None:
    setattr(exc, _NOT_ACCEPTED_ATTR, True)


def _notAccepted(exc: BaseException) -> BaseException:
    _markNotAccepted(exc)
    return exc


def _wasNotAccepted(exc: BaseException) -> bool:
    return bool(getattr(exc, _NOT_ACCEPTED_ATTR, False))


class _PromiseTaskRun:
    """The Promise a running task owns, and whether the task settled it."""

    __slots__ = ("promise", "settled", "superseded", "callNotAccepted")

    def __init__(self, promise: Promise) -> None:
        self.promise = promise
        self.settled = False
        # A command on this Promise was refused for a stale epoch.
        self.superseded = False
        # The state machine did not accept the call: no answer, or an answer
        # other than FAILED_PRECONDITION or RESOURCE_EXHAUSTED. The delivery is
        # nacked and the Promise is not failed.
        self.callNotAccepted = False

    def isOwn(self, promise: Promise) -> bool:
        return (promise.rootId, promise.index) == (self.promise.rootId, self.promise.index)


def _readOnlyCopy(value: Any) -> Any:
    if isinstance(value, Mapping):
        return types.MappingProxyType({key: _readOnlyCopy(item) for key, item in value.items()})
    return value


@dataclass(frozen=True)
class OperatorPorts:
    """Read-only copy of the ports an operator class declares with @operator_ports.

    Each field maps a port name to its spec. An ingress or egress spec has `name`,
    `serialization_format`, `serialization_format_name` and `type_url`. A scatter spec has
    `name` and `egress` subports; a gather spec has `name` and `ingress` subports. A call
    or service spec (dataflow model §7.1) has `name`, `request` and `response`, each of the
    last two with `serialization_format`, `serialization_format_name` and `type_url`.
    It is not hashable.
    """

    __hash__ = None  # type: ignore[assignment]

    ingress: Mapping[str, Mapping[str, Any]]
    egress: Mapping[str, Mapping[str, Any]]
    scatter: Mapping[str, Mapping[str, Any]]
    gather: Mapping[str, Mapping[str, Any]]
    call: Mapping[str, Mapping[str, Any]]
    service: Mapping[str, Mapping[str, Any]]
    # The declared KV store names (`"kv"`), sorted.
    kv: tuple[str, ...] = ()


def operator_ports(
    ports: Mapping[str, Any],
) -> Callable[[type["Operator"]], type["Operator"]]:
    """Declare the operator port contract on an Operator subclass."""

    def decorator(cls: type["Operator"]) -> type["Operator"]:
        if not issubclass(cls, Operator):
            raise TypeError("@operator_ports can only decorate Operator subclasses")
        normalizedContract = cls._normalizeOperatorPorts(ports=ports)
        setattr(cls, _OPERATOR_PORTS_ATTR, normalizedContract)
        cls._validateOperatorPortContract()
        return cls

    return decorator


class Operator:
    """Base class for runtime operators with event-bound handlers."""

    _CANONICAL_ANY_TYPE_PREFIX = "type.googleapis.com/"
    _ON_ATTR = "__lumesof_on__"
    _INGRESS_HANDLER_KIND = "ingress"
    _GATHER_HANDLER_KIND = "gather"
    _SYMBOL_DB = symbol_database.Default()
    _MESSAGE_FACTORY = message_factory.MessageFactory()
    _MESSAGE_CONTEXT_VAR: contextvars.ContextVar[Optional[MessageContext]] = contextvars.ContextVar(
        "lumeflow_operator_message_context",
        default=None,
    )
    _DELIVERY_ATTEMPT_VAR: contextvars.ContextVar[Optional[int]] = contextvars.ContextVar(
        "lumeflow_operator_delivery_attempt",
        default=None,
    )
    # The reserved input port of Promise task deliveries (Promise state design
    # section 6). The sidecar delivers the namespace task queue on this port.
    PROMISE_TASK_PORT = "__promise_task__"
    _PROMISE_TASK_RUN_VAR: contextvars.ContextVar[Optional[_PromiseTaskRun]] = contextvars.ContextVar(
        "lumeflow_operator_promise_task_run",
        default=None,
    )
    _INVOCATION_OUTPUT_CONTEXT_VAR: contextvars.ContextVar[
        Optional[_InvocationOutputContext]
    ] = contextvars.ContextVar(
        "lumeflow_operator_invocation_output_context",
        default=None,
    )
    # The (port, message_id) of the delivery being handled. An await names it
    # so the sidecar can register the wait (sidecar design section 13.4).
    _DELIVERY_VAR: contextvars.ContextVar[Optional[tuple[str, str]]] = contextvars.ContextVar(
        "lumeflow_operator_delivery",
        default=None,
    )
    # The SERVICE port whose handler is running, inside a callee activation
    # (ActGraph dataflow model section 7.2).
    _SERVICE_RUN_VAR: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
        "lumeflow_operator_service_run",
        default=None,
    )
    _SERVICE_HANDLER_KIND = "service"

    def __init__(self) -> None:
        self._channel: Optional[Channel] = None
        self._sidecar_stub: Optional[OperatorSidecarStubType] = None
        # Dataflow model §6.1: the declared KV stores handed out by `kv()`.
        self._kv_stores: Dict[str, KvStore] = {}
        self._publish_upstream: Optional[Operator._PublishUpstream] = None
        self._publish_relay: Optional[OperatorRelay] = None
        self._publish_relay_task: Optional[asyncio.Task[None]] = None
        self._publish_response_relay: Optional[Operator._PublishResponseRelay] = None
        self._publish_response_task: Optional[asyncio.Task[None]] = None
        self._deliver_upstream: Optional[Operator._DeliverStreamUpstream] = None
        self._relay: Optional[OperatorRelay] = None
        self._stream_task: Optional[asyncio.Task[None]] = None
        self._stream_supervisor_task: Optional[asyncio.Task[None]] = None
        self._stream_supervisor_stop: Optional[asyncio.Event] = None
        self._stream_supervisor_failure: Optional[BaseException] = None
        self._connect_uri: Optional[str] = None
        self._connectCaCertPath = ""
        self._deliver_stop: Optional[asyncio.Event] = None
        self._stream_ready = asyncio.Event()
        self._publish_started = asyncio.Event()
        self._pending_publish_responses: dict[str, asyncio.Future[operator_pb2.PublishResponse]] = {}
        self._pending_publish_response_ports: dict[str, str] = {}
        self._pending_best_effort_publish_responses: dict[str, str] = {}
        self._stream_worker_failure: Optional[BaseException] = None
        self._on_start_task: Optional[asyncio.Task[None]] = None
        self._publish_original_acceptance_count = 0
        self._publish_replay_acceptance_count = 0
        self._publish_obsolete_count = 0
        self._publish_gatherer_reply_replay_count = 0
        self._publish_unknown_child_token_count = 0
        # The service result of each handled service delivery, keyed by
        # (port, message_id), until its ack carries it to the sidecar.
        self._pendingServiceResults: dict[tuple[str, str], operator_pb2.ServiceResult] = {}
        # The delivery lease and the clock its keeper renews on (tests move a
        # fake one). Renewal belongs to this process: if it dies, renewal stops.
        self._deliveryLeaseMs = _resolveDeliveryLeaseMs()
        self._leaseClock: LeaseClock = SystemLeaseClock()
        self._shortDeadlineWarner = ShortDeadlineWarner(
            leaseMs=self._deliveryLeaseMs, now=lambda: self._leaseClock.nowUnixSeconds()
        )
        self.__class__._requireOperatorPortContract()
        if _OPERATOR_PORTS_ATTR not in self.__class__.__dict__:
            # An undecorated subclass uses its base's port contract, which was
            # checked against the base's handlers only.
            self.__class__._validateOperatorPortContract()

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        handlerBases = [base.__name__ for base in cls.__bases__ if issubclass(base, Operator) and base is not Operator]
        if len(handlerBases) > 1:
            raise TypeError(
                f"Operator subclass '{cls.__name__}' has operator bases {handlerBases}; "
                f"an operator may have only one Operator base"
            )
        # A subclass starts with its base's handlers, so it keeps them without
        # registering them again. Handlers are bound by method name, so an
        # override in the subclass is the one called.
        handlers: Dict[str, str] = dict(getattr(cls, "_handlers", {}))
        gatherHandlers: Dict[str, str] = dict(getattr(cls, "_gather_handlers", {}))
        serviceHandlers: Dict[str, str] = dict(getattr(cls, "_service_handlers", {}))
        ownHandlerPorts: set[str] = set()
        ownGatherHandlerPorts: set[str] = set()
        ownServiceHandlerPorts: set[str] = set()
        for name, member in cls.__dict__.items():
            metadata = getattr(member, cls._ON_ATTR, None)
            if metadata is None:
                continue
            input_port = metadata["input_port"]
            handlerKind = metadata.get("handler_kind", cls._INGRESS_HANDLER_KIND)
            if handlerKind == cls._INGRESS_HANDLER_KIND:
                if input_port in ownHandlerPorts:
                    raise ValueError(f"duplicate handler registered for input port '{input_port}'")
                ownHandlerPorts.add(input_port)
                handlers[input_port] = name
            elif handlerKind == cls._GATHER_HANDLER_KIND:
                if input_port in ownGatherHandlerPorts:
                    raise ValueError(f"duplicate gather handler registered for input port '{input_port}'")
                ownGatherHandlerPorts.add(input_port)
                gatherHandlers[input_port] = name
            elif handlerKind == cls._SERVICE_HANDLER_KIND:
                if input_port in ownServiceHandlerPorts:
                    raise ValueError(f"duplicate service handler registered for port '{input_port}'")
                ownServiceHandlerPorts.add(input_port)
                serviceHandlers[input_port] = name
            else:
                raise TypeError(
                    f"Operator handler '{name}' has unsupported handler kind '{handlerKind}'"
                )
        cls._requireNoInheritedPortOnOwnHandler(
            handlers=handlers,
            gatherHandlers=gatherHandlers,
            serviceHandlers=serviceHandlers,
            ownHandlerPorts=ownHandlerPorts,
            ownGatherHandlerPorts=ownGatherHandlerPorts,
            ownServiceHandlerPorts=ownServiceHandlerPorts,
        )
        cls._handlers = handlers
        promiseTasks: Dict[str, RegisteredTask] = dict(getattr(cls, "_promise_tasks", {}))
        ownTaskNames: set[str] = set()
        for member in cls.__dict__.values():
            if not isinstance(member, RegisteredTask):
                continue
            if member.name in ownTaskNames:
                raise ValueError(f"duplicate Promise task registered with name '{member.name}'")
            ownTaskNames.add(member.name)
            promiseTasks[member.name] = member
        cls._promise_tasks = promiseTasks
        cls._gather_handlers = gatherHandlers
        cls._service_handlers = serviceHandlers

    @classmethod
    def _requireNoInheritedPortOnOwnHandler(
        cls,
        *,
        handlers: Mapping[str, str],
        gatherHandlers: Mapping[str, str],
        serviceHandlers: Mapping[str, str],
        ownHandlerPorts: set[str],
        ownGatherHandlerPorts: set[str],
        ownServiceHandlerPorts: set[str],
    ) -> None:
        # Handlers are bound by method name. If a subclass registers a method
        # name that an inherited port still maps to, that port would call the
        # new handler, so this is refused.
        ownPortByName = {handlers[port]: port for port in ownHandlerPorts}
        ownPortByName.update({gatherHandlers[port]: port for port in ownGatherHandlerPorts})
        ownPortByName.update({serviceHandlers[port]: port for port in ownServiceHandlerPorts})
        inherited = [(port, name) for port, name in handlers.items() if port not in ownHandlerPorts]
        inherited += [(port, name) for port, name in gatherHandlers.items() if port not in ownGatherHandlerPorts]
        inherited += [(port, name) for port, name in serviceHandlers.items() if port not in ownServiceHandlerPorts]
        for inheritedPort, name in inherited:
            ownPort = ownPortByName.get(name)
            if ownPort is not None:
                raise TypeError(
                    f"Operator subclass '{cls.__name__}' registers method '{name}' for port '{ownPort}', "
                    f"but inherited port '{inheritedPort}' also maps to '{name}'"
                )

    @classmethod
    def _emptyPortContract(cls) -> dict[str, Any]:
        return {
            "schema_version": _OPERATOR_PORTS_SCHEMA_VERSION,
            "ingress": {},
            "egress": {},
            "scatter": {},
            "gather": {},
            "call": {},
            "service": {},
            "kv": (),
        }

    @classmethod
    def _requireOperatorPortContract(cls) -> None:
        if cls is Operator:
            return
        if not hasattr(cls, _OPERATOR_PORTS_ATTR):
            raise TypeError(
                f"Operator subclass '{cls.__name__}' must be decorated with @operator_ports(...)"
            )

    @classmethod
    def operatorPorts(cls) -> OperatorPorts:
        """Return the declared ports as a read-only OperatorPorts.

        A subclass without its own @operator_ports returns its base's ports. The base
        Operator returns empty sections. Raises TypeError when no class in the chain
        declares @operator_ports.
        """
        contract = cls._operatorPortContract()
        return OperatorPorts(
            ingress=_readOnlyCopy(contract["ingress"]),
            egress=_readOnlyCopy(contract["egress"]),
            scatter=_readOnlyCopy(contract["scatter"]),
            gather=_readOnlyCopy(contract["gather"]),
            call=_readOnlyCopy(contract["call"]),
            service=_readOnlyCopy(contract["service"]),
            kv=contract["kv"],
        )

    @classmethod
    def _operatorPortContract(cls) -> dict[str, Any]:
        if cls is Operator:
            return cls._emptyPortContract()
        cls._requireOperatorPortContract()
        return getattr(cls, _OPERATOR_PORTS_ATTR)

    @classmethod
    def _normalizeOperatorPorts(
        cls,
        *,
        ports: Mapping[str, Any],
    ) -> dict[str, Any]:
        if not isinstance(ports, Mapping):
            raise TypeError("@operator_ports(...) requires a mapping with ingress/egress keys")
        extraKeys = sorted(key for key in ports.keys() if key not in _OPERATOR_PORTS_ALLOWED_KEYS)
        missingKeys = sorted(key for key in _OPERATOR_PORTS_REQUIRED_KEYS if key not in ports)
        if extraKeys or missingKeys:
            raise TypeError(
                "@operator_ports(...) requires keys {'ingress', 'egress'} "
                "and optional {'scatter', 'gather', 'call', 'service', 'kv'}; "
                f"missing={missingKeys} extra={extraKeys}"
            )

        ingress = cls._normalizePortSection(sectionName="ingress", rawPorts=ports["ingress"])
        egress = cls._normalizePortSection(sectionName="egress", rawPorts=ports["egress"])
        scatterPorts = cls._normalizeScatterGatherSection(
            sectionName="scatter",
            rawPorts=ports.get("scatter", []),
            requiredKeys=_SCATTER_PORT_SPEC_REQUIRED_KEYS,
            subportSectionName="egress",
        )
        gatherPorts = cls._normalizeScatterGatherSection(
            sectionName="gather",
            rawPorts=ports.get("gather", []),
            requiredKeys=_GATHER_PORT_SPEC_REQUIRED_KEYS,
            subportSectionName="ingress",
        )
        callPorts = cls._normalizeCallPortSection(sectionName="call", rawPorts=ports.get("call", []))
        servicePorts = cls._normalizeCallPortSection(sectionName="service", rawPorts=ports.get("service", []))
        topologyPortNames = set(ingress) | set(egress) | set(scatterPorts) | set(gatherPorts)
        reusedNames = (set(callPorts) & set(servicePorts)) | ((set(callPorts) | set(servicePorts)) & topologyPortNames)
        for portName in sorted(reusedNames):
            raise ValueError(
                f"@operator_ports(...) declares '{portName}' as a call or service port and as another port; "
                "a port is either a call port or a topology-declared port, never both"
            )

        return {
            "schema_version": _OPERATOR_PORTS_SCHEMA_VERSION,
            "ingress": ingress,
            "egress": egress,
            "scatter": scatterPorts,
            "gather": gatherPorts,
            "call": callPorts,
            "service": servicePorts,
            "kv": cls._normalizeKvStoreSection(rawNames=ports.get("kv", [])),
        }

    @staticmethod
    def _normalizeKvStoreSection(*, rawNames: Any) -> tuple[str, ...]:
        """Normalize the `kv` section: the names of the KV stores the operator declares, sorted."""
        if not isinstance(rawNames, list):
            raise TypeError("@operator_ports(...).kv must be a list of KV store names")
        names: set[str] = set()
        for index, rawName in enumerate(rawNames):
            if not isinstance(rawName, str) or not _KV_STORE_NAME_PATTERN.fullmatch(rawName):
                raise TypeError(
                    f"@operator_ports(...).kv[{index}] must be a KV store name of 1 to 128 characters "
                    "from [A-Za-z0-9_.-]"
                )
            if rawName in names:
                raise ValueError(f"@operator_ports(...).kv has duplicate KV store '{rawName}'")
            names.add(rawName)
        return tuple(sorted(names))

    @classmethod
    def _normalizeCallPortSection(
        cls,
        *,
        sectionName: str,
        rawPorts: Any,
    ) -> Dict[str, dict[str, Any]]:
        """Normalize a `call` or `service` section (dataflow model §7.1)."""
        if not isinstance(rawPorts, list):
            raise TypeError(f"@operator_ports(...).{sectionName} must be a list")

        portsByName: Dict[str, dict[str, Any]] = {}
        for index, rawPort in enumerate(rawPorts):
            if not isinstance(rawPort, Mapping):
                raise TypeError(f"@operator_ports(...).{sectionName}[{index}] must be an object")
            allowedKeys = _CALL_PORT_SPEC_REQUIRED_KEYS | (
                _CALL_PORT_SPEC_OPTIONAL_KEYS if sectionName == "call" else frozenset()
            )
            extraKeys = sorted(key for key in rawPort.keys() if key not in allowedKeys)
            missingKeys = sorted(key for key in _CALL_PORT_SPEC_REQUIRED_KEYS if key not in rawPort)
            if extraKeys or missingKeys:
                raise TypeError(
                    f"@operator_ports(...).{sectionName}[{index}] requires exactly "
                    f"{sorted(_CALL_PORT_SPEC_REQUIRED_KEYS)}; missing={missingKeys} extra={extraKeys}"
                )
            portName = rawPort["name"]
            if not isinstance(portName, str) or not portName:
                raise TypeError(f"@operator_ports(...).{sectionName}[{index}].name must be a non-empty string")
            if portName in portsByName:
                raise ValueError(f"@operator_ports(...).{sectionName} has duplicate port '{portName}'")
            portSpec: dict[str, Any] = {"name": portName}
            if "description" in rawPort:
                if not isinstance(rawPort["description"], str):
                    raise TypeError(f"@operator_ports(...).{sectionName}[{index}].description must be a string")
                portSpec["description"] = rawPort["description"]
            for payloadKey in ("request", "response"):
                rawPayload = rawPort[payloadKey]
                payloadSection = f"{sectionName}[{index}].{payloadKey}"
                if not isinstance(rawPayload, Mapping):
                    raise TypeError(f"@operator_ports(...).{payloadSection} must be an object")
                extraKeys = sorted(key for key in rawPayload.keys() if key not in _CALL_PAYLOAD_SPEC_REQUIRED_KEYS)
                missingKeys = sorted(key for key in _CALL_PAYLOAD_SPEC_REQUIRED_KEYS if key not in rawPayload)
                if extraKeys or missingKeys:
                    raise TypeError(
                        f"@operator_ports(...).{payloadSection} requires exactly "
                        f"{sorted(_CALL_PAYLOAD_SPEC_REQUIRED_KEYS)}; missing={missingKeys} extra={extraKeys}"
                    )
                payloadSpec = cls._normalizePortSpec(
                    sectionName=sectionName,
                    index=index,
                    rawPort={"name": payloadKey, **rawPayload},
                )
                del payloadSpec["name"]
                portSpec[payloadKey] = payloadSpec
            portsByName[portName] = portSpec
        return portsByName

    @classmethod
    def _normalizePortSection(
        cls,
        *,
        sectionName: str,
        rawPorts: Any,
    ) -> Dict[str, dict[str, Any]]:
        if not isinstance(rawPorts, list):
            raise TypeError(f"@operator_ports(...).{sectionName} must be a list")

        portsByName: Dict[str, dict[str, Any]] = {}
        for index, rawPort in enumerate(rawPorts):
            portSpec = cls._normalizePortSpec(
                sectionName=sectionName,
                index=index,
                rawPort=rawPort,
            )
            portName = portSpec["name"]
            if portName in portsByName:
                raise ValueError(
                    f"@operator_ports(...).{sectionName} has duplicate port '{portName}'"
                )
            portsByName[portName] = portSpec
        return portsByName

    @classmethod
    def _normalizeScatterGatherSection(
        cls,
        *,
        sectionName: str,
        rawPorts: Any,
        requiredKeys: frozenset[str],
        subportSectionName: str,
    ) -> Dict[str, dict[str, Any]]:
        if not isinstance(rawPorts, list):
            raise TypeError(f"@operator_ports(...).{sectionName} must be a list")

        portsByName: Dict[str, dict[str, Any]] = {}
        for index, rawPort in enumerate(rawPorts):
            if not isinstance(rawPort, Mapping):
                raise TypeError(
                    f"@operator_ports(...).{sectionName}[{index}] must be an object"
                )
            extraKeys = sorted(key for key in rawPort.keys() if key not in requiredKeys)
            missingKeys = sorted(key for key in requiredKeys if key not in rawPort)
            if extraKeys or missingKeys:
                raise TypeError(
                    f"@operator_ports(...).{sectionName}[{index}] requires exactly "
                    f"{sorted(requiredKeys)}; missing={missingKeys} extra={extraKeys}"
                )

            portName = rawPort["name"]
            if not isinstance(portName, str) or not portName:
                raise TypeError(
                    f"@operator_ports(...).{sectionName}[{index}].name must be a non-empty string"
                )
            if portName in portsByName:
                raise ValueError(
                    f"@operator_ports(...).{sectionName} has duplicate port '{portName}'"
                )

            rawSubports = rawPort[subportSectionName]
            if not isinstance(rawSubports, list):
                raise TypeError(
                    f"@operator_ports(...).{sectionName}[{index}].{subportSectionName} must be a list"
                )
            subportsByName: Dict[str, dict[str, Any]] = {}
            for subportIndex, rawSubport in enumerate(rawSubports):
                subportSpec = cls._normalizePortSpec(
                    sectionName=f"{sectionName}[{index}].{subportSectionName}",
                    index=subportIndex,
                    rawPort=rawSubport,
                )
                subportName = subportSpec["name"]
                if subportName in subportsByName:
                    raise ValueError(
                        "@operator_ports(...)."
                        f"{sectionName}[{index}].{subportSectionName} has duplicate subport "
                        f"'{subportName}'"
                    )
                subportsByName[subportName] = subportSpec

            portsByName[portName] = {
                "name": portName,
                subportSectionName: subportsByName,
            }
        return portsByName

    @classmethod
    def _normalizePortSpec(
        cls,
        *,
        sectionName: str,
        index: int,
        rawPort: Any,
    ) -> dict[str, Any]:
        if not isinstance(rawPort, Mapping):
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}] must be an object"
            )
        extraKeys = sorted(key for key in rawPort.keys() if key not in _OPERATOR_PORT_SPEC_REQUIRED_KEYS)
        missingKeys = sorted(key for key in _OPERATOR_PORT_SPEC_REQUIRED_KEYS if key not in rawPort)
        if extraKeys or missingKeys:
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}] requires exactly "
                f"{sorted(_OPERATOR_PORT_SPEC_REQUIRED_KEYS)}; missing={missingKeys} extra={extraKeys}"
            )

        name = rawPort["name"]
        if not isinstance(name, str) or not name:
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}].name must be a non-empty string"
            )

        serializationFormat = cls._normalizeSerializationFormat(
            sectionName=sectionName,
            index=index,
            value=rawPort["serialization_format"],
        )
        if serializationFormat != _SERIALIZATION_FORMAT_PROTO:
            formatName = _SERIALIZATION_FORMAT_NAME_BY_VALUE.get(
                serializationFormat,
                str(serializationFormat),
            )
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}] has unsupported serialization_format "
                f"'{formatName}'; only PROTO is currently supported"
            )

        typeUrl = rawPort["type_url"]
        if not isinstance(typeUrl, str) or not typeUrl:
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}].type_url must be a non-empty string"
            )
        canonicalTypeUrl = cls._canonicalizeTypeUrl(typeUrl)
        if not canonicalTypeUrl:
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}].type_url must resolve to a canonical proto type URL"
            )

        return {
            "name": name,
            "serialization_format": serializationFormat,
            "serialization_format_name": _SERIALIZATION_FORMAT_NAME_BY_VALUE[serializationFormat],
            "type_url": canonicalTypeUrl,
        }

    @classmethod
    def _normalizeSerializationFormat(
        cls,
        *,
        sectionName: str,
        index: int,
        value: Any,
    ) -> int:
        if isinstance(value, bool):
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}].serialization_format must be an enum value"
            )
        if isinstance(value, str):
            strippedValue = value.strip()
            if strippedValue == "PROTO" or strippedValue.endswith(".PROTO"):
                return _SERIALIZATION_FORMAT_PROTO
            raise TypeError(
                f"@operator_ports(...).{sectionName}[{index}].serialization_format='{value}' is unsupported"
            )
        if isinstance(value, int):
            return int(value)
        raise TypeError(
            f"@operator_ports(...).{sectionName}[{index}].serialization_format must be an enum value"
        )

    @classmethod
    def _handlerOwner(cls, *, inputPort: str, methodName: str, handlerKind: str) -> type:
        """Return the class in the MRO whose body registers `methodName` for `inputPort`."""

        for klass in cls.__mro__:
            metadata = getattr(klass.__dict__.get(methodName), cls._ON_ATTR, None)
            if metadata is not None and metadata["input_port"] == inputPort and metadata.get(
                "handler_kind", cls._INGRESS_HANDLER_KIND
            ) == handlerKind:
                return klass
        return cls

    @classmethod
    def _undeclaredHandlerPortError(
        cls, *, inputPort: str, methodName: str, handlerKind: str, sectionName: str
    ) -> ValueError:
        decoratorName, handlerLabel = {
            cls._INGRESS_HANDLER_KIND: ("Operator.on_ingress", "handler"),
            cls._GATHER_HANDLER_KIND: ("Operator.on_gather", "gather handler"),
            cls._SERVICE_HANDLER_KIND: ("Operator.on_service", "service handler"),
        }[handlerKind]
        owner = cls._handlerOwner(inputPort=inputPort, methodName=methodName, handlerKind=handlerKind)
        if owner is cls:
            source = f"registers {handlerLabel} port '{inputPort}' via {decoratorName}"
        else:
            source = f"inherits {handlerLabel} port '{inputPort}' from '{owner.__name__}'"
        if _OPERATOR_PORTS_ATTR in cls.__dict__:
            return ValueError(
                f"Operator subclass '{cls.__name__}' {source} but @operator_ports {sectionName} does not declare it"
            )
        contractOwner = next(klass for klass in cls.__mro__ if _OPERATOR_PORTS_ATTR in klass.__dict__)
        return ValueError(
            f"Operator subclass '{cls.__name__}' {source}, but port '{inputPort}' is not declared in the "
            f"{sectionName} section of the @operator_ports contract that '{cls.__name__}' inherits from "
            f"'{contractOwner.__name__}'"
        )

    @classmethod
    def _validateOperatorPortContract(cls) -> None:
        contract = cls._operatorPortContract()
        ingressByName: Dict[str, dict[str, Any]] = contract["ingress"]
        gatherByName: Dict[str, dict[str, Any]] = contract["gather"]
        handlers = getattr(cls, "_handlers", {})
        gatherHandlers = getattr(cls, "_gather_handlers", {})

        for inputPort, methodName in handlers.items():
            if inputPort not in ingressByName:
                raise cls._undeclaredHandlerPortError(
                    inputPort=inputPort,
                    methodName=methodName,
                    handlerKind=cls._INGRESS_HANDLER_KIND,
                    sectionName="ingress",
                )

        for ingressPort in ingressByName:
            if ingressPort not in handlers:
                raise ValueError(
                    f"Operator subclass '{cls.__name__}' declares ingress port '{ingressPort}' in "
                    f"@operator_ports but has no Operator.on_ingress handler for it"
                )

        for gatherPort, methodName in gatherHandlers.items():
            if gatherPort not in gatherByName:
                raise cls._undeclaredHandlerPortError(
                    inputPort=gatherPort,
                    methodName=methodName,
                    handlerKind=cls._GATHER_HANDLER_KIND,
                    sectionName="gather",
                )

        for servicePort, methodName in getattr(cls, "_service_handlers", {}).items():
            if servicePort not in contract["service"]:
                raise cls._undeclaredHandlerPortError(
                    inputPort=servicePort,
                    methodName=methodName,
                    handlerKind=cls._SERVICE_HANDLER_KIND,
                    sectionName="service",
                )

    @classmethod
    def _requireServiceHandlers(cls) -> None:
        """Refuse an operator that declares a SERVICE port without an Operator.on_service handler for it.

        Checked when the operator starts rather than at class creation, so a
        base class may declare the port and a subclass register its handler.
        """

        serviceHandlers = getattr(cls, "_service_handlers", {})
        for servicePort in cls._operatorPortContract()["service"]:
            if servicePort not in serviceHandlers:
                raise TypeError(
                    f"Operator subclass '{cls.__name__}' declares SERVICE port '{servicePort}' in "
                    "@operator_ports but has no Operator.on_service handler for it"
                )

    @classmethod
    def on_ingress(
        cls,
        input_port: str,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator to mark a method as the handler for an input port."""

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            return cls._markHandler(
                func,
                input_port=input_port,
                handler_kind=cls._INGRESS_HANDLER_KIND,
            )

        return decorator

    @classmethod
    def task(
        cls,
        name: str,
        *,
        input: type[Message],
        output: type[Message],
    ) -> Callable[[Callable[..., Any]], RegisteredTask]:
        """Decorator to register an async method as a Promise task.

        The method must be `async def method(self, *, promise, message)`. It
        runs when the task is delivered on the Promise task port, gets its
        assigned Promise and the input message, and may fulfill or fail only
        that Promise. If it returns without doing so, its return value
        fulfills the Promise; if it raises, the error fails it.

        A task must not create a Promise, fulfill or fail another Promise, or
        await a Future: those calls raise `PromiseError`. A task waiting on
        another task would hold the node's one task slot that the other task
        needs. To run more work in parallel, have the activation that creates
        the task create N independent Promises and await them together.
        """

        def decorator(func: Callable[..., Any]) -> RegisteredTask:
            return RegisteredTask(name=name, inputType=input, outputType=output, func=func)

        return decorator

    @classmethod
    def on_gather(
        cls,
        input_port: str,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator to mark a method as the grouped gather handler for an input port."""

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            return cls._markHandler(
                func,
                input_port=input_port,
                handler_kind=cls._GATHER_HANDLER_KIND,
            )

        return decorator

    @classmethod
    def on_service(
        cls,
        port: str,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator to mark a method as the handler of a SERVICE port (ActGraph dataflow model section 7.3).

        The method is `async def method(self, request)`. Each call made on a
        CALL port connected to `port` runs it as an activation whose id is the
        call delivery's message id; it may make Promises, await Futures, and
        make further calls. `request` is the port's declared request message,
        and the method returns the declared response message. If it raises
        `PromiseFailedError`, the call fails with that error's kind, type name,
        and message; any other exception fails it as APPLICATION, except an
        infrastructure failure, which nacks the delivery so it is redelivered:
        a Promise or KV RPC with no answer, a Promise command or KV operation
        the sidecar answered with a transport code
        (`sidecar_codes.SIDECAR_TRANSPORT_CODES`: CANCELLED, UNKNOWN,
        DEADLINE_EXCEEDED, ABORTED, INTERNAL, UNAVAILABLE), a Future read that
        kept failing that way, a Promise quota error, or a publish whose stream
        was down or that the sidecar refused with a code other than
        INVALID_ARGUMENT. A publish refused as INVALID_ARGUMENT, or on a slot
        already in flight, is the handler's error and fails as APPLICATION. The port must be declared in the
        `service` section of `@operator_ports`, and every declared SERVICE
        port needs a handler before the operator connects. The handler
        may also emit on the operator's egress ports: its outputs are keyed by
        the service delivery's message id, which `currentMessageId()` returns,
        as an ingress handler's are by its input message id.
        """

        if not isinstance(port, str) or not port:
            raise TypeError("Operator.on_service requires a non-empty string port name")

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            if not inspect.iscoroutinefunction(func):
                raise TypeError(f"Operator.on_service handler '{func.__name__}' must be an async method")
            parameters = list(inspect.signature(func).parameters.values())
            if len(parameters) != 2 or parameters[1].kind not in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            ):
                raise TypeError(
                    f"Operator.on_service handler '{func.__name__}' must be defined as (self, request)"
                )
            setattr(
                func,
                cls._ON_ATTR,
                {
                    "input_port": port,
                    "handler_kind": cls._SERVICE_HANDLER_KIND,
                },
            )
            return func

        return decorator

    @classmethod
    def _markHandler(
        cls,
        func: Callable[..., Any],
        *,
        input_port: str,
        handler_kind: str,
    ) -> Callable[..., Any]:
        if handler_kind not in {cls._INGRESS_HANDLER_KIND, cls._GATHER_HANDLER_KIND}:
            raise TypeError(
                f"Operator handler '{func.__name__}' has unsupported handler kind '{handler_kind}'"
            )
        decoratorName = (
            "Operator.on_ingress"
            if handler_kind == cls._INGRESS_HANDLER_KIND
            else "Operator.on_gather"
        )
        if not isinstance(input_port, str) or not input_port:
            raise TypeError(f"{decoratorName} requires a non-empty string input port name")

        sig = inspect.signature(func)
        params = list(sig.parameters.values())

        if len(params) < 3:
            raise TypeError(
                "Operator handler '{name}' must accept (self, input_port, message) parameters".format(
                    name=func.__name__
                )
            )

        input_port_param = params[1]
        message_param = params[2]
        allowed_kinds = {
            inspect.Parameter.KEYWORD_ONLY,
        }

        if input_port_param.kind not in allowed_kinds or input_port_param.name != "input_port":
            raise TypeError(
                "Operator handler '{name}' must define an 'input_port' keyword-only parameter".format(
                    name=func.__name__
                )
            )

        if message_param.kind not in allowed_kinds or message_param.name != "message":
            raise TypeError(
                "Operator handler '{name}' must define a 'message' keyword-only parameter".format(
                    name=func.__name__
                )
            )

        trailing_params = params[3:]
        if trailing_params:
            raise TypeError(
                "Operator handler '{name}' must only define (self, *, input_port, message)".format(
                    name=func.__name__
                )
            )

        setattr(
            func,
            cls._ON_ATTR,
            {
                "input_port": input_port,
                "handler_kind": handler_kind,
            },
        )
        return func

    def handlers(self) -> Mapping[str, Callable[..., Any]]:
        """Return the bound handlers keyed by input port for this operator instance."""

        bound: Dict[str, Callable[..., Any]] = {}
        for input_port, attr_name in getattr(self.__class__, "_handlers", {}).items():
            bound[input_port] = getattr(self, attr_name)
        return bound

    def gatherHandlers(self) -> Mapping[str, Callable[..., Any]]:
        """Return the bound gather handlers keyed by input port for this operator instance."""

        bound: Dict[str, Callable[..., Any]] = {}
        for input_port, attr_name in getattr(self.__class__, "_gather_handlers", {}).items():
            bound[input_port] = getattr(self, attr_name)
        return bound

    def dispatch(
        self,
        *,
        input_port: str,
        message: Message,
    ) -> Any:
        """Invoke the handler associated with `input_port` using a protobuf `message`.
        """

        if not isinstance(input_port, str) or not input_port:
            raise TypeError("Operator.dispatch requires a non-empty string input port name")

        if not isinstance(message, Message):
            raise TypeError("Operator.dispatch requires a protobuf Message instance")

        handler = self.handlers().get(input_port)
        if handler is None:
            formatted_message = text_format.MessageToString(message, as_one_line=True).strip()
            if not formatted_message:
                formatted_message = "<empty>"
            LOG.warning(
                "No handler registered for input_port '%s' (type=%s, message=%s)",
                input_port,
                message.DESCRIPTOR.full_name,
                formatted_message,
            )
            return Result(ok=False, message=f"handler for input_port '{input_port}' not found")

        LOG.debug(
            f"Dispatching message for input_port='{input_port}' "
            f"(type={message.DESCRIPTOR.full_name})"
        )

        result = handler(input_port=input_port, message=message)

        if inspect.isawaitable(result):
            return result
        return result

    def dispatchGather(
        self,
        *,
        input_port: str,
        message: Mapping[str, Message],
    ) -> Any:
        """Invoke the gather handler associated with `input_port` using grouped payloads."""

        if not isinstance(input_port, str) or not input_port:
            raise TypeError("Operator.dispatchGather requires a non-empty string input port name")

        if not isinstance(message, Mapping):
            raise TypeError("Operator.dispatchGather requires a mapping of subport messages")
        for subportName, subportPayload in message.items():
            if not isinstance(subportName, str) or not subportName:
                raise TypeError("Operator.dispatchGather requires non-empty string subport names")
            if not isinstance(subportPayload, Message):
                raise TypeError("Operator.dispatchGather requires protobuf Message values")

        handler = self.gatherHandlers().get(input_port)
        if handler is None:
            LOG.warning(
                "No gather handler registered for input_port '%s' (subport_count=%d)",
                input_port,
                len(message),
            )
            return Result(ok=False, message=f"handler for gather input_port '{input_port}' not found")

        LOG.debug(
            f"Dispatching gather payload for input_port='{input_port}' "
            f"(subport_count={len(message)})"
        )

        result = handler(input_port=input_port, message=message)
        if inspect.isawaitable(result):
            return result
        return result

    async def async_connect(self, uri: str, *, caCertPath: str = "") -> None:
        """Asynchronously connect to the OperatorSidecar service and cache channel + stub.

        Supports TCP ("tcp://host:port") and Unix domain sockets ("unix:///path").
        """

        if not isinstance(uri, str) or not uri:
            raise TypeError("Operator.connect requires a non-empty string uri")
        self.__class__._requireServiceHandlers()

        maxAttempts, backoffMs = self._resolveConnectRetrySettings()
        backoffSeconds = backoffMs / 1000.0
        LOG.info(
            "Connecting to OperatorSidecar at %s with max_attempts=%d backoff_ms=%d",
            uri,
            maxAttempts,
            backoffMs,
        )

        await self._async_shutdownStream()
        self._connectCaCertPath = caCertPath.strip()
        self._connect_uri = uri
        self._stream_supervisor_failure = None
        self._stream_supervisor_stop = asyncio.Event()

        for attempt in range(1, maxAttempts + 1):
            try:
                await self._async_startStreamSession(uri, createPublishUpstream=True)
                self._stream_supervisor_task = asyncio.create_task(self._async_streamSupervisor())
                if attempt > 1:
                    LOG.info(
                        "Operator connected after retry uri=%s attempt=%d/%d",
                        uri,
                        attempt,
                        maxAttempts,
                    )
                else:
                    LOG.info("Operator connected on initial attempt uri=%s", uri)
                self._invokeOnStart()
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                try:
                    await self._async_teardownCurrentSession(
                        fullShutdown=False,
                        failPendingPublishResponses=True,
                        reason="Operator connect attempt failed before stream established",
                    )
                except Exception:
                    LOG.warning(
                        "Operator connect cleanup failed uri=%s attempt=%d/%d",
                        uri,
                        attempt,
                        maxAttempts,
                        exc_info=True,
                    )
                if isinstance(exc, ValueError):
                    raise
                if attempt < maxAttempts:
                    LOG.warning(
                        "Operator connect attempt failed uri=%s attempt=%d/%d error=%s; retrying in %.3fs",
                        uri,
                        attempt,
                        maxAttempts,
                        f"{type(exc).__name__}: {exc}",
                        backoffSeconds,
                        exc_info=True,
                    )
                    if backoffSeconds > 0:
                        await asyncio.sleep(backoffSeconds)
                    continue
                LOG.critical(
                    "Operator connect failed uri=%s attempts=%d error=%s",
                    uri,
                    maxAttempts,
                    f"{type(exc).__name__}: {exc}",
                    exc_info=True,
                )
                raise

    async def _async_streamSupervisor(self) -> None:
        """Keep stream sessions alive by reconnecting after non-terminal failures."""

        uri = self._connect_uri
        stopEvent = self._stream_supervisor_stop
        if not uri or stopEvent is None:
            return

        baseBackoffMs, maxBackoffMs = self._resolveStreamReconnectBackoffSettings()
        reconnectAttempt = 0
        while not stopEvent.is_set():
            streamTask = self._stream_task
            if streamTask is None:
                await self._async_teardownCurrentSession(
                    fullShutdown=False,
                    failPendingPublishResponses=False,
                )
                reconnectAttempt += 1
                try:
                    await self._async_startStreamSession(uri, createPublishUpstream=False)
                    self._stream_supervisor_failure = None
                    reconnectAttempt = 0
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._stream_supervisor_failure = exc
                    LOG.warning(
                        "Operator reconnect attempt failed uri=%s attempt=%d error=%s",
                        uri,
                        reconnectAttempt,
                        f"{type(exc).__name__}: {exc}",
                        exc_info=True,
                    )
                    backoffSeconds = self._computeReconnectBackoffSeconds(
                        attempt=reconnectAttempt,
                        baseBackoffMs=baseBackoffMs,
                        maxBackoffMs=maxBackoffMs,
                    )
                    try:
                        await asyncio.wait_for(stopEvent.wait(), timeout=backoffSeconds)
                        break
                    except asyncio.TimeoutError:
                        continue

            try:
                await streamTask
            except asyncio.CancelledError:
                if stopEvent.is_set():
                    break
                raise
            except Exception as exc:  # pragma: no cover - stream worker usually swallows internally
                self._stream_supervisor_failure = exc
                LOG.warning(
                    "Operator stream task raised before reconnect uri=%s error=%s",
                    uri,
                    f"{type(exc).__name__}: {exc}",
                    exc_info=True,
                )

            if stopEvent.is_set():
                break

            await self._async_teardownCurrentSession(
                fullShutdown=False,
                failPendingPublishResponses=False,
            )
            reconnectAttempt += 1
            if self._stream_worker_failure is not None:
                LOG.warning(
                    "Operator stream ended; scheduling reconnect uri=%s attempt=%d worker_error=%s: %s",
                    uri,
                    reconnectAttempt,
                    type(self._stream_worker_failure).__name__,
                    self._stream_worker_failure,
                )
            else:
                LOG.warning(
                    "Operator stream ended; scheduling reconnect uri=%s attempt=%d",
                    uri,
                    reconnectAttempt,
                )
            backoffSeconds = self._computeReconnectBackoffSeconds(
                attempt=reconnectAttempt,
                baseBackoffMs=baseBackoffMs,
                maxBackoffMs=maxBackoffMs,
            )
            try:
                await asyncio.wait_for(stopEvent.wait(), timeout=backoffSeconds)
                break
            except asyncio.TimeoutError:
                continue

        LOG.info("Operator stream supervisor exiting uri=%s", uri)

    def _resolveStreamReconnectBackoffSettings(self) -> tuple[int, int]:
        baseBackoffMs = _DEFAULT_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS
        baseBackoffRaw = os.environ.get(_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS_ENV, "").strip()
        if baseBackoffRaw:
            try:
                parsedBaseBackoffMs = int(baseBackoffRaw)
                if parsedBaseBackoffMs >= 1:
                    baseBackoffMs = parsedBaseBackoffMs
                else:
                    LOG.warning(
                        "Ignoring %s=%r because it must be >= 1; using default=%d",
                        _OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS_ENV,
                        baseBackoffRaw,
                        _DEFAULT_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS,
                    )
            except ValueError:
                LOG.warning(
                    "Ignoring %s=%r because it is not an integer; using default=%d",
                    _OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS_ENV,
                    baseBackoffRaw,
                    _DEFAULT_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS,
                )

        maxBackoffMs = _DEFAULT_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS
        maxBackoffRaw = os.environ.get(_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS_ENV, "").strip()
        if maxBackoffRaw:
            try:
                parsedMaxBackoffMs = int(maxBackoffRaw)
                if parsedMaxBackoffMs >= baseBackoffMs:
                    maxBackoffMs = parsedMaxBackoffMs
                else:
                    LOG.warning(
                        "Ignoring %s=%r because it must be >= base backoff %d; using default=%d",
                        _OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS_ENV,
                        maxBackoffRaw,
                        baseBackoffMs,
                        _DEFAULT_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS,
                    )
            except ValueError:
                LOG.warning(
                    "Ignoring %s=%r because it is not an integer; using default=%d",
                    _OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS_ENV,
                    maxBackoffRaw,
                    _DEFAULT_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS,
                )
        return baseBackoffMs, maxBackoffMs

    @staticmethod
    def _computeReconnectBackoffSeconds(
        *,
        attempt: int,
        baseBackoffMs: int,
        maxBackoffMs: int,
    ) -> float:
        boundedAttempt = max(1, attempt)
        expBackoffMs = baseBackoffMs * (2 ** (boundedAttempt - 1))
        boundedBackoffMs = min(maxBackoffMs, expBackoffMs)
        jitterMultiplier = 0.5 + random.random()
        return (boundedBackoffMs * jitterMultiplier) / 1000.0

    def _resolveConnectRetrySettings(self) -> tuple[int, int]:
        maxAttempts = _DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS
        maxAttemptsRaw = os.environ.get(_OPERATOR_CONNECT_MAX_ATTEMPTS_ENV, "").strip()
        if maxAttemptsRaw:
            try:
                parsedMaxAttempts = int(maxAttemptsRaw)
                if parsedMaxAttempts >= 1:
                    maxAttempts = parsedMaxAttempts
                else:
                    LOG.warning(
                        "Ignoring %s=%r because it must be >= 1; using default=%d",
                        _OPERATOR_CONNECT_MAX_ATTEMPTS_ENV,
                        maxAttemptsRaw,
                        _DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS,
                    )
            except ValueError:
                LOG.warning(
                    "Ignoring %s=%r because it is not an integer; using default=%d",
                    _OPERATOR_CONNECT_MAX_ATTEMPTS_ENV,
                    maxAttemptsRaw,
                    _DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS,
                )

        backoffMs = _DEFAULT_OPERATOR_CONNECT_BACKOFF_MS
        backoffMsRaw = os.environ.get(_OPERATOR_CONNECT_BACKOFF_MS_ENV, "").strip()
        if backoffMsRaw:
            try:
                parsedBackoffMs = int(backoffMsRaw)
                if parsedBackoffMs >= 0:
                    backoffMs = parsedBackoffMs
                else:
                    LOG.warning(
                        "Ignoring %s=%r because it must be >= 0; using default=%d",
                        _OPERATOR_CONNECT_BACKOFF_MS_ENV,
                        backoffMsRaw,
                        _DEFAULT_OPERATOR_CONNECT_BACKOFF_MS,
                    )
            except ValueError:
                LOG.warning(
                    "Ignoring %s=%r because it is not an integer; using default=%d",
                    _OPERATOR_CONNECT_BACKOFF_MS_ENV,
                    backoffMsRaw,
                    _DEFAULT_OPERATOR_CONNECT_BACKOFF_MS,
                )
        return maxAttempts, backoffMs

    async def _async_startStreamSession(
        self,
        uri: str,
        *,
        createPublishUpstream: bool,
    ) -> None:
        LOG.debug("Operator _async_connectOnce begin uri=%s", uri)
        parsedTarget = NetTarget.parseTarget(uri)
        parsedPath = parsedTarget.getPath()

        channel: Channel
        if parsedPath is not None:
            LOG.info(
                "Operator using unix socket path for sidecar connect uri=%s path=%s",
                uri,
                parsedPath,
            )
            channel = buildChannelForTarget(
                uri,
                caCertPath=self._connectCaCertPath,
            )
        else:
            host = parsedTarget.getHost()
            port = parsedTarget.getPort()
            if host is None or port is None:
                raise ValueError("target must resolve to tcp://host:port or unix:///path")
            LOG.info(
                "Operator using tcp target for sidecar connect uri=%s host=%s port=%d",
                uri,
                host,
                port,
            )
            channel = buildChannelForTarget(
                uri,
                caCertPath=self._connectCaCertPath,
            )

        await self._async_teardownCurrentSession(
            fullShutdown=False,
            failPendingPublishResponses=False,
        )
        self._channel = channel
        self._sidecar_stub = OperatorSidecarStubType(channel)

        self._deliver_stop = asyncio.Event()
        if createPublishUpstream or self._publish_upstream is None:
            self._publish_upstream = self._PublishUpstream()
        self._stream_ready = asyncio.Event()
        self._stream_worker_failure = None
        self._stream_task = asyncio.create_task(self._async_streamWorker())
        self._onStreamStateUpdated()
        LOG.debug(
            "Operator created stream worker task task_id=%s uri=%s",
            id(self._stream_task),
            uri,
        )
        await self._async_waitForStreamReady(
            timeoutSeconds=_OPERATOR_CONNECT_ATTEMPT_TIMEOUT_SECONDS
        )
        LOG.info(f"Operator publish stream established for {uri}")

    async def _async_waitForStreamReady(self, *, timeoutSeconds: float) -> None:
        if self._stream_task is None:
            raise RuntimeError("Operator stream worker was not started")

        streamTask = self._stream_task
        readyTask = asyncio.create_task(self._stream_ready.wait())
        LOG.debug(
            "Operator waiting for stream readiness timeout_seconds=%.3f stream_task_id=%s ready_task_id=%s",
            timeoutSeconds,
            id(streamTask),
            id(readyTask),
        )
        try:
            done, _ = await asyncio.wait(
                {readyTask, streamTask},
                timeout=timeoutSeconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            LOG.debug(
                "Operator wait completed stream_ready_set=%s stream_task_done=%s ready_task_done=%s done_count=%d",
                self._stream_ready.is_set(),
                streamTask.done(),
                readyTask.done(),
                len(done),
            )
            if readyTask in done and self._stream_ready.is_set():
                LOG.debug("Operator stream ready event observed before stream worker completion")
                return

            if streamTask in done:
                LOG.debug(
                    "Operator stream task completed early cancelled=%s done=%s",
                    streamTask.cancelled(),
                    streamTask.done(),
                )
                if streamTask.cancelled():
                    LOG.debug("Operator stream worker task was cancelled before stream ready")
                    raise RuntimeError("Operator stream worker exited before stream was ready")
                streamError = streamTask.exception()
                if streamError is not None:
                    LOG.error(
                        "Operator stream worker failed before stream was ready error=%s: %s",
                        type(streamError).__name__,
                        streamError,
                    )
                    raise RuntimeError("Operator stream worker failed before stream was ready") from streamError
                swallowedError = self._stream_worker_failure
                if swallowedError is not None:
                    LOG.error(
                        "Operator stream worker recorded swallowed failure before stream ready error=%s: %s",
                        type(swallowedError).__name__,
                        swallowedError,
                    )
                    LOG.error(
                        "Operator swallowed stream worker failure traceback:\n%s",
                        "".join(
                            traceback.format_exception(
                                type(swallowedError),
                                swallowedError,
                                swallowedError.__traceback__,
                            )
                        ),
                    )
                    raise RuntimeError(
                        "Operator stream worker failed before stream was ready (swallowed)"
                    ) from swallowedError
                LOG.debug(
                    "Operator stream worker completed without surfaced exception and without stored swallowed failure"
                )
                raise RuntimeError("Operator stream worker exited before stream was ready")

            LOG.debug(
                "Operator stream readiness wait timed out timeout_seconds=%.3f stream_task_done=%s ready_set=%s",
                timeoutSeconds,
                streamTask.done(),
                self._stream_ready.is_set(),
            )
            raise RuntimeError("Operator failed to establish publish stream")
        finally:
            if not readyTask.done():
                readyTask.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await readyTask

    async def _async_waitForReadyOrFail(self, *, timeoutSeconds: float) -> None:
        if self._stream_ready.is_set():
            return
        supervisorTask = self._stream_supervisor_task
        if supervisorTask is None:
            raise RuntimeError("Operator stream supervisor is not running")

        readyTask = asyncio.create_task(self._stream_ready.wait())
        try:
            done, _ = await asyncio.wait(
                {readyTask, supervisorTask},
                timeout=timeoutSeconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if readyTask in done and self._stream_ready.is_set():
                return
            if supervisorTask in done:
                if supervisorTask.cancelled():
                    raise RuntimeError("Operator stream supervisor stopped")
                supervisorError = supervisorTask.exception()
                if supervisorError is not None:
                    raise RuntimeError(
                        "Operator stream supervisor exited with an error"
                    ) from supervisorError
                raise RuntimeError("Operator stream supervisor exited")
            raise RuntimeError(
                f"Operator publish stream is reconnecting and not ready within {timeoutSeconds:.3f}s"
            )
        finally:
            if not readyTask.done():
                readyTask.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await readyTask

    async def async_runUntilStopped(self, uri: str) -> None:
        """Connect to the sidecar and block until the operator stream terminates."""

        try:
            await self.async_connect(uri)
            LOG.info(f"{self.__class__.__name__} connected to {uri}")
            await self.async_waitUntilTerminated()
        finally:
            with contextlib.suppress(Exception):
                await self.async_shutdown()

    async def async_onStart(self) -> None:
        """Hook invoked once the Operator finishes connecting to the sidecar."""
        LOG.debug("Operator started")
        return None

    def _invokeOnStart(self) -> None:
        try:
            result = self.async_onStart()
        except Exception:  # pragma: no cover - allow subclasses to raise synchronously
            LOG.exception("Operator.onStart raised an error")
            return

        if inspect.isawaitable(result):
            loop = asyncio.get_running_loop()

            async def _async_awaitOnStart(task_result) -> None:
                try:
                    await task_result
                except asyncio.CancelledError:  # pragma: no cover - cooperative shutdown
                    raise
                except Exception:
                    LOG.exception("Operator.onStart coroutine failed")
                finally:
                    current = asyncio.current_task()
                    if current is self._on_start_task:
                        self._on_start_task = None

            self._on_start_task = loop.create_task(_async_awaitOnStart(result))
        else:
            self._on_start_task = None

    async def async_scatter(
        self,
        *,
        output_port: str,
        messages: Mapping[str, tuple[Optional[MessageContext], Message]],
        master_context: Optional[MessageContext] = None,
        timeout_ms: Optional[int] = None,
    ) -> None:
        """Publish one scatter fanout request and wait for durable ack."""
        if not isinstance(output_port, str) or not output_port:
            raise TypeError("Operator.async_scatter requires a non-empty string output port name")
        if not isinstance(messages, Mapping):
            raise TypeError("Operator.async_scatter requires `messages` to be a mapping")
        if master_context is not None and not isinstance(master_context, MessageContext):
            raise TypeError("Operator.async_scatter requires `master_context` to be MessageContext when provided")
        if timeout_ms is not None:
            if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int):
                raise TypeError("Operator.async_scatter requires `timeout_ms` to be an integer when provided")
            if timeout_ms < 0:
                raise ValueError("Operator.async_scatter requires `timeout_ms` to be >= 0")

        if self._sidecar_stub is None:
            raise RuntimeError("Operator is not connected; call async_connect() before async_scatter")
        if self._publish_upstream is None:
            raise RuntimeError("Operator publish stream is not initialized")

        scatterPorts = self.__class__._operatorPortContract()["scatter"]
        scatterSpec = scatterPorts.get(output_port)
        if scatterSpec is None:
            raise ValueError(
                f"Operator subclass '{self.__class__.__name__}' cannot scatter publish to undeclared "
                f"scatter port '{output_port}'"
            )

        declaredSubports: Dict[str, dict[str, Any]] = scatterSpec["egress"]
        declaredSubportNames = set(declaredSubports.keys())
        providedSubportNames = set(messages.keys())
        missingSubports = sorted(declaredSubportNames - providedSubportNames)
        extraSubports = sorted(providedSubportNames - declaredSubportNames)
        if missingSubports or extraSubports:
            raise ValueError(
                f"Operator.async_scatter requires exactly the declared scatter subports for '{output_port}'; "
                f"missing={missingSubports} extra={extraSubports}"
            )

        # One scatter consumes one slot on its scatter port, and that slot identifies the
        # complete fanout rather than any individual child. Reserved after the
        # synchronous shape validation above -- so a malformed call does not burn
        # a slot and shift every later output ID -- but before the first possible
        # suspension below, so slot ordering follows call ordering.
        scatterMasterMessageId = self._reserveOutputSlot(
            output_port=output_port,
            api_name="async_scatter",
        )

        if not self._stream_ready.is_set():
            emitReadyWaitMs = self._resolveEmitReadyWaitMs()
            await self._async_waitForReadyOrFail(timeoutSeconds=emitReadyWaitMs / 1000.0)
        if self._publish_relay is None or self._deliver_stop is None:
            raise RuntimeError("Operator publish stream is not initialized")

        resolvedMasterContext = MessageContext()
        if master_context is not None:
            resolvedMasterContext.CopyFrom(master_context)
        else:
            inheritedContext = self.currentMessageContext()
            if inheritedContext is not None:
                resolvedMasterContext.CopyFrom(inheritedContext)
        if not resolvedMasterContext.trace_id:
            resolvedMasterContext.trace_id = str(uuid.uuid4())

        scatterRequest = operator_pb2.DeliverRequest(
            port=output_port,
            message_id=scatterMasterMessageId,
        )
        scatterRequest.message_context.CopyFrom(resolvedMasterContext)
        effectiveTimeoutMs = self._scatterTimeoutMs(output_port=output_port, timeout_ms=timeout_ms)
        if effectiveTimeoutMs is not None:
            scatterRequest.scatter_payload.timeout_millis_override = effectiveTimeoutMs
            if timeout_ms:
                # Only a timeout the author set: a defaulted one is the activation's own deadline,
                # which the lease keeper already warned about.
                self._shortDeadlineWarner.check(port=output_port, kind="scatter", seconds=effectiveTimeoutMs / 1000)

        generatedChildTraceBySubport: dict[str, str] = {}
        for subportName in sorted(declaredSubportNames):
            rawScatterEntry = messages[subportName]
            if not isinstance(rawScatterEntry, tuple) or len(rawScatterEntry) != 2:
                raise TypeError(
                    "Operator.async_scatter requires each subport value to be "
                    "(message_context, protobuf_message)"
                )
            childContext, childMessage = rawScatterEntry
            if childContext is not None and not isinstance(childContext, MessageContext):
                raise TypeError(
                    f"Operator.async_scatter subport '{subportName}' requires message_context to be MessageContext"
                )
            if not isinstance(childMessage, Message):
                raise TypeError(
                    f"Operator.async_scatter subport '{subportName}' requires a protobuf Message payload"
                )

            declaredSubportSpec = declaredSubports[subportName]
            canonicalMessageTypeUrl = self._canonicalizeTypeUrl(childMessage.DESCRIPTOR.full_name)
            if canonicalMessageTypeUrl != declaredSubportSpec["type_url"]:
                raise ValueError(
                    f"Operator.async_scatter cannot publish protobuf type '{canonicalMessageTypeUrl}' "
                    f"to scatter subport '{subportName}' on '{output_port}' "
                    f"(declared type_url='{declaredSubportSpec['type_url']}')"
                )

            generatedChildTraceBySubport[subportName] = (
                childContext.trace_id if childContext is not None and childContext.trace_id else str(uuid.uuid4())
            )
            payload = AnyMessage()
            payload.Pack(childMessage)
            scatterSubportPayload = scatterRequest.scatter_payload.subport_payloads.add()
            scatterSubportPayload.subport_name = subportName
            scatterSubportPayload.payload.CopyFrom(payload)

        LOG.info(
            "Publishing scatter request output_port='%s' message_id='%s' master_trace_id='%s' "
            "subport_count=%d timeout_ms='%s' child_traces=%s",
            output_port,
            scatterRequest.message_id,
            resolvedMasterContext.trace_id,
            len(declaredSubportNames),
            timeout_ms if timeout_ms is not None else "<default>",
            generatedChildTraceBySubport,
        )

        await self._async_sendPublishRequest(
            output_port=output_port,
            publish_request=scatterRequest,
            wait_for_publish_response=True,
        )

    async def async_emit(
        self,
        *,
        output_port: str,
        message_context: Optional[MessageContext] = None,
        message: Message,
    ) -> None:
        """Publish `message` on the given `output_port` and wait for durable ack.

        Args:
            output_port: Logical port name that the message should be published to.
            message_context: Optional message context propagated with the delivery.
            message: Protobuf payload to forward to the OperatorSidecar.
        """
        await self._async_emitInternal(
            output_port=output_port,
            message_context=message_context,
            message=message,
            wait_for_publish_response=True,
        )

    async def async_emitBestEffort(
        self,
        *,
        output_port: str,
        message_context: Optional[MessageContext] = None,
        message: Message,
    ) -> None:
        """Publish `message` on the given `output_port` without waiting for ack."""
        await self._async_emitInternal(
            output_port=output_port,
            message_context=message_context,
            message=message,
            wait_for_publish_response=False,
        )

    async def _async_emitInternal(
        self,
        *,
        output_port: str,
        message_context: Optional[MessageContext],
        message: Message,
        wait_for_publish_response: bool,
    ) -> None:
        """Internal shared implementation for strict and best-effort emit APIs."""

        if not isinstance(output_port, str) or not output_port:
            raise TypeError("Operator.async_emit requires a non-empty string output port name")

        if not isinstance(message, Message):
            raise TypeError("Operator.async_emit requires a protobuf Message instance")

        if message_context is not None and not isinstance(message_context, MessageContext):
            raise TypeError("Operator.async_emit requires `message_context` to be MessageContext when provided")

        if self._sidecar_stub is None:
            raise RuntimeError("Operator is not connected; call async_connect() before async_emit()")

        if self._publish_upstream is None:
            raise RuntimeError("Operator publish stream is not initialized")

        egressPorts = self.__class__._operatorPortContract()["egress"]
        egressSpec = egressPorts.get(output_port)
        if egressSpec is None:
            raise ValueError(
                f"Operator subclass '{self.__class__.__name__}' cannot publish to undeclared "
                f"egress port '{output_port}'"
            )
        if egressSpec["serialization_format"] != _SERIALIZATION_FORMAT_PROTO:
            raise ValueError(
                f"Operator subclass '{self.__class__.__name__}' cannot publish on egress port "
                f"'{output_port}' because serialization_format='{egressSpec['serialization_format_name']}' "
                "is unsupported"
            )
        canonicalMessageTypeUrl = self._canonicalizeTypeUrl(message.DESCRIPTOR.full_name)
        if canonicalMessageTypeUrl != egressSpec["type_url"]:
            raise ValueError(
                f"Operator subclass '{self.__class__.__name__}' cannot publish protobuf type "
                f"'{canonicalMessageTypeUrl}' to egress port '{output_port}' "
                f"(declared type_url='{egressSpec['type_url']}')"
            )

        # Reserve the slot before the first possible suspension below, so that
        # slot ordering follows the order the handler made its calls rather than
        # the order the event loop happened to resume them.
        outputMessageId = self._reserveOutputSlot(
            output_port=output_port,
            api_name="async_emitBestEffort" if not wait_for_publish_response else "async_emit",
        )

        if not self._stream_ready.is_set():
            emitReadyWaitMs = self._resolveEmitReadyWaitMs()
            try:
                await self._async_waitForReadyOrFail(timeoutSeconds=emitReadyWaitMs / 1000.0)
            except Exception as exc:
                _markNotAccepted(exc)
                raise

        if self._publish_relay is None or self._deliver_stop is None:
            raise _notAccepted(RuntimeError("Operator publish stream is not initialized"))

        payload = AnyMessage()
        payload.Pack(message)

        publish_request = operator_pb2.DeliverRequest(
            port=output_port,
            payload=payload,
            message_id=outputMessageId,
        )
        resolvedMessageContext = (
            message_context
            if message_context is not None
            else self.currentMessageContext()
        )
        if resolvedMessageContext is not None:
            publish_request.message_context.CopyFrom(resolvedMessageContext)

        traceId = (
            resolvedMessageContext.trace_id
            if resolvedMessageContext is not None and resolvedMessageContext.trace_id
            else "<none>"
        )
        LOG.info(
            f"Publishing message on output_port='{output_port}' "
            f"type='{message.DESCRIPTOR.full_name}' trace_id='{traceId}'"
        )

        await self._async_sendPublishRequest(
            output_port=output_port,
            publish_request=publish_request,
            wait_for_publish_response=wait_for_publish_response,
        )

    async def _async_sendPublishRequest(
        self,
        *,
        output_port: str,
        publish_request: operator_pb2.DeliverRequest,
        wait_for_publish_response: bool,
    ) -> None:
        if self._publish_upstream is None or self._deliver_stop is None:
            raise _notAccepted(RuntimeError("Operator publish stream is not initialized"))
        if self._deliver_stop.is_set():
            raise _notAccepted(RuntimeError("Operator publish stream is closed"))
        if not publish_request.message_id:
            raise RuntimeError("operator internal error: publish request is missing message_id")
        publish_future: Optional[asyncio.Future[operator_pb2.PublishResponse]] = None
        if wait_for_publish_response:
            # Output slots are deterministic, so two publishes can legitimately
            # share a message ID. The registry is keyed by message ID, so
            # assigning over a live entry would orphan the first waiter and hang
            # it until the stream tore down. Refuse instead of losing it.
            existing_waiter = self._pending_publish_responses.get(publish_request.message_id)
            if existing_waiter is not None and not existing_waiter.done():
                raise RuntimeError(
                    f"Publish for output_port '{output_port}' is already in flight on slot "
                    f"message_id='{publish_request.message_id}'; await the first publish before "
                    "reusing the slot"
                )
            publish_future = asyncio.get_running_loop().create_future()
            self._pending_publish_responses[publish_request.message_id] = publish_future
            self._pending_publish_response_ports[publish_request.message_id] = output_port
        else:
            if publish_request.message_id in self._pending_best_effort_publish_responses:
                raise RuntimeError(
                    f"Best-effort publish for output_port '{output_port}' is already in flight on "
                    f"slot message_id='{publish_request.message_id}'"
                )
            self._pending_best_effort_publish_responses[publish_request.message_id] = output_port

        try:
            await self._publish_upstream.async_put(publish_request)
        except Exception as exc:
            _markNotAccepted(exc)
            if wait_for_publish_response:
                pending = self._pending_publish_responses.pop(publish_request.message_id, None)
                self._pending_publish_response_ports.pop(publish_request.message_id, None)
                if pending is not None and not pending.done():
                    pending.cancel()
            else:
                self._pending_best_effort_publish_responses.pop(
                    publish_request.message_id, None
                )
            raise

        if not wait_for_publish_response:
            return

        if publish_future is None:
            raise RuntimeError("operator internal error: publish response waiter was not initialized")

        try:
            publish_response = await publish_future
        except asyncio.CancelledError:
            pending = self._pending_publish_responses.pop(publish_request.message_id, None)
            self._pending_publish_response_ports.pop(publish_request.message_id, None)
            if pending is not None and not pending.done():
                pending.cancel()
            raise
        except Exception as exc:
            raise _notAccepted(
                RuntimeError(
                    f"Publish failed for output_port '{output_port}' message_id='{publish_request.message_id}'"
                )
            ) from exc

        if publish_response.port != output_port:
            raise RuntimeError(
                f"Publish response for message_id='{publish_request.message_id}' named unexpected "
                f"port='{publish_response.port}' (expected '{output_port}')"
            )

        isDuplicate = (
            publish_response.error.code == _GOOGLE_RPC_CODE_ALREADY_EXISTS
            and publish_response.disposition
            in (
                operator_pb2.PUBLISH_DISPOSITION_UNSPECIFIED,
                operator_pb2.PUBLISH_DISPOSITION_DUPLICATE,
            )
        )
        if isDuplicate:
            # The framework assigned this request to a deterministic logical
            # slot, so OpNet reporting the slot as already taken means an earlier
            # attempt of this same invocation already published it. That is
            # idempotent success: returning normally lets the replayed handler
            # finish and ack its input.
            self._publish_replay_acceptance_count += 1
            if "already completed on gatherer_key=" in publish_response.error.message:
                self._publish_gatherer_reply_replay_count += 1
            # Running totals ride along on the replay line so an external
            # observer can read both counters at the moment a replay happens,
            # without a per-publish INFO log for the common case.
            LOG.info(
                "Publish accepted as replay output_port='%s' message_id='%s' "
                "acceptance=duplicate original_acceptances=%d replay_acceptances=%d "
                "detail='%s'",
                output_port,
                publish_request.message_id,
                self._publish_original_acceptance_count,
                self._publish_replay_acceptance_count,
                publish_response.error.message or "<none>",
            )
            return

        isObsolete = (
            publish_response.error.code == _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED
            and publish_response.disposition
            == operator_pb2.PUBLISH_DISPOSITION_OBSOLETE
        )
        if isObsolete:
            if (
                "child_token=" in publish_response.error.message
                and "expired on gatherer_key=" in publish_response.error.message
            ):
                self._publish_obsolete_count += 1
            LOG.debug(
                "Publish completed as obsolete output_port='%s' message_id='%s' "
                "disposition=obsolete obsolete_count=%d detail='%s'",
                output_port,
                publish_request.message_id,
                self._publish_obsolete_count,
                publish_response.error.message or "<none>",
            )
            return

        if publish_response.error.code != 0:
            if (
                "child_token=" in publish_response.error.message
                and "does not exist on gatherer_key=" in publish_response.error.message
            ):
                self._publish_unknown_child_token_count += 1
            publishError = RuntimeError(
                f"Publish failed for output_port '{output_port}' message_id='{publish_request.message_id}' "
                f"(code={publish_response.error.code}): {publish_response.error.message}"
            )
            if publish_response.error.code != promise_api.GOOGLE_RPC_CODE_INVALID_ARGUMENT:
                _markNotAccepted(publishError)
            raise publishError

        self._publish_original_acceptance_count += 1
        LOG.debug(
            "Publish accepted output_port='%s' message_id='%s' acceptance=original",
            output_port,
            publish_request.message_id,
        )

    async def _async_promiseCall(
        self, request: operator_pb2.PromiseRequest
    ) -> operator_pb2.PromiseResponse:
        """Send one Promise command or read through the sidecar's Promise RPC.

        The sidecar sets the connection and forwards the operation to the
        substrate. The substrate's code and message come back in
        `response.error`. An AwaitFuture call gets a deadline of its
        `timeout_millis` plus one second; every other call gets the time left to
        the current activation's deadline, and none outside an activation or
        when it has no deadline.
        """

        if self._sidecar_stub is None:
            raise RuntimeError("Operator is not connected; call async_connect() before a Promise call")
        timeoutSeconds: Optional[float] = None
        if request.WhichOneof("op") == "await_future":
            timeoutSeconds = request.await_future.timeout_millis / 1000.0 + 1.0
        else:
            timeoutSeconds = self._activationTimeLeftSeconds()
        try:
            return await self._sidecar_stub.Promise(request, timeout=timeoutSeconds)
        except Exception as exc:
            if _isPromiseCallNotAccepted(exc):
                _markNotAccepted(exc)
            raise

    async def _async_promiseResult(
        self,
        request: operator_pb2.PromiseRequest,
        *,
        carriesEpoch: bool,
    ):
        """Send one Promise operation and return its result, raising on a non-OK code."""

        response = await self._async_promiseCall(request)
        try:
            promise_api.raiseForStatus(response.error, carriesEpoch=carriesEpoch)
        except PromiseError as exc:
            if exc.code in SIDECAR_TRANSPORT_CODES:
                _markNotAccepted(exc)
            raise
        return response.result

    def kv(self, name: str) -> KvStore:
        """Return the KV store this operator declares as `name` (dataflow model section 6.1).

        Every replica of the operator shares the store. Its operations go through
        the sidecar, which holds the store's handle. Raises `ValueError` when the
        class's `@operator_ports` `kv` section does not declare `name`.
        """

        declared = self.__class__._operatorPortContract()["kv"]
        if name not in declared:
            raise ValueError(
                f"Operator subclass '{self.__class__.__name__}' declares no KV store '{name}'; "
                f"its @operator_ports kv section declares {list(declared)}"
            )
        store = self._kv_stores.get(name)
        if store is None:
            store = KvStore(name=name, call=self._async_kvCall, onNotAccepted=self._kvNotAccepted)
            self._kv_stores[name] = store
        return store

    async def _async_kvCall(self, request: operator_pb2.KvRequest) -> operator_pb2.KvResponse:
        """Send one KV operation through the sidecar's Kv RPC (sidecar design section 13.5)."""

        if self._sidecar_stub is None:
            raise RuntimeError("Operator is not connected; call async_connect() before a KV operation")
        try:
            # Bounded by the activation's deadline, like a Promise command.
            return await self._sidecar_stub.Kv(request, timeout=self._activationTimeLeftSeconds())
        except Exception as exc:
            # No answer from the KV: the redelivery tries again.
            self._kvNotAccepted(exc)
            raise

    def _kvNotAccepted(self, exc: BaseException) -> None:
        """Tag a KV infrastructure failure as not accepted, as a Promise command's is.

        A service handler that lets it escape nacks its delivery; inside a
        Promise task the delivery is nacked and the task's Promise stays pending.
        """

        _markNotAccepted(exc)
        taskRun = self._PROMISE_TASK_RUN_VAR.get()
        if taskRun is not None:
            taskRun.callNotAccepted = True

    async def async_makePromise(
        self, task: Optional[TaskCall] = None, *, key: Optional[str] = None
    ) -> tuple[Promise, Future]:
        """Create a Promise root and its Future (ActGraph dataflow model section 5).

        With a task, the root's task is delivered on the Promise task port and
        the task settles the Promise. With no task, the caller holds the only
        write side and settles it itself. The root id derives from the
        current delivery's message id and a per-delivery ordinal, so a
        redelivery gets the same root back with `replayed=True`.

        With `key` (1 to 512 bytes of UTF-8), the root id derives from the
        current delivery's message id and the key instead (Promise state design
        section 3, kind=keyed), and no ordinal is used: a create with the same
        key in a redelivery gets the same root back whatever other Promises the
        handler created before it.

        In a delivery with a deadline, every root takes that deadline, with or
        without a task. A root with no task in its tree is reclaimed once the
        deadline passes (Promise state design section 8, Deadline reclaim):
        `async_awaitFuture` then raises `PromiseError` ("already reclaimed"),
        not `PromiseFailedError`, and a late fulfil is answered `obsolete`. A
        root with a task never expires this way; a task delivery past the
        deadline is dropped instead, and its node fails `DROPPED`.
        """

        if self._PROMISE_TASK_RUN_VAR.get() is not None:
            raise PromiseError(_PROMISE_TASK_SCOPE_MESSAGE)
        if task is not None and not isinstance(task, TaskCall):
            raise TypeError("Operator.async_makePromise requires a TaskCall made by calling a registered task")
        invocationContext = self._INVOCATION_OUTPUT_CONTEXT_VAR.get()
        if invocationContext is None:
            raise RuntimeError(
                "Operator.async_makePromise was called outside a delivery, which has no activation id"
            )
        if key is not None and (
            not isinstance(key, str) or not key or len(key.encode("utf-8")) > _PROMISE_EXPLICIT_KEY_MAX_BYTES
        ):
            raise ValueError(
                f"Operator.async_makePromise key must be a str of 1 to {_PROMISE_EXPLICIT_KEY_MAX_BYTES} UTF-8 bytes"
            )
        request = operator_pb2.PromiseRequest()
        request.create.activation_id = invocationContext.idempotencyRoot
        # Every root takes the creating activation's deadline (dataflow model
        # section 6); what it does past it is in the docstring.
        deadline = self._activationDeadlineUnixMicros()
        if deadline is not None:
            request.create.deadline_unix_micros = deadline
        if key is None:
            # Reserved before the first suspension, so ordinals follow call order.
            ordinal = invocationContext.reservePromiseOrdinal()
            request.create.ordinal = ordinal
        else:
            # A keyed root takes no ordinal, so it leaves the ordinals of the
            # handler's other creates unchanged.
            ordinal = 0
            request.create.explicit_key = key
        if task is not None:
            request.create.task_spec = task.spec()
        result = await self._async_promiseResult(request, carriesEpoch=False)
        LOG.info(
            f"Promise created root_id={result.root_id} activation_id={invocationContext.idempotencyRoot} "
            f"ordinal={ordinal} keyed={key is not None} task={task.task.name if task is not None else '<none>'} "
            f"replayed={result.replayed} obsolete={result.obsolete}"
        )
        if result.obsolete and self._SERVICE_RUN_VAR.get() is not None:
            # The callee root is cancelled or settled (Promise state design section 5).
            raise PromiseFailedError(
                "the call this service handler runs for was cancelled or already settled",
                kind=PromiseErrorKind.CANCELLED,
            )
        return (
            Promise(
                rootId=result.root_id,
                index=0,
                epoch=0,
                replayed=result.replayed,
                obsolete=result.obsolete,
            ),
            Future(rootId=result.root_id, replayed=result.replayed, obsolete=result.obsolete),
        )

    async def async_fulfillPromise(self, promise: Promise, value: PromiseValue) -> PromiseCallResult:
        """Record `value` as the Promise's outcome.

        `value` is a protobuf message, a `PromiseBlobRef` the caller already
        stored, or None.
        """

        if not isinstance(promise, Promise):
            raise TypeError("Operator.async_fulfillPromise requires a Promise")
        request = operator_pb2.PromiseRequest()
        request.fulfill.root_id = promise.rootId
        request.fulfill.index = promise.index
        request.fulfill.epoch = promise.epoch
        request.fulfill.value.CopyFrom(promise_api.encodeValue(value))
        result = await self._async_ownPromiseResult(promise, request)
        return PromiseCallResult(accepted=result.accepted, replayed=result.replayed, obsolete=result.obsolete)

    async def async_failPromise(self, promise: Promise, error: BaseException | str) -> PromiseCallResult:
        """Record `error` as the Promise's outcome."""

        if not isinstance(promise, Promise):
            raise TypeError("Operator.async_failPromise requires a Promise")
        request = operator_pb2.PromiseRequest()
        request.fail.root_id = promise.rootId
        request.fail.index = promise.index
        request.fail.epoch = promise.epoch
        request.fail.error.CopyFrom(promise_api.encodeError(error))
        result = await self._async_ownPromiseResult(promise, request)
        return PromiseCallResult(accepted=result.accepted, replayed=result.replayed, obsolete=result.obsolete)

    async def async_cancelFuture(self, future: Future, reason: Optional[str] = None) -> PromiseCallResult:
        """Cancel the Future's root: every pending node becomes cancelled."""

        if not isinstance(future, Future):
            raise TypeError("Operator.async_cancelFuture requires a Future")
        request = operator_pb2.PromiseRequest()
        request.cancel.root_id = future.rootId
        request.cancel.reason = reason or ""
        result = await self._async_promiseResult(request, carriesEpoch=False)
        return PromiseCallResult(accepted=False, replayed=False, obsolete=result.obsolete)

    async def async_retireFuture(self, future: Future) -> PromiseCallResult:
        """Release the Future so its tree can be reclaimed once it is terminal."""

        if not isinstance(future, Future):
            raise TypeError("Operator.async_retireFuture requires a Future")
        request = operator_pb2.PromiseRequest()
        request.retire.root_id = future.rootId
        result = await self._async_promiseResult(request, carriesEpoch=False)
        return PromiseCallResult(accepted=False, replayed=False, obsolete=result.obsolete)

    async def async_call(
        self,
        callPort: str,
        request: Message,
        *,
        timeout: Optional[float] = None,
    ) -> Message:
        """Call the SERVICE port that `callPort` is connected to and return its response.

        Equivalent to `async_startCall` followed by `async_awaitFuture` on the
        returned Future (ActGraph dataflow model section 7.3). Raises
        `PromiseFailedError` with the failure's kind when the call fails, and
        `CallDeadlockError` when the deadlock detector aborted it.
        """

        future = await self.async_startCall(callPort, request, timeout=timeout)
        return await self.async_awaitFuture(future)

    async def async_startCall(
        self,
        callPort: str,
        request: Message,
        *,
        timeout: Optional[float] = None,
    ) -> Future:
        """Start a durable call on the declared CALL port `callPort` and return its Future.

        `request` must be the port's declared request message. The call's
        caller root id derives from the current activation and the same
        ordinal counter as `async_makePromise`, so a redelivery re-issues the
        same calls and gets their stored outcomes. Its deadline is the earlier
        of `timeout` seconds from now and the current activation's deadline.
        Await the Future with `async_awaitFuture`, which returns the response.
        Calls may be made from any activation that may create Promises:
        ingress, gather and service activations.
        `timeout` must be finite and positive, and now plus `timeout` must
        fit int64 microseconds. When the state machine refuses
        the call as obsolete, a service handler gets `PromiseFailedError` with
        kind CANCELLED (the call it runs for was cancelled or settled); any
        other activation gets `PromiseError` (the caller root id was reclaimed
        or its call delivery id already used).
        """

        if self._PROMISE_TASK_RUN_VAR.get() is not None:
            raise PromiseError(_PROMISE_TASK_SCOPE_MESSAGE)
        callSpec = self.__class__._operatorPortContract()["call"].get(callPort)
        if callSpec is None:
            raise ValueError(
                f"Operator.async_startCall: '{callPort}' is not declared in the call section of "
                f"{self.__class__.__name__}'s @operator_ports"
            )
        if not isinstance(request, Message):
            raise TypeError("Operator.async_startCall requires a protobuf message request")
        requestTypeUrl = self._canonicalizeTypeUrl(request.DESCRIPTOR.full_name)
        if requestTypeUrl != callSpec["request"]["type_url"]:
            raise TypeError(
                f"call port '{callPort}' takes {callSpec['request']['type_url']}, got {requestTypeUrl}"
            )
        if timeout is not None and not (
            math.isfinite(timeout)
            and timeout > 0
            and int(time.time() * 1_000_000) + int(timeout * 1_000_000) <= _INT64_MAX
        ):
            raise ValueError(
                "Operator.async_startCall timeout must be finite positive seconds whose deadline fits "
                f"int64 microseconds, got {timeout}"
            )
        invocationContext = self._INVOCATION_OUTPUT_CONTEXT_VAR.get()
        if invocationContext is None:
            raise RuntimeError(
                "Operator.async_startCall was called outside a delivery, which has no activation id"
            )
        if timeout is not None:
            self._shortDeadlineWarner.check(port=callPort, kind="startCall", seconds=timeout)
        # Reserved before the first suspension, so ordinals follow call order.
        ordinal = invocationContext.reservePromiseOrdinal()
        deadlineUnixMicros = self._callDeadlineUnixMicros(timeout)
        promiseRequest = operator_pb2.PromiseRequest(call_port=callPort)
        promiseRequest.create_call.activation_id = invocationContext.idempotencyRoot
        promiseRequest.create_call.ordinal = ordinal
        packedRequest = AnyMessage()
        packedRequest.Pack(request)
        promiseRequest.create_call.request = packedRequest.SerializeToString(deterministic=True)
        if deadlineUnixMicros is not None:
            promiseRequest.create_call.deadline_unix_micros = deadlineUnixMicros
        result = await self._async_promiseResult(promiseRequest, carriesEpoch=False)
        LOG.info(
            f"Call created root_id={result.root_id} call_port={callPort} "
            f"activation_id={invocationContext.idempotencyRoot} ordinal={ordinal} "
            f"deadline_unix_micros={deadlineUnixMicros} replayed={result.replayed} obsolete={result.obsolete}"
        )
        if result.obsolete:
            if self._SERVICE_RUN_VAR.get() is not None:
                # The callee root is cancelled or settled (Promise state design section 5).
                raise PromiseFailedError(
                    f"call on port '{callPort}' was refused: the call this service handler runs for "
                    "was cancelled or already settled",
                    kind=PromiseErrorKind.CANCELLED,
                )
            raise PromiseError(
                f"call on port '{callPort}' was refused as obsolete: its caller root id "
                f"root_id={result.root_id or '<none>'} was already reclaimed, or its call delivery id was already used"
            )
        return Future(rootId=result.root_id, replayed=result.replayed, obsolete=result.obsolete)

    def _callDeadlineUnixMicros(self, timeout: Optional[float]) -> Optional[int]:
        """The earlier of `timeout` seconds from now and the current activation's deadline, or None."""

        deadlines: list[int] = []
        if timeout is not None:
            deadlines.append(int(time.time() * 1_000_000) + int(timeout * 1_000_000))
        activationDeadline = self._activationDeadlineUnixMicros()
        if activationDeadline is not None:
            deadlines.append(activationDeadline)
        return min(deadlines) if deadlines else None

    def _scatterTimeoutMs(self, *, output_port: str, timeout_ms: Optional[int]) -> Optional[int]:
        """The gather timeout a scatter sends: `timeout_ms`, clipped to the activation's deadline.

        With no `timeout_ms` (or 0) it is the time left to the activation's
        deadline, so the gather lives exactly as long as the activation that
        waits for it. A longer `timeout_ms` is clipped, with an INFO line.
        Outside an activation with a deadline, `timeout_ms` is sent as given
        and the gatherer's own default applies when there is none.
        """

        activationLeftSeconds = self._activationTimeLeftSeconds()
        if activationLeftSeconds is None:
            return timeout_ms or None
        activationLeftMs = max(int(activationLeftSeconds * 1000), 1)
        if not timeout_ms:
            return activationLeftMs
        if timeout_ms > activationLeftMs:
            LOG.info(
                f"Scatter on port '{output_port}' timeout_ms={timeout_ms} clipped to the activation's "
                f"deadline, {activationLeftMs} ms away"
            )
            return activationLeftMs
        return timeout_ms

    def _activationTimeLeftSeconds(self) -> Optional[float]:
        """Seconds left to the current activation's deadline, or None when it has none.

        At least a millisecond, so a call made at the deadline fails at once
        with DEADLINE_EXCEEDED rather than being sent with no deadline.
        """

        deadline = self._activationDeadlineUnixMicros()
        if deadline is None:
            return None
        return max((deadline - int(time.time() * 1_000_000)) / 1_000_000, 0.001)

    def _activationDeadlineUnixMicros(self) -> Optional[int]:
        """The current activation's deadline in Unix microseconds, or None when it has none."""

        messageContext = self._MESSAGE_CONTEXT_VAR.get()
        if messageContext is not None and messageContext.HasField("deadline_ts"):
            return messageContext.deadline_ts
        return None

    async def async_awaitFuture(
        self,
        future: Future,
        *,
        timeout: Optional[float] = None,
    ) -> PromiseValue:
        """Wait until the Future's root is terminal, and return its value.

        The wait holds the current delivery; the relay keeps extending its ack
        window meanwhile. Returns the root's value. Raises `PromiseFailedError` when the answer
        is an error, a dropped task, or a cancelled node, and `TimeoutError`
        when `timeout` seconds pass first. The error's `kind` says why it
        failed; a call the deadlock detector aborted raises its subclass
        `CallDeadlockError`. The read is idempotent, so a read that runs past
        its deadline, or that the sidecar answers with a transport code
        (`sidecar_codes.SIDECAR_TRANSPORT_CODES`, as during a leader
        election), is read again in place, backing off from 0.2 s to 2 s and
        never past `timeout`. Transport failures alone never give the
        delivery back: a new leader keeps held deliveries for a lease from its
        start, so the read waits the outage out, bounded by `timeout` and, in
        an activation, by its deadline, at which the lease keeper cancels the
        handler and the delivery is not accepted. Inside a delivery, each read
        names that delivery so the sidecar can register the wait. A task may
        not call this.
        """

        if self._PROMISE_TASK_RUN_VAR.get() is not None:
            raise PromiseError(_PROMISE_TASK_SCOPE_MESSAGE)
        if not isinstance(future, Future):
            raise TypeError("Operator.async_awaitFuture requires a Future")
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + max(timeout, 0.0)
        # The number of transport failures in the current run of them.
        transportFailures = 0
        while True:
            sliceMillis = _PROMISE_AWAIT_SLICE_MILLIS
            if deadline is not None:
                remainingMillis = int((deadline - loop.time()) * 1000)
                if remainingMillis <= 0:
                    raise TimeoutError(f"Future root_id={future.rootId} was not ready within {timeout} seconds")
                sliceMillis = min(sliceMillis, remainingMillis)
            request = operator_pb2.PromiseRequest()
            request.await_future.root_id = future.rootId
            request.await_future.timeout_millis = sliceMillis
            delivery = self._DELIVERY_VAR.get()
            if delivery is not None:
                # Sidecar design section 13.4: the sidecar registers this wait for the deadlock detector.
                request.awaiting_port, request.await_future.awaiting_message_id = delivery
            try:
                response = await self._async_promiseCall(request)
            except (asyncio.TimeoutError, grpclib_exceptions.GRPCError) as exc:
                if isinstance(exc, grpclib_exceptions.GRPCError) and exc.status != GrpcStatus.DEADLINE_EXCEEDED:
                    raise
                LOG.info(f"Future root_id={future.rootId} read ran past its deadline; reading again")
                await self._async_sleepBeforeAwaitRetry(deadline)
                continue
            if response.error.code in SIDECAR_TRANSPORT_CODES:
                # The sidecar's link to the substrate failed, as when its stream to a dying leader
                # finished. That says nothing about the Future, so it is never the caller's outcome.
                # A new leader gives held deliveries a full lease from its start, so the read waits
                # the outage out; the activation's deadline cancel bounds a sidecar that never recovers.
                transportFailures += 1
                LOG.info(
                    f"Future root_id={future.rootId} read failed in transport code={response.error.code}: "
                    f"{response.error.message}; reading again"
                )
                await self._async_sleepBeforeAwaitRetry(
                    deadline,
                    min(
                        _PROMISE_AWAIT_RETRY_BACKOFF_SECONDS * 2 ** (transportFailures - 1),
                        _PROMISE_AWAIT_RETRY_MAX_BACKOFF_SECONDS,
                    ),
                )
                continue
            transportFailures = 0
            promise_api.raiseForStatus(response.error, carriesEpoch=False)
            result = response.result
            if result.obsolete:
                raise PromiseError(f"Future root_id={future.rootId} was already reclaimed")
            if result.ready:
                return self._decodeFutureResult(result)

    async def _async_sleepBeforeAwaitRetry(
        self, deadline: Optional[float], delaySeconds: float = _PROMISE_AWAIT_RETRY_BACKOFF_SECONDS
    ) -> None:
        """Sleep `delaySeconds`, but not past the caller's deadline."""

        if deadline is not None:
            delaySeconds = min(delaySeconds, max(deadline - asyncio.get_running_loop().time(), 0.0))
        await asyncio.sleep(delaySeconds)

    def _decodeFutureResult(self, result) -> PromiseValue:
        """Turn a ready AwaitFuture result into a Python value (Promise state design section 7)."""

        states = multi_queue_common_pb2
        # Only the node state decides (Promise state design section 7).
        if result.node_state == states.MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED:
            raise promise_api.decodeFailure(result.outcome, cancelled=True)
        if result.node_state == states.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR:
            raise promise_api.decodeFailure(result.outcome)
        if result.node_state == states.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE:
            return promise_api.decodeValue(result.outcome, self._resolveMessageClass)
        raise PromiseError(f"Future root_id={result.root_id} is ready in non-terminal node state {result.node_state}")

    async def _async_ownPromiseResult(self, promise: Promise, request: operator_pb2.PromiseRequest):
        """Send a fulfill or fail, and note when it settled the running task's own Promise.

        Inside a task, a command on any other Promise raises `PromiseError`,
        and so does one on its own Promise once the task was cancelled at its
        delivery's deadline. The task counts as settled only once the command
        succeeded, so a failed command leaves the delivery to be nacked.
        """

        taskRun = self._PROMISE_TASK_RUN_VAR.get()
        if taskRun is not None and not taskRun.isOwn(promise):
            raise PromiseError(_PROMISE_TASK_SCOPE_MESSAGE)
        if taskRun is not None and currentDeliveryDeadlinePassed():
            raise PromiseError("the Promise task was cancelled at its delivery's deadline; it settles nothing")
        own = taskRun is not None
        try:
            result = await self._async_promiseResult(request, carriesEpoch=True)
        except StalePromiseError:
            if own:
                taskRun.superseded = True
            raise
        except Exception as exc:
            if own and _isPromiseCallNotAccepted(exc):
                taskRun.callNotAccepted = True
            raise
        if own:
            taskRun.settled = True
        return result

    async def _async_runPromiseTask(self, request: operator_pb2.DeliverRequest) -> Result:
        """Run one task delivery from the Promise task port (ActGraph dataflow model section 6).

        Resolves the node first. A terminal node, a cancelled or reclaimed
        root, or a stale epoch acks without running user code (ActGraph
        dataflow model section 6). Otherwise runs the registered task with its
        Promise and settles the Promise from its return value or error if the
        task did not.
        """

        delivery = multi_queue_common_pb2.MultiQueuePromiseTaskDelivery()
        if not request.payload.Unpack(delivery):
            reason = (
                f"Promise task delivery message_id={request.message_id} has payload type "
                f"'{request.payload.type_url}'"
            )
            # A nack lets the substrate's attempt cap drop the delivery and fail its node.
            LOG.error(f"{reason}; returning NACK")
            return Result(ok=False, message=reason)
        epoch = request.delivery_attempt
        promise = Promise(rootId=delivery.root_id, index=delivery.index, epoch=epoch)
        resolveRequest = operator_pb2.PromiseRequest()
        resolveRequest.resolve.root_id = delivery.root_id
        resolveRequest.resolve.index = delivery.index
        resolveRequest.resolve.epoch = epoch
        try:
            resolved = await self._async_promiseResult(resolveRequest, carriesEpoch=False)
        except Exception as exc:  # noqa: BLE001 - any resolve failure nacks for a retry
            LOG.warning(
                f"Promise task resolve failed root_id={delivery.root_id} index={delivery.index} "
                f"epoch={epoch}: {exc}; returning NACK"
            )
            return Result(ok=False, message=f"Promise task resolve failed: {exc}")
        if (
            resolved.obsolete
            or resolved.cancelled
            or resolved.node_state in _PROMISE_TERMINAL_NODE_STATES
            or resolved.delivery_epoch > epoch
        ):
            LOG.info(
                f"Promise task skipped root_id={delivery.root_id} index={delivery.index} epoch={epoch} "
                f"node_state={resolved.node_state} delivery_epoch={resolved.delivery_epoch} "
                f"cancelled={resolved.cancelled} obsolete={resolved.obsolete}"
            )
            return Result(ok=True)

        try:
            taskName, inputBytes = promise_api.parseTaskSpec(delivery.task_spec)
            task = self.__class__._promise_tasks.get(taskName)
            if task is None:
                raise ValueError(f"no Promise task named '{taskName}' is registered on {self.__class__.__name__}")
            message = task.inputType()
            message.ParseFromString(inputBytes)
        except Exception as exc:  # noqa: BLE001 - a bad spec fails its Promise
            LOG.error(f"Promise task spec rejected root_id={delivery.root_id} index={delivery.index}: {exc}")
            return await self._async_settlePromiseTask(promise, error=exc)

        taskRun = _PromiseTaskRun(promise)
        taskRunToken = self._PROMISE_TASK_RUN_VAR.set(taskRun)
        try:
            LOG.info(
                f"Promise task running name={task.name} root_id={delivery.root_id} "
                f"index={delivery.index} epoch={epoch}"
            )
            try:
                value = await task.func(self, promise=promise, message=message)
            except StalePromiseError as exc:
                if taskRun.settled or taskRun.superseded:
                    LOG.info(f"Promise task superseded root_id={delivery.root_id} index={delivery.index}: {exc}")
                    return Result(ok=True)
                # The stale command was for another Promise; this task's own is still pending.
                LOG.exception(f"Promise task raised name={task.name} root_id={delivery.root_id}")
                return await self._async_settlePromiseTask(promise, error=exc)
            except PromiseQuotaError as exc:
                LOG.warning(f"Promise task hit a quota root_id={delivery.root_id}: {exc}; returning NACK")
                return Result(ok=False, message=f"Promise task hit a quota: {exc}")
            except Exception as exc:  # noqa: BLE001 - a task error fails its Promise
                LOG.exception(f"Promise task raised name={task.name} root_id={delivery.root_id}")
                if taskRun.settled:
                    return Result(ok=True)
                if taskRun.callNotAccepted:
                    # The Promise is still pending, so the redelivery runs the task again.
                    LOG.warning(
                        f"Promise task command was not accepted root_id={delivery.root_id} "
                        f"index={delivery.index}: {exc}; returning NACK"
                    )
                    return Result(ok=False, message=f"Promise task command failed: {exc}")
                return await self._async_settlePromiseTask(promise, error=exc)
            if taskRun.settled:
                return Result(ok=True)
            return await self._async_settlePromiseTask(promise, value=value)
        finally:
            self._PROMISE_TASK_RUN_VAR.reset(taskRunToken)

    async def _async_settlePromiseTask(
        self,
        promise: Promise,
        *,
        value: PromiseValue = None,
        error: Optional[BaseException] = None,
    ) -> Result:
        """Fulfill or fail a task's Promise for it; a stale epoch acks, other errors nack.

        A refused value, such as one over the inline outcome limit, fails the
        Promise with the substrate's message, since a retry would be refused too.

        A task cancelled at its delivery's deadline settles nothing, whatever
        it raised or returned once cancelled: its cancellation is not an
        application outcome. The relay nacks the delivery DEADLINE_EXCEEDED.
        """

        if currentDeliveryDeadlinePassed():
            LOG.warning(
                f"Promise task cancelled at its delivery's deadline root_id={promise.rootId} "
                f"index={promise.index}; not settling its Promise"
            )
            return Result(ok=False, message="the Promise task was cancelled at its delivery's deadline")
        try:
            if error is not None:
                await self.async_failPromise(promise, error)
            else:
                await self.async_fulfillPromise(promise, value)
        except StalePromiseError as exc:
            LOG.info(f"Promise task superseded root_id={promise.rootId} index={promise.index}: {exc}")
            return Result(ok=True)
        except PromiseError as exc:
            if error is None and exc.code == promise_api.GOOGLE_RPC_CODE_INVALID_ARGUMENT:
                LOG.warning(
                    f"Promise task value refused root_id={promise.rootId} index={promise.index}: {exc}; "
                    "failing the Promise"
                )
                return await self._async_settlePromiseTask(promise, error=exc)
            LOG.warning(f"Promise task settle failed root_id={promise.rootId} index={promise.index}: {exc}")
            return Result(ok=False, message=f"Promise task settle failed: {exc}")
        except Exception as exc:  # noqa: BLE001 - any other settle failure nacks for a retry
            LOG.warning(f"Promise task settle failed root_id={promise.rootId} index={promise.index}: {exc}")
            return Result(ok=False, message=f"Promise task settle failed: {exc}")
        return Result(ok=True)

    @classmethod
    def currentMessageContext(cls) -> Optional[MessageContext]:
        """Return the current request-scoped MessageContext, if one is active."""

        return cls._MESSAGE_CONTEXT_VAR.get()

    @classmethod
    def currentDeliveryAttempt(cls) -> Optional[int]:
        """Return the delivery attempt of the delivery currently being handled.

        The sidecar copies the queue message's attempt count into the delivery:
        1 on the first delivery, higher after a redelivery. A Promise task
        handler sends it back as its delivery epoch. Returns None outside
        ingress or gather dispatch.
        """

        return cls._DELIVERY_ATTEMPT_VAR.get()

    @classmethod
    def currentMessageId(cls) -> Optional[str]:
        """Return the message ID of the delivery currently being handled.

        The value is stable across redelivery of the same input, which makes it
        the correct idempotency key to pass to external systems. Deterministic
        output slots only cover messages Lumeflow itself carries; an operator
        that charges a card or calls a third-party API remains responsible for
        passing its own idempotency key, and this is the key to pass.

        Returns None outside ingress, gather, or service dispatch.
        """

        invocationContext = cls._INVOCATION_OUTPUT_CONTEXT_VAR.get()
        if invocationContext is None:
            return None
        return invocationContext.idempotencyRoot

    @contextlib.contextmanager
    def outputIdempotencyScope(self, *, root: str) -> Iterator[None]:
        """Establish an explicit idempotency root for publishes outside dispatch.

        A publish made outside ingress or gather dispatch has no invocation to
        derive an output slot from, and the framework will not silently invent a
        random identity for it. Wrap such publishes in this scope to supply the
        root yourself, for example when publishing from `async_onStart()` or a
        background task.

        Inside the scope, per-port sequences behave exactly as they do inside a
        handler, so several emits on one port receive distinct stable slots.

        Args:
            root: Stable identifier for this logical unit of work. Reusing a root
                reuses its slots, so it must be stable across retries of the same
                work and distinct across different work.
        """

        if not isinstance(root, str) or not root:
            raise ValueError("Operator.outputIdempotencyScope requires a non-empty string root")
        token = self._INVOCATION_OUTPUT_CONTEXT_VAR.set(
            _InvocationOutputContext(idempotency_root=root)
        )
        try:
            yield
        finally:
            self._INVOCATION_OUTPUT_CONTEXT_VAR.reset(token)

    def _reserveOutputSlot(self, *, output_port: str, api_name: str) -> str:
        """Reserve this call's deterministic output slot on `output_port`.

        Must be called before the first possible suspension in a publish API, so
        that slot ordering follows call ordering rather than scheduling order.
        """

        invocationContext = self._INVOCATION_OUTPUT_CONTEXT_VAR.get()
        if invocationContext is None:
            raise RuntimeError(
                f"Operator.{api_name} was called outside ingress or gather dispatch, which has no "
                "invocation identity to derive a deterministic output slot from. Wrap the publish "
                "in Operator.outputIdempotencyScope(root=...) to supply an explicit idempotency "
                "root."
            )
        emissionSequence = invocationContext.reserveSlot(output_port=output_port)
        return _deterministicOutputMessageId(
            idempotency_root=invocationContext.idempotencyRoot,
            output_port=output_port,
            emission_sequence=emissionSequence,
        )

    def publishAcceptanceCounts(self) -> tuple[int, int]:
        """Return (original acceptances, replay acceptances) observed so far."""

        return (
            self._publish_original_acceptance_count,
            self._publish_replay_acceptance_count,
        )

    async def async_waitUntilTerminated(self) -> None:
        """Wait until the operator's publish stream has terminated."""

        stream_task = self._stream_task
        supervisorTask = self._stream_supervisor_task

        if stream_task is None and supervisorTask is None:
            raise RuntimeError("Operator.async_waitUntilTerminated requires an active connection")

        if supervisorTask is not None:
            await supervisorTask
            return

        if stream_task is not None:
            await stream_task

    async def async_shutdown(self) -> None:
        """Terminate the operator's publish stream and close any active connections."""
        LOG.debug("Operator shutdown")
        await self._async_shutdownStream()

    async def _async_shutdownStream(self) -> None:
        if self._stream_supervisor_stop is not None:
            self._stream_supervisor_stop.set()
        supervisorTask = self._stream_supervisor_task
        self._stream_supervisor_task = None

        await self._async_teardownCurrentSession(
            fullShutdown=True,
            failPendingPublishResponses=True,
            reason="Operator publish stream is shutting down before publish response was received",
        )

        if supervisorTask is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await supervisorTask

        self._stream_supervisor_stop = None
        self._stream_supervisor_failure = None
        self._connect_uri = None
        self._onStreamStateUpdated()

    async def _async_teardownCurrentSession(
        self,
        *,
        fullShutdown: bool,
        failPendingPublishResponses: bool,
        reason: str = "Operator publish stream closed before publish response was received",
    ) -> None:
        if self._deliver_stop is not None:
            self._deliver_stop.set()

        if failPendingPublishResponses:
            self._failPendingPublishResponses(reason=reason)
        self._publish_started.set()

        if fullShutdown:
            LOG.info(
                "Publish outcome totals publish_original_acceptances=%d "
                "publish_replay_acceptances=%d gatherer_reply_replay_hits=%d "
                "expired_late_reply_discards=%d unknown_child_token_failures=%d",
                self._publish_original_acceptance_count,
                self._publish_replay_acceptance_count,
                self._publish_gatherer_reply_replay_count,
                self._publish_obsolete_count,
                self._publish_unknown_child_token_count,
            )
            self._signalQueueShutdown()

        if fullShutdown and self._publish_upstream is not None:
            self._publish_upstream.close()
        if self._publish_relay is not None:
            self._publish_relay.stop()
        if self._publish_response_relay is not None:
            self._publish_response_relay.stop()
        if self._publish_relay_task is not None:
            try:
                await asyncio.wait_for(self._publish_relay_task, timeout=5)
            except asyncio.TimeoutError:
                self._publish_relay_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._publish_relay_task
            finally:
                self._publish_relay_task = None
        if self._publish_response_task is not None:
            try:
                await asyncio.wait_for(self._publish_response_task, timeout=5)
            except asyncio.TimeoutError:
                self._publish_response_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._publish_response_task
            except asyncio.CancelledError:
                # The async stream worker cancels this task during teardown.
                pass
            finally:
                self._publish_response_task = None
        if self._stream_task is not None:
            try:
                await asyncio.wait_for(self._stream_task, timeout=5)
            except asyncio.TimeoutError:
                self._stream_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._stream_task
            except grpclib_exceptions.ProtocolError:
                # Stream teardown can race with half-close and surface protocol errors.
                pass
            except asyncio.CancelledError:
                # Cancellation is expected when shutdown races with stream teardown.
                pass
            finally:
                self._stream_task = None
        if self._on_start_task is not None:
            if not self._on_start_task.done():
                self._on_start_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._on_start_task
            self._on_start_task = None

        if self._channel is not None:
            with contextlib.suppress(Exception):
                self._channel.close()
            self._channel = None
        self._sidecar_stub = None
        self._deliver_stop = None
        self._relay = None
        self._publish_relay = None
        self._publish_response_relay = None
        self._deliver_upstream = None
        if fullShutdown:
            self._publish_upstream = None
            self._pending_publish_responses = {}
            self._pending_publish_response_ports = {}
            self._pending_best_effort_publish_responses = {}
        self._stream_ready = asyncio.Event()
        self._publish_started = asyncio.Event()
        self._onStreamStateUpdated()

    def _signalQueueShutdown(self) -> None:
        if self._publish_upstream is not None:
            self._publish_upstream.close()
        if self._deliver_upstream is not None:
            self._deliver_upstream.close()

    class _DispatchDownstream(OperatorDownstream):
        """Relay downstream that hands delivered messages to operator dispatch."""

        def __init__(self, operator: "Operator") -> None:
            self._operator = operator

        async def async_putOpNetMessage(self, request: operator_pb2.DeliverRequest) -> Result:
            """Forward a sidecar delivery request into operator handler dispatch."""
            return await self._operator._async_processDeliverRequest(request)

    class _PublishUpstream(OperatorUpstream):
        """In-memory upstream queue backing the sidecar Publish stream.

        ``async_emit`` enqueues ``DeliverRequest`` payloads here. The publish
        relay consumes this queue via ``async_getOpNetMessage`` and writes each
        request onto the gRPC publish stream.
        """

        def __init__(self) -> None:
            self._queue: asyncio.Queue[Optional[operator_pb2.DeliverRequest]] = asyncio.Queue()
            self._closed = False

        async def async_getOpNetMessage(self) -> tuple[Result, operator_pb2.DeliverRequest]:
            """Return next publish request for relay consumption.

            Returns ``Result(ok=False)`` when the publish queue has been closed,
            which signals the relay loop to stop.
            """
            if self._closed:
                return Result(ok=False, message="publish stream closed"), operator_pb2.DeliverRequest()
            request = await self._queue.get()
            if request is None:
                self._closed = True
                return Result(ok=False, message="publish stream closed"), operator_pb2.DeliverRequest()
            return Result(ok=True), request

        async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
            """No-op for publish upstream; acks are handled on the deliver stream."""
            return Result(ok=True)

        async def async_reset(self, reset_id: str) -> Result:
            """No-op reset hook to satisfy the ``OperatorUpstream`` contract."""
            return Result(ok=True)

        async def async_put(self, request: operator_pb2.DeliverRequest) -> None:
            """Queue a publish request generated by ``async_emit``."""
            if self._closed:
                raise RuntimeError("publish stream closed")
            await self._queue.put(request)

        def close(self) -> None:
            """Close queue and wake relay consumers with sentinel shutdown message."""
            if not self._closed:
                self._closed = True
                with contextlib.suppress(asyncio.QueueFull):
                    self._queue.put_nowait(None)

    class _StreamDownstream(OperatorDownstream):
        """Downstream writer that sends queued publish messages to sidecar stream."""

        def __init__(
            self,
            operator: "Operator",
            stream: Stream[operator_pb2.DeliverRequest, operator_pb2.PublishResponse],
        ) -> None:
            self._operator = operator
            self._stream = stream

        async def async_putOpNetMessage(self, request: operator_pb2.DeliverRequest) -> Result:
            """Write one publish request onto the gRPC Publish stream."""
            await self._stream.send_message(request)
            if not self._operator._publish_started.is_set():
                self._operator._publish_started.set()
            return Result(ok=True)

    class _DeliverStreamUpstream(OperatorUpstream):
        """Upstream reader for sidecar-delivered input messages.

        This adapter reads ``DeliverRequest`` payloads from the sidecar Ack
        stream and forwards them into the operator dispatch relay.
        """

        def __init__(
            self,
            operator: "Operator",
            stream: Stream[operator_pb2.AckRequest, operator_pb2.DeliverRequest],
        ) -> None:
            self._operator = operator
            self._stream = stream
            self._closed = False

        async def async_getOpNetMessage(self) -> tuple[Result, operator_pb2.DeliverRequest]:
            """Read next sidecar delivery request from the Ack stream."""
            if self._closed:
                return Result(ok=False, message="deliver stream closed"), operator_pb2.DeliverRequest()
            message = await self._stream.recv_message()
            if message is None:
                self._closed = True
                if self._operator._deliver_stop is not None:
                    self._operator._deliver_stop.set()
                return Result(ok=False, message="deliver stream closed"), operator_pb2.DeliverRequest()
            return Result(ok=True), message

        async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
            """Send delivery acknowledgement back to sidecar for ``message_id``.

            The final ack of a handled service delivery carries its
            ``service_result`` (sidecar design section 13.2).
            """
            if not request.extend:
                serviceResult = self._operator._pendingServiceResults.pop((request.port, request.message_id), None)
                if serviceResult is not None and not request.HasField("error"):
                    request.service_result.CopyFrom(serviceResult)
            if self._closed or not request.message_id:
                return Result(ok=True)
            try:
                await self._stream.send_message(request)
            except Exception as exc:  # pragma: no cover - network failures
                return Result(ok=False, message=str(exc))
            return Result(ok=True)

        async def async_reset(self, reset_id: str) -> Result:
            """No-op reset hook to satisfy the ``OperatorUpstream`` contract."""
            return Result(ok=True)

        def close(self) -> None:
            """Mark deliver stream adapter as closed."""
            self._closed = True

    class _PublishResponseRelay:
        """Background reader for sidecar publish responses.

        For strict ``async_emit`` calls, responses are matched by ``message_id``
        to resolve per-message waiters. For best-effort emits, non-zero statuses
        are surfaced through ``Operator.onPublishError``.
        """

        def __init__(
            self,
            operator: "Operator",
            stream: Stream[operator_pb2.DeliverRequest, operator_pb2.PublishResponse],
        ) -> None:
            self._operator = operator
            self._stream = stream
            self._running = False

        def stop(self) -> None:
            self._running = False

        async def async_start(self) -> None:
            """Continuously read publish responses and route errors to callbacks."""
            self._running = True
            if not self._operator._publish_started.is_set():
                await self._operator._publish_started.wait()
            if not self._running:
                return
            while self._running:
                response = await self._stream.recv_message()
                if response is None:
                    break
                self._operator._handlePublishResponse(response)

    async def _async_streamWorker(self) -> None:
        """Main stream worker that coordinates publish + deliver relay loops.

        Flow:
        1. Opens ``Publish`` and ``Ack`` bidirectional streams.
        2. Sends initial ack handshake so sidecar can start delivery.
        3. Starts three relay tasks:
           - deliver relay (Ack stream -> operator dispatch),
           - publish relay (emit queue -> Publish stream),
           - publish-response relay (Publish responses -> onPublishError).
        """
        if (
            self._sidecar_stub is None
            or self._publish_upstream is None
            or self._deliver_stop is None
        ):
            LOG.debug(
                "Operator stream worker short-circuit: sidecar_stub=%s publish_upstream=%s deliver_stop=%s",
                self._sidecar_stub is not None,
                self._publish_upstream is not None,
                self._deliver_stop is not None,
            )
            self._stream_ready.set()
            return

        publish_stream = None
        ack_stream = None
        tasks: list[asyncio.Task[None]] = []
        LOG.debug("Operator stream worker startup begin")
        try:
            async with contextlib.AsyncExitStack() as exit_stack:
                publish_stream = await self._async_openStream(exit_stack, "Publish")
                LOG.info("Operator stream worker opened Publish stream")
                ack_stream = await self._async_openStream(exit_stack, "Ack")
                LOG.info("Operator stream worker opened Ack stream")

                send_initial_metadata = getattr(publish_stream, "send_initial_metadata", None)
                if callable(send_initial_metadata):
                    LOG.info("Operator stream worker sending Publish initial metadata")
                    try:
                        await send_initial_metadata()
                    except Exception:
                        LOG.exception(
                            "Operator stream worker failed sending Publish initial metadata"
                        )
                        raise

                ack_send_initial = getattr(ack_stream, "send_initial_metadata", None)
                if callable(ack_send_initial):
                    LOG.info("Operator stream worker sending Ack initial metadata")
                    try:
                        await ack_send_initial()
                    except Exception:
                        LOG.exception(
                            "Operator stream worker failed sending Ack initial metadata"
                        )
                        raise

                # Send an initial handshake on the ack stream so the sidecar
                # is permitted to start delivering messages immediately.
                try:
                    LOG.info("Operator stream worker sending initial Ack handshake")
                    await ack_stream.send_message(operator_pb2.AckRequest(message_id=""))
                except Exception:
                    LOG.exception("Operator stream worker initial Ack handshake failed")
                    raise
                LOG.info("Operator stream worker initial Ack handshake sent")

                self._deliver_upstream = self._DeliverStreamUpstream(self, ack_stream)

                deliver_relay = OperatorRelay(
                    self._deliver_upstream,
                    self._DispatchDownstream(self),
                    # Holds every delivery from its read off the stream to its
                    # final ack or nack (lease_keeper.py).
                    lease_keeper=DeliveryLeaseKeeper(
                        self._deliver_upstream.async_ack,
                        leaseMs=self._deliveryLeaseMs,
                        clock=self._leaseClock,
                        warner=self._shortDeadlineWarner,
                    ),
                    # A handler awaiting a Future holds its delivery; the task
                    # that settles the Future may arrive on this same stream.
                    # A service handler awaiting a call holds its delivery too, and a
                    # SERVICE port has its own concurrency in the sidecar
                    # (dataflow model section 7.5), so its deliveries run side by side.
                    concurrent_ports=frozenset(
                        {
                            self.PROMISE_TASK_PORT,
                            *self.__class__._operatorPortContract()["service"],
                        }
                    ),
                )
                publish_relay = OperatorRelay(self._publish_upstream, self._StreamDownstream(self, publish_stream))
                publish_response_relay = self._PublishResponseRelay(self, publish_stream)

                self._relay = deliver_relay
                self._publish_relay = publish_relay
                self._publish_response_relay = publish_response_relay

                self._stream_ready.set()
                LOG.info("Operator stream worker marked stream ready")

                deliver_task = asyncio.create_task(deliver_relay.start())
                publish_task = asyncio.create_task(publish_relay.start())
                response_task = asyncio.create_task(publish_response_relay.async_start())

                self._publish_relay_task = publish_task
                self._publish_response_task = response_task

                tasks = [deliver_task, publish_task, response_task]

                try:
                    await asyncio.gather(*tasks)
                except asyncio.CancelledError:
                    if self._deliver_stop is not None and self._deliver_stop.is_set():
                        LOG.info("Operator stream worker cancelled during shutdown.")
                    else:
                        LOG.debug("Operator stream worker cancelled unexpectedly before shutdown")
                        raise
                except grpclib_exceptions.StreamTerminatedError as streamError:
                    self._stream_worker_failure = streamError
                    LOG.info("Operator stream terminated; shutting down.")
                    LOG.debug(
                        "Operator stream worker swallowed StreamTerminatedError before/after ready state ready=%s",
                        self._stream_ready.is_set(),
                    )
                except Exception as streamError:
                    self._stream_worker_failure = streamError
                    LOG.exception("Operator stream worker encountered an error")
                    LOG.debug(
                        "Operator stream worker swallowed generic exception and will continue teardown ready=%s",
                        self._stream_ready.is_set(),
                    )
                finally:
                    deliver_relay.stop()
                    publish_relay.stop()
                    publish_response_relay.stop()
                    if self._deliver_upstream is not None:
                        self._deliver_upstream.close()
                    if self._deliver_stop is not None:
                        self._deliver_stop.set()
                    for task in tasks:
                        task.cancel()
                    for task in tasks:
                        with contextlib.suppress(asyncio.CancelledError, grpclib_exceptions.StreamTerminatedError):
                            await task
                    for stream in (publish_stream, ack_stream):
                        if stream is None:
                            continue
                        end = getattr(stream, "end", None)
                        if not callable(end):
                            continue
                        with contextlib.suppress(
                            asyncio.CancelledError,
                            grpclib_exceptions.ProtocolError,
                            grpclib_exceptions.StreamTerminatedError,
                        ):
                            await end()
        finally:
            LOG.debug(
                "Operator stream worker final cleanup begin ready_set=%s publish_stream_present=%s ack_stream_present=%s",
                self._stream_ready.is_set(),
                publish_stream is not None,
                ack_stream is not None,
            )
            self._failPendingPublishResponses(
                reason="Operator publish stream closed before publish response was received"
            )
            self._pending_best_effort_publish_responses = {}
            self._stream_ready = asyncio.Event()
            self._publish_started = asyncio.Event()
            self._deliver_upstream = None
            self._relay = None
            self._publish_relay = None
            self._publish_response_relay = None
            self._publish_relay_task = None
            self._publish_response_task = None
            self._onStreamStateUpdated()
            LOG.debug("Operator stream worker final cleanup completed")

    def _resolveEmitReadyWaitMs(self) -> int:
        readyWaitMs = _DEFAULT_OPERATOR_EMIT_READY_WAIT_MS
        readyWaitRaw = os.environ.get(_OPERATOR_EMIT_READY_WAIT_MS_ENV, "").strip()
        if readyWaitRaw:
            try:
                parsedReadyWaitMs = int(readyWaitRaw)
                if parsedReadyWaitMs >= 1:
                    readyWaitMs = parsedReadyWaitMs
                else:
                    LOG.warning(
                        "Ignoring %s=%r because it must be >= 1; using default=%d",
                        _OPERATOR_EMIT_READY_WAIT_MS_ENV,
                        readyWaitRaw,
                        _DEFAULT_OPERATOR_EMIT_READY_WAIT_MS,
                    )
            except ValueError:
                LOG.warning(
                    "Ignoring %s=%r because it is not an integer; using default=%d",
                    _OPERATOR_EMIT_READY_WAIT_MS_ENV,
                    readyWaitRaw,
                    _DEFAULT_OPERATOR_EMIT_READY_WAIT_MS,
                )
        return readyWaitMs

    def _onStreamStateUpdated(self) -> None:
        """Hook for subclasses that mirror stream state into child operators."""
        return None

    async def _async_openStream(
        self,
        exit_stack: contextlib.AsyncExitStack,
        method_name: str,
    ) -> Any:
        """Open sidecar bidirectional stream and register cleanup callbacks.

        Supports both real grpclib method handles (with ``.open()``) and test
        doubles that directly return stream-like objects.
        """

        if self._sidecar_stub is None:
            raise RuntimeError("Operator sidecar stub is not initialized")

        method = getattr(self._sidecar_stub, method_name)
        open_attr = getattr(method, "open", None)

        if callable(open_attr):
            return await exit_stack.enter_async_context(open_attr())

        stream = method()
        if inspect.isawaitable(stream):
            stream = await stream

        async_close = getattr(stream, "aclose", None)
        if callable(async_close):
            exit_stack.push_async_callback(async_close)
        else:
            close = getattr(stream, "close", None)
            if callable(close):
                exit_stack.callback(close)

        return stream

    async def _async_processDeliverRequest(self, request: operator_pb2.DeliverRequest) -> Result:
        """Decode one incoming delivery request and dispatch to handler."""
        port = request.port
        payloadEnvelope = request.WhichOneof("payload_envelope")
        payload = request.payload
        requestMessageId = request.message_id or "<none>"
        requestMessageContext: Optional[MessageContext] = None
        if (
            payloadEnvelope == "gather_payload"
            and request.gather_payload.HasField("master_message_context")
        ):
            requestMessageContext = MessageContext()
            requestMessageContext.CopyFrom(request.gather_payload.master_message_context)
        elif request.HasField("message_context"):
            requestMessageContext = MessageContext()
            requestMessageContext.CopyFrom(request.message_context)
        requestTraceId = requestMessageContext.trace_id if requestMessageContext and requestMessageContext.trace_id else "<none>"
        payloadType = payload.type_url or "<none>"
        if payloadEnvelope == "gather_payload":
            payloadType = "gather_payload"
        elif payloadEnvelope == "scatter_payload":
            payloadType = "scatter_payload"
        elif payloadEnvelope is None:
            payloadType = "<unset>"
        LOG.info(
            "Received delivery input_port='%s' message_id='%s' trace_id='%s' payload_type='%s'",
            port or "<none>",
            requestMessageId,
            requestTraceId,
            payloadType,
        )
        messageContextToken = self._MESSAGE_CONTEXT_VAR.set(requestMessageContext)
        deliveryAttemptToken = self._DELIVERY_ATTEMPT_VAR.set(request.delivery_attempt)
        # The delivery's message ID is this invocation's idempotency root. For a
        # grouped gather delivery that ID is the scatter master message ID, so a
        # gather handler that crashes after publishing but before acking reuses
        # the same downstream slots on redelivery.
        invocationOutputContext: Optional[_InvocationOutputContext] = None
        if request.message_id:
            invocationOutputContext = _InvocationOutputContext(
                idempotency_root=request.message_id
            )
        invocationOutputToken = self._INVOCATION_OUTPUT_CONTEXT_VAR.set(
            invocationOutputContext
        )
        deliveryToken = self._DELIVERY_VAR.set((port, request.message_id) if port and request.message_id else None)

        try:
            if request.obsolete:
                # Sidecar design §13.2: a call delivery the callee no longer
                # needs to run. No handler runs; the ack this result produces
                # carries no service result and acks it.
                LOG.info(
                    f"Obsolete delivery acked without a handler input_port='{port}' "
                    f"message_id='{requestMessageId}' attempt={request.delivery_attempt}"
                )
                return Result(ok=True)
            if payloadEnvelope == "service_payload":
                return await self._async_runServiceHandler(request)

            if payloadEnvelope == "gather_payload":
                gatherPorts = self.__class__._operatorPortContract()["gather"]
                gatherSpec = gatherPorts.get(port)
                if gatherSpec is None:
                    LOG.error(
                        "Problem handling gather input_port='%s' message_id='%s' trace_id='%s': "
                        "port is not declared in @operator_ports gather",
                        port or "<none>",
                        requestMessageId,
                        requestTraceId,
                    )
                    return Result(ok=False, message=f"gather input_port '{port}' is not declared")

                declaredSubports: Dict[str, dict[str, Any]] = gatherSpec["ingress"]
                declaredSubportNames = set(declaredSubports.keys())
                providedSubportNames = set(request.gather_payload.subport_payloads.keys())
                missingSubports = sorted(declaredSubportNames - providedSubportNames)
                extraSubports = sorted(providedSubportNames - declaredSubportNames)
                if missingSubports or extraSubports:
                    LOG.error(
                        "Problem handling gather input_port='%s' message_id='%s' trace_id='%s': "
                        "subport mismatch missing=%s extra=%s",
                        port or "<none>",
                        requestMessageId,
                        requestTraceId,
                        missingSubports,
                        extraSubports,
                    )
                    return Result(
                        ok=False,
                        message=(
                            f"gather input_port '{port}' has subport mismatch; "
                            f"missing={missingSubports} extra={extraSubports}"
                        ),
                    )

                unpackedBySubport: dict[str, Message] = {}
                for subportName in sorted(declaredSubportNames):
                    declaredSubportSpec = declaredSubports[subportName]
                    declaredTypeUrl = declaredSubportSpec["type_url"]
                    subportPayload = request.gather_payload.subport_payloads[subportName]
                    canonicalPayloadTypeUrl = self._canonicalizeTypeUrl(subportPayload.type_url)
                    payloadForUnpack = subportPayload
                    if subportPayload.type_url and canonicalPayloadTypeUrl != subportPayload.type_url:
                        LOG.warning(
                            "Received non-canonical gather payload type_url='%s' input_port='%s' subport='%s' "
                            "message_id='%s' trace_id='%s'; canonicalized to '%s'",
                            subportPayload.type_url,
                            port or "<none>",
                            subportName,
                            requestMessageId,
                            requestTraceId,
                            canonicalPayloadTypeUrl,
                        )
                        normalizedPayload = AnyMessage()
                        normalizedPayload.CopyFrom(subportPayload)
                        normalizedPayload.type_url = canonicalPayloadTypeUrl
                        payloadForUnpack = normalizedPayload

                    if canonicalPayloadTypeUrl and canonicalPayloadTypeUrl != declaredTypeUrl:
                        LOG.error(
                            "Problem unpacking gather message for input_port='%s' subport='%s' message_id='%s' "
                            "trace_id='%s': payload_type='%s' does not match declared_type='%s'",
                            port or "<none>",
                            subportName,
                            requestMessageId,
                            requestTraceId,
                            canonicalPayloadTypeUrl,
                            declaredTypeUrl,
                        )
                        return Result(
                            ok=False,
                            message=(
                                f"payload type '{canonicalPayloadTypeUrl}' for gather input_port '{port}' "
                                f"subport '{subportName}' does not match declared '{declaredTypeUrl}'"
                            ),
                        )

                    unpackedSubportMessage = self._tryUnpackPayload(
                        payload=payloadForUnpack,
                        identifier=declaredTypeUrl,
                    )
                    if unpackedSubportMessage is None:
                        LOG.error(
                            "Problem unpacking gather subport payload for input_port='%s' subport='%s' "
                            "message_id='%s' trace_id='%s' expected_type='%s' payload_type='%s'; "
                            "returning NACK",
                            port or "<none>",
                            subportName,
                            requestMessageId,
                            requestTraceId,
                            declaredTypeUrl,
                            canonicalPayloadTypeUrl or "<none>",
                        )
                        return Result(
                            ok=False,
                            message=(
                                f"failed to unpack gather subport '{subportName}' for input_port '{port}' as "
                                f"'{self._normalizeTypeName(declaredTypeUrl)}'"
                            ),
                        )
                    unpackedBySubport[subportName] = unpackedSubportMessage

                try:
                    LOG.info(
                        "Dispatching gather input_port='%s' message_id='%s' trace_id='%s' subport_count=%d",
                        port or "<none>",
                        requestMessageId,
                        requestTraceId,
                        len(unpackedBySubport),
                    )
                    handler_result = self.dispatchGather(
                        input_port=port,
                        message=unpackedBySubport,
                    )
                    if inspect.isawaitable(handler_result):
                        handler_result = await handler_result
                    if isinstance(handler_result, Result):
                        if handler_result.ok:
                            LOG.info(
                                "Gather handler completed input_port='%s' message_id='%s' trace_id='%s' result=ok",
                                port or "<none>",
                                requestMessageId,
                                requestTraceId,
                            )
                        else:
                            LOG.warning(
                                "Gather handler completed input_port='%s' message_id='%s' trace_id='%s' "
                                "result=error message='%s'",
                                port or "<none>",
                                requestMessageId,
                                requestTraceId,
                                handler_result.message or "<none>",
                            )
                        return handler_result
                except Exception:  # pragma: no cover - bubble unexpected handler failures via logs
                    LOG.exception(
                        "Unhandled exception in gather handler for input_port='%s'; "
                        "returning Result(ok=False) so the message is auto-nacked",
                        port or "<none>",
                    )
                    return Result(ok=False, message=f"handler for gather input_port '{port}' failed")

                LOG.info(
                    "Gather handler completed input_port='%s' message_id='%s' trace_id='%s' result=ok",
                    port or "<none>",
                    requestMessageId,
                    requestTraceId,
                )
                return Result(ok=True)

            if port == self.PROMISE_TASK_PORT and payloadEnvelope == "payload":
                return await self._async_runPromiseTask(request)

            if payloadEnvelope != "payload":
                LOG.error(
                    "Problem handling input_port='%s' message_id='%s' trace_id='%s': "
                    "unsupported payload envelope '%s'",
                    port or "<none>",
                    requestMessageId,
                    requestTraceId,
                    payloadEnvelope or "<none>",
                )
                return Result(
                    ok=False,
                    message=f"unsupported payload envelope '{payloadEnvelope or '<none>'}' for input_port '{port}'",
                )

            ingressPorts = self.__class__._operatorPortContract()["ingress"]
            ingressSpec = ingressPorts.get(port)
            if ingressSpec is None:
                LOG.error(
                    "Problem handling input_port='%s' message_id='%s' trace_id='%s': "
                    "port is not declared in @operator_ports ingress",
                    port or "<none>",
                    requestMessageId,
                    requestTraceId,
                )
                return Result(ok=False, message=f"input_port '{port}' is not declared")

            declaredTypeUrl = ingressSpec["type_url"]
            canonicalPayloadTypeUrl = self._canonicalizeTypeUrl(payload.type_url)
            payloadForUnpack = payload
            if payload.type_url and canonicalPayloadTypeUrl != payload.type_url:
                LOG.warning(
                    "Received non-canonical payload type_url='%s' input_port='%s' message_id='%s' trace_id='%s'; "
                    "canonicalized to '%s'",
                    payload.type_url,
                    port or "<none>",
                    requestMessageId,
                    requestTraceId,
                    canonicalPayloadTypeUrl,
                )
                normalizedPayload = AnyMessage()
                normalizedPayload.CopyFrom(payload)
                normalizedPayload.type_url = canonicalPayloadTypeUrl
                payloadForUnpack = normalizedPayload
            if canonicalPayloadTypeUrl and canonicalPayloadTypeUrl != declaredTypeUrl:
                LOG.error(
                    "Problem unpacking message for input_port='%s' message_id='%s' trace_id='%s': "
                    "payload_type='%s' does not match declared_type='%s'",
                    port or "<none>",
                    requestMessageId,
                    requestTraceId,
                    canonicalPayloadTypeUrl,
                    declaredTypeUrl,
                )
                return Result(
                    ok=False,
                    message=(
                        f"payload type '{canonicalPayloadTypeUrl}' for input_port '{port}' "
                        f"does not match declared '{declaredTypeUrl}'"
                    ),
                )

            unpacked_message = self._tryUnpackPayload(
                payload=payloadForUnpack,
                identifier=declaredTypeUrl,
            )
            if unpacked_message is None:
                LOG.error(
                    "Problem unpacking message to the declared type for input_port='%s' message_id='%s' "
                    "trace_id='%s' expected_type='%s' payload_type='%s'; returning NACK",
                    port or "<none>",
                    requestMessageId,
                    requestTraceId,
                    declaredTypeUrl,
                    canonicalPayloadTypeUrl or "<none>",
                )
                return Result(
                    ok=False,
                    message=(
                        f"failed to unpack message for input_port '{port}' as "
                        f"'{self._normalizeTypeName(declaredTypeUrl)}'"
                    ),
                )
            message: Message = unpacked_message

            try:
                messageType = getattr(message.DESCRIPTOR, "full_name", payload.type_url or "<unknown>")
                LOG.info(
                    "Dispatching input_port='%s' message_id='%s' trace_id='%s' message_type='%s'",
                    port or "<none>",
                    requestMessageId,
                    requestTraceId,
                    messageType,
                )
                handler_result = self.dispatch(
                    input_port=port,
                    message=message,
                )
                if inspect.isawaitable(handler_result):
                    handler_result = await handler_result
                if isinstance(handler_result, Result):
                    if handler_result.ok:
                        LOG.info(
                            "Handler completed input_port='%s' message_id='%s' trace_id='%s' result=ok",
                            port or "<none>",
                            requestMessageId,
                            requestTraceId,
                        )
                    else:
                        LOG.warning(
                            "Handler completed input_port='%s' message_id='%s' trace_id='%s' result=error message='%s'",
                            port or "<none>",
                            requestMessageId,
                            requestTraceId,
                            handler_result.message or "<none>",
                        )
                    return handler_result
            except Exception:  # pragma: no cover - bubble unexpected handler failures via logs
                message_type = getattr(message.DESCRIPTOR, "full_name", payload.type_url or "<unknown>")
                LOG.exception(
                    f"Unhandled exception in handler for input_port='{port}' "
                    f"(type={message_type}); returning Result(ok=False) so the message is auto-nacked"
                )
                return Result(ok=False, message=f"handler for input_port '{port}' failed")

            LOG.info(
                "Handler completed input_port='%s' message_id='%s' trace_id='%s' result=ok",
                port or "<none>",
                requestMessageId,
                requestTraceId,
            )
            return Result(ok=True)
        finally:
            self._DELIVERY_VAR.reset(deliveryToken)
            self._INVOCATION_OUTPUT_CONTEXT_VAR.reset(invocationOutputToken)
            self._MESSAGE_CONTEXT_VAR.reset(messageContextToken)
            self._DELIVERY_ATTEMPT_VAR.reset(deliveryAttemptToken)

    async def _async_runServiceHandler(self, request: operator_pb2.DeliverRequest) -> Result:
        """Run one service delivery as a callee activation (ActGraph dataflow model sections 7.2-7.4).

        The activation id is the delivery's message id. The handler's response,
        or its error as a `ServiceError`, is kept for the delivery's ack, which
        carries it to the sidecar as `service_result`. A delivery on an
        undeclared or unhandled port, one without a message id, or a handler
        that hit a Promise quota is nacked and redelivered.
        """

        port = request.port
        messageId = request.message_id
        serviceSpec = self.__class__._operatorPortContract()["service"].get(port)
        methodName = getattr(self.__class__, "_service_handlers", {}).get(port)
        if serviceSpec is None or methodName is None or not messageId:
            reason = (
                f"service delivery on port '{port}' message_id='{messageId or '<none>'}' has no declared "
                "SERVICE port with an Operator.on_service handler, or no message id"
            )
            LOG.error(f"{reason}; returning NACK")
            return Result(ok=False, message=reason)

        serviceResult = operator_pb2.ServiceResult()
        requestTypeUrl = serviceSpec["request"]["type_url"]
        payload = request.service_payload.request
        serviceRequest: Optional[Message] = None
        if self._canonicalizeTypeUrl(payload.type_url) == requestTypeUrl:
            serviceRequest = self._tryUnpackPayload(payload=payload, identifier=requestTypeUrl)
        if serviceRequest is None:
            # The request will never decode, so a redelivery cannot help.
            self._setServiceError(
                serviceResult,
                kind=PromiseErrorKind.APPLICATION,
                errorType="TypeError",
                message=f"service port '{port}' takes {requestTypeUrl}, got '{payload.type_url}'",
            )
            LOG.error(f"Service request rejected port={port} message_id={messageId}: {serviceResult.error.message}")
            self._pendingServiceResults[(port, messageId)] = serviceResult
            return Result(ok=True)

        handler = getattr(self, methodName)
        serviceToken = self._SERVICE_RUN_VAR.set(port)
        try:
            LOG.info(f"Service handler running port={port} message_id={messageId} attempt={request.delivery_attempt}")
            response = await handler(serviceRequest)
            responseTypeUrl = serviceSpec["response"]["type_url"]
            if not isinstance(response, Message) or (
                self._canonicalizeTypeUrl(response.DESCRIPTOR.full_name) != responseTypeUrl
            ):
                raise TypeError(
                    f"service handler for port '{port}' must return {responseTypeUrl}, got {type(response).__name__}"
                )
            serviceResult.response.Pack(response)
            LOG.info(f"Service handler returned port={port} message_id={messageId}")
        except PromiseQuotaError as exc:
            LOG.warning(f"Service handler hit a quota port={port} message_id={messageId}: {exc}; returning NACK")
            return Result(ok=False, message=f"service handler hit a quota: {exc}")
        except PromiseFailedError as exc:
            # Dataflow model section 7.4: the failure keeps its kind, type name, and message.
            self._setServiceError(
                serviceResult,
                kind=exc.kind,
                errorType=exc.errorType or type(exc).__name__,
                message=exc.errorMessage,
            )
            LOG.warning(
                f"Service handler failed port={port} message_id={messageId} kind={exc.kind.name} "
                f"type={serviceResult.error.type}: {exc}"
            )
        except Exception as exc:  # noqa: BLE001 - an uncaught handler error fails the call as APPLICATION
            if _wasNotAccepted(exc):
                # Not an error of the handler: the redelivery replays and tries again.
                LOG.warning(
                    f"Service handler hit a sidecar command that was not accepted port={port} "
                    f"message_id={messageId}: {exc!r}; returning NACK"
                )
                return Result(ok=False, message=f"service handler sidecar command was not accepted: {exc}")
            self._setServiceError(
                serviceResult,
                kind=PromiseErrorKind.APPLICATION,
                errorType=type(exc).__name__,
                message=str(exc),
            )
            LOG.exception(f"Service handler raised port={port} message_id={messageId}")
        finally:
            self._SERVICE_RUN_VAR.reset(serviceToken)
        self._pendingServiceResults[(port, messageId)] = serviceResult
        return Result(ok=True)

    @staticmethod
    def _setServiceError(
        serviceResult: operator_pb2.ServiceResult,
        *,
        kind: PromiseErrorKind,
        errorType: str,
        message: str,
    ) -> None:
        serviceResult.error.kind = int(kind)
        serviceResult.error.type = errorType
        serviceResult.error.message = promise_api.truncateErrorText(message)

    def _handlePublishResponse(self, response: operator_pb2.PublishResponse) -> None:
        has_waiting_emit = False
        if response.message_id:
            expectedPort = self._pending_publish_response_ports.get(response.message_id)
            publish_future = self._pending_publish_responses.get(response.message_id)
            if publish_future is not None and expectedPort == response.port:
                self._pending_publish_responses.pop(response.message_id, None)
                self._pending_publish_response_ports.pop(response.message_id, None)
                has_waiting_emit = True
                if not publish_future.done():
                    publish_future.set_result(response)

        matchedBestEffort = False
        if response.message_id:
            expectedBestEffortPort = self._pending_best_effort_publish_responses.get(
                response.message_id
            )
            if expectedBestEffortPort == response.port:
                matchedBestEffort = True
                self._pending_best_effort_publish_responses.pop(response.message_id, None)

        if response.error.code == 0:
            return

        if has_waiting_emit:
            return

        isDuplicate = (
            response.error.code == _GOOGLE_RPC_CODE_ALREADY_EXISTS
            and response.disposition
            in (
                operator_pb2.PUBLISH_DISPOSITION_UNSPECIFIED,
                operator_pb2.PUBLISH_DISPOSITION_DUPLICATE,
            )
        )
        if matchedBestEffort and isDuplicate:
            # Best-effort path: no waiter is registered, so this is where a
            # duplicate would otherwise surface as a publish error. It is
            # idempotent success for a framework-assigned slot, so the error hook
            # is suppressed, but the replay is still reported.
            self._publish_replay_acceptance_count += 1
            if "already completed on gatherer_key=" in response.error.message:
                self._publish_gatherer_reply_replay_count += 1
            LOG.info(
                "Best-effort publish accepted as replay port='%s' message_id='%s' "
                "acceptance=duplicate original_acceptances=%d replay_acceptances=%d "
                "detail='%s'",
                response.port,
                response.message_id or "<none>",
                self._publish_original_acceptance_count,
                self._publish_replay_acceptance_count,
                response.error.message or "<none>",
            )
            return

        isObsolete = (
            response.error.code == _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED
            and response.disposition == operator_pb2.PUBLISH_DISPOSITION_OBSOLETE
        )
        if matchedBestEffort and isObsolete:
            if (
                "child_token=" in response.error.message
                and "expired on gatherer_key=" in response.error.message
            ):
                self._publish_obsolete_count += 1
            LOG.debug(
                "Best-effort publish completed as obsolete port='%s' message_id='%s' "
                "disposition=obsolete obsolete_count=%d detail='%s'",
                response.port,
                response.message_id,
                self._publish_obsolete_count,
                response.error.message or "<none>",
            )
            return

        if (
            "child_token=" in response.error.message
            and "does not exist on gatherer_key=" in response.error.message
        ):
            self._publish_unknown_child_token_count += 1
        self.onPublishError(
            port=response.port,
            error=response.error,
        )

    def _failPendingPublishResponses(self, *, reason: str) -> None:
        if not self._pending_publish_responses:
            return
        pending_items = list(self._pending_publish_responses.items())
        self._pending_publish_responses = {}
        self._pending_publish_response_ports = {}
        for message_id, publish_future in pending_items:
            if publish_future.done():
                continue
            publish_future.set_exception(
                RuntimeError(
                    f"{reason} message_id='{message_id}'"
                )
            )

    def onPublishError(
        self,
        *,
        port: str,
        error: status_pb2.Status,
    ) -> None:
        """Handle publish errors surfaced by the OperatorSidecar stream."""

        LOG.error(
            f"Publish to port '{port}' failed "
            f"(code={error.code}): {error.message}"
        )

    @classmethod
    def _lookupDescriptor(cls, type_name: str):
        try:
            return cls._SYMBOL_DB.pool.FindMessageTypeByName(type_name)
        except KeyError:
            return None

    @classmethod
    def _resolveMessageClass(cls, type_name: str):
        try:
            return cls._SYMBOL_DB.GetSymbol(type_name)
        except KeyError:
            descriptor = cls._lookupDescriptor(type_name)
            if descriptor is None:
                return None
            return cls._MESSAGE_FACTORY.GetPrototype(descriptor)

    @classmethod
    def _candidateTypeNames(cls, identifier: str) -> list[str]:
        normalized = cls._normalizeTypeName(identifier)
        if normalized == identifier:
            return [identifier]
        return [identifier, normalized]

    @classmethod
    def _canonicalizeTypeUrl(cls, identifier: str) -> str:
        if not isinstance(identifier, str):
            return ""
        normalizedTypeName = cls._normalizeTypeName(identifier)
        if not normalizedTypeName:
            return ""
        return f"{cls._CANONICAL_ANY_TYPE_PREFIX}{normalizedTypeName}"

    @classmethod
    def _tryUnpackPayload(cls, *, payload: AnyMessage, identifier: str) -> Optional[Message]:
        for type_name in cls._candidateTypeNames(identifier):
            if not type_name:
                continue
            message_cls = cls._resolveMessageClass(type_name)
            if message_cls is None:
                continue
            candidate = message_cls()
            if payload.Unpack(candidate):
                return candidate
        return None

    @classmethod
    def _isCanonicalAnyTypeUrl(cls, type_url: str) -> bool:
        return bool(type_url) and type_url.startswith(cls._CANONICAL_ANY_TYPE_PREFIX)

    @staticmethod
    def _normalizeTypeName(identifier: str) -> str:
        if not identifier:
            return identifier
        if "/" in identifier:
            return identifier.rsplit("/", 1)[-1]
        return identifier

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        """Override to declare operator-specific CLI arguments.

        Called by runMain before parsing argv. Arguments added here are
        parsed and forwarded to __init__ as keyword arguments.
        Must not declare --sidecar-uri (already owned by runMain).
        """
        pass

    @classmethod
    def runMain(cls, argv: list[str] | None = None, *, jsonLogs: bool = True) -> None:
        """Entrypoint helper: parse argv, construct the operator, and run until stopped.

        Phase 1 extracts --sidecar-uri with parse_known_args so the default
        is resolved before defineInitArgs runs.  Phase 2 redeclares --sidecar-uri
        with the resolved default, calls defineInitArgs, then does a strict
        parse_args so unknown flags raise SystemExit(2).

        Logging is configured here, first, so that every operator emits the
        framework's own lifecycle records -- sidecar connect, stream open,
        handshake, publish outcomes -- without each operator author having to
        remember a logging.basicConfig call.  Those records are the only
        evidence of whether an operator ever connected, and they were being
        dropped for any operator that did not configure logging: the root
        logger owns no handler by default and sits at WARNING, so the
        framework's INFO records went nowhere.

        Three properties of placing it here are deliberate:

        * It lives in runMain, the entrypoint helper, and not in __init__ or at
          module import.  Importing a library must never reconfigure the root
          logger of whatever process imported it; an entrypoint owns the
          process and may.
        * configureServiceLogging sets the root level unconditionally, so it
          overrides any level an operator author set before calling runMain.
          For an entrypoint that is intended -- LUMESOF_LOG_LEVEL in the
          environment should win -- but it is a behaviour change.
        * An operator that constructs itself and drives async_runUntilStopped
          directly, bypassing runMain, is unaffected and keeps whatever logging
          its host configured.  That path is a library use, so leaving it alone
          is correct.

        The destination is one-line JSON on stdout, carrying the process's
        service identity.  Operator logs are collected by the platform's log
        agent along with every other container's, and there they are the records
        a user actually reads: a plain-text line arrives as an opaque
        `textPayload` searchable only by substring, while a JSON line arrives
        with `severity`, `message`, `service.name`, `service.instance.id`, and
        every attribute bound through `StructuredLogger` or `loggingContext` as
        its own queryable field.  That is the same destination the four platform
        binaries and the C++ sidecar already write to, so one query shape reaches
        all of them.

        `jsonLogs=False` restores the previous plain-text-on-stderr output.  It
        exists because this changes what an operator author sees in their own
        `kubectl logs` and terminal -- prose becomes one line of JSON -- and the
        author owns the entrypoint that calls runMain, so a parameter is where
        they can say so.  It is deliberately *not* an environment variable --
        which would work, since runMain reads the environment and ships in the
        wheel, and that is the problem: it would be a deployment-side switch for
        turning structure off across a whole cluster, which is the one thing
        collecting these logs exists to prevent.  The author who wants prose
        wants it in their own terminal, and the parameter reaches that without
        putting the cluster's format under a variable anyone can set.  Verbosity
        stays environment-driven either way, through LUMESOF_LOG_LEVEL.

        An operator that calls logging.basicConfig itself, before runMain, keeps
        the handler it installed: configureServiceLogging adds the JSON stdout
        handler alongside it rather than replacing it, and warns naming the
        foreign handler, because every record then reaches both and is emitted
        twice in two different shapes.  That is a working configuration, not a
        broken one, but an author who meant to own the root logger should drop
        their basicConfig call or pass `jsonLogs=False`.
        """
        serviceName = _resolveOperatorServiceName(cls.__name__)
        lumesof_logging.configureServiceLogging(
            jsonToStdout=jsonLogs,
            serviceName=serviceName,
            serviceInstanceId=_resolveOperatorServiceInstanceId(serviceName),
        )

        base_parser = argparse.ArgumentParser(add_help=False)
        base_parser.add_argument(
            "--sidecar-uri",
            default=os.environ.get("LUMEFLOW_SIDECAR_URI", "tcp://127.0.0.1:50051"),
        )
        base_args, _ = base_parser.parse_known_args(argv)
        sidecar_uri = base_args.sidecar_uri

        op_parser = argparse.ArgumentParser()
        op_parser.add_argument(
            "--sidecar-uri",
            default=sidecar_uri,
            help="gRPC target for the operator sidecar",
        )
        cls.defineInitArgs(op_parser)
        args = op_parser.parse_args(argv)

        init_kwargs = {k: v for k, v in vars(args).items() if k != "sidecar_uri"}

        async def _run() -> None:
            operator = cls(**init_kwargs)
            await operator.async_runUntilStopped(args.sidecar_uri)

        asyncio.run(_run())


@operator_ports(
    {
        "ingress": [],
        "egress": [],
    }
)
# TODO: remove this class
class CompositeOperator(Operator):
    """Composite that delegates dispatch to a list of sub-operators."""

    def __init__(self, operators: list[Operator]) -> None:
        super().__init__()
        self._operators = operators

    async def async_connect(self, uri: str, *, caCertPath: str = "") -> None:
        await super().async_connect(uri, caCertPath=caCertPath)
        self._onStreamStateUpdated()

    def _onStreamStateUpdated(self) -> None:
        super()._onStreamStateUpdated()

        publish_upstream = self._publish_upstream
        sidecar_stub = self._sidecar_stub
        publish_relay = self._publish_relay
        deliver_stop = self._deliver_stop
        stream_ready = self._stream_ready
        stream_supervisor_task = self._stream_supervisor_task
        stream_supervisor_stop = self._stream_supervisor_stop

        if (
            publish_upstream is None
            or sidecar_stub is None
        ):
            return

        for operator in self._operators:
            operator._publish_upstream = publish_upstream
            operator._sidecar_stub = sidecar_stub
            operator._publish_relay = publish_relay
            operator._deliver_stop = deliver_stop
            operator._stream_ready = stream_ready
            operator._pending_publish_responses = self._pending_publish_responses
            operator._pending_publish_response_ports = self._pending_publish_response_ports
            operator._pending_best_effort_publish_responses = (
                self._pending_best_effort_publish_responses
            )
            operator._stream_supervisor_task = stream_supervisor_task
            operator._stream_supervisor_stop = stream_supervisor_stop

    def dispatch(
        self,
        *,
        input_port: str,
        message: Message,
    ) -> Any:
        last_result: Optional[Result] = None
        has_matching_handler = False
        for op in self._operators:
            if input_port not in op.handlers():
                continue

            has_matching_handler = True
            try:
                result = op.dispatch(input_port=input_port, message=message)
            except Exception:
                # Propagate unexpected errors from sub-operators.
                raise
            if isinstance(result, Result):
                if result.ok:
                    return result
                last_result = result
                continue
            return result

        if not has_matching_handler:
            formatted_message = text_format.MessageToString(message, as_one_line=True).strip()
            if not formatted_message:
                formatted_message = "<empty>"
            LOG.warning(
                "No handler registered for input_port '%s' (type=%s, message=%s)",
                input_port,
                message.DESCRIPTOR.full_name,
                formatted_message,
            )
            return Result(ok=False, message=f"handler for input_port '{input_port}' not found in composite")

        return last_result or Result(ok=False, message=f"handler for input_port '{input_port}' not found in composite")

    def dispatchGather(
        self,
        *,
        input_port: str,
        message: Mapping[str, Message],
    ) -> Any:
        if not isinstance(input_port, str) or not input_port:
            raise TypeError("Operator.dispatchGather requires a non-empty string input port name")
        if not isinstance(message, Mapping):
            raise TypeError("Operator.dispatchGather requires a mapping of subport messages")
        for subportName, subportPayload in message.items():
            if not isinstance(subportName, str) or not subportName:
                raise TypeError("Operator.dispatchGather requires non-empty string subport names")
            if not isinstance(subportPayload, Message):
                raise TypeError("Operator.dispatchGather requires protobuf Message values")

        last_result: Optional[Result] = None
        has_matching_handler = False
        for op in self._operators:
            if input_port not in op.gatherHandlers():
                continue

            has_matching_handler = True
            try:
                result = op.dispatchGather(input_port=input_port, message=message)
            except Exception:
                raise
            if isinstance(result, Result):
                if result.ok:
                    return result
                last_result = result
                continue
            return result

        if not has_matching_handler:
            LOG.warning(
                "No gather handler registered for input_port '%s' (subport_count=%d)",
                input_port,
                len(message),
            )
            return Result(ok=False, message=f"handler for gather input_port '{input_port}' not found in composite")

        return last_result or Result(
            ok=False,
            message=f"handler for gather input_port '{input_port}' not found in composite",
        )


__all__ = ["Operator", "CompositeOperator", "operator_ports"]
