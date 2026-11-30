"""Cross-operator calls through the operator wire (ActGraph dataflow model sections 7.2-7.4).

Real operators connect over UDS to in-process fake sidecars that speak
`operator.proto` as the sidecar design section 13 specifies: `create_call`,
`cancel` and `await_future` on the Promise RPC, service deliveries on the Ack
stream, and the `service_result` the operator acks them with. The sidecars
share one fake call substrate that keeps linked caller and callee roots
(Promise state design section 5): a callee result settles the callee root and
the same step gives the caller root that outcome. Everything on the operator
side, from `async_connect` through the delivery relay, dispatch and the ack, is
the production code.
"""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
import time
import unittest
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from google.protobuf import any_pb2, duration_pb2, timestamp_pb2
from grpclib.server import Server

from lumecode.actgraph.runtime.v1.operator import operator_grpc, operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator import (
    Operator,
    _deterministicOutputMessageId,
    operator_ports,
)
from lumecode.actgraph.runtime.v1.operator.tests.fake_lease_clock import FakeLeaseClock
from lumecode.actgraph.runtime.v1.operator.promise import (
    CallDeadlockError,
    Future,
    Promise,
    PromiseError,
    PromiseErrorKind,
    PromiseFailedError,
    PromiseQuotaError,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import OpNetPayloadType, Result

_DURATION = duration_pb2.Duration.DESCRIPTOR.full_name
_TIMESTAMP = timestamp_pb2.Timestamp.DESCRIPTOR.full_name
_PENDING = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
_FULFILLED_VALUE = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE
_FULFILLED_ERROR = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR
_CANCELLED = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED
_GOOGLE_RPC_CODE_FAILED_PRECONDITION = 9
_GOOGLE_RPC_CODE_UNIMPLEMENTED = 12
_GOOGLE_RPC_CODE_ALREADY_EXISTS = 6
_GOOGLE_RPC_CODE_UNAVAILABLE = 14
_GOOGLE_RPC_CODE_INVALID_ARGUMENT = 3
_GOOGLE_RPC_CODE_CANCELLED = 1
_GOOGLE_RPC_CODE_UNKNOWN = 2
_GOOGLE_RPC_CODE_NOT_FOUND = 5
_GOOGLE_RPC_CODE_ABORTED = 10
_GOOGLE_RPC_CODE_INTERNAL = 13
_GOOGLE_RPC_CODE_DEADLINE_EXCEEDED = 4
# Every code a sidecar answer carries for a transport reason
# (`sidecar_codes.SIDECAR_TRANSPORT_CODES`), with the message a C++ sidecar
# sends with it. Spelled out here, not imported, so the test pins the set.
_TRANSPORT_FAILURES = (
    (_GOOGLE_RPC_CODE_CANCELLED, "multiplexed stream finished: CANCELLED"),
    (_GOOGLE_RPC_CODE_UNKNOWN, "multiplexed stream finished: UNKNOWN"),
    (_GOOGLE_RPC_CODE_DEADLINE_EXCEEDED, "data-plane call timed out"),
    (_GOOGLE_RPC_CODE_ABORTED, "multiplexed stream finished: ABORTED"),
    (_GOOGLE_RPC_CODE_INTERNAL, "multiplexed stream finished: INTERNAL"),
    (_GOOGLE_RPC_CODE_UNAVAILABLE, "leader required"),
)
# What the C++ sidecar answers when its multiplexed stream to the substrate
# leader finished under the operation (the GKE kill run's message).
_STREAM_FINISHED = "multiplexed stream finished: CANCELLED"
_WAIT_SECONDS = 10.0

LOG = logging.getLogger(__name__)


def setUpModule() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", force=True)


def _port(name: str, typeName: str) -> dict[str, Any]:
    return {"name": name, "serialization_format": OpNetPayloadType.PROTO, "type_url": typeName}


def _callPort(name: str, *, request: str, response: str) -> dict[str, Any]:
    return {
        "name": name,
        "request": {"serialization_format": "PROTO", "type_url": request},
        "response": {"serialization_format": "PROTO", "type_url": response},
    }


async def _waitFor(predicate: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + _WAIT_SECONDS
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.01)


@dataclass
class _Root:
    """One Promise root of the fake substrate."""

    rootId: str
    state: int = _PENDING
    outcome: multi_queue_common_pb2.MultiQueuePromiseOutcome = field(
        default_factory=multi_queue_common_pb2.MultiQueuePromiseOutcome
    )
    linkedRootId: str = ""
    changed: asyncio.Event = field(default_factory=asyncio.Event)


class _FakeCallSubstrate:
    """Linked call roots as the Promise state design section 5 specifies them.

    `CreateCall` makes the caller root and the callee root in one step and
    enqueues the call delivery; replay returns the first root with
    `replayed`; a call made by a callee activation whose root is no longer
    pending is `obsolete`. Settling or cancelling one root of a pair gives the
    other the same state and outcome.
    """

    def __init__(self) -> None:
        self.roots: dict[str, _Root] = {}
        self.callerRootByKey: dict[tuple[str, int], str] = {}
        self.deadlineByCallerRoot: dict[str, Optional[int]] = {}
        # The callee activation id (the call delivery's message id) of each callee root, and back.
        self.calleeRootByActivation: dict[str, str] = {}
        self.calleeDeliveryByCallerRoot: dict[str, str] = {}
        # The kind ("call" or "promise") each (activation_id, ordinal) was first used for.
        self.kindByKey: dict[tuple[str, int], str] = {}
        # Keys whose derived root id is reclaimed (Promise state design section 8).
        self.tombstonedKeys: set[tuple[str, int]] = set()
        self.protocolErrors: list[str] = []

    def _claimOrdinal(self, key: tuple[str, int], kind: str) -> None:
        """Root ids derive from (activation_id, ordinal, kind); one activation must never use an ordinal twice."""

        firstKind = self.kindByKey.setdefault(key, kind)
        if firstKind != kind:
            self.protocolErrors.append(f"ordinal {key} used for a {firstKind} and a {kind}")

    def createPromise(self, command: Any, *, create) -> None:
        key = (create.activation_id, create.ordinal)
        self._claimOrdinal(key, "promise")
        rootId = str(uuid.uuid5(uuid.NAMESPACE_URL, f"promise:{key[0]}:{key[1]}"))
        command.root_id = rootId
        if rootId in self.roots:
            command.replayed = True
            return
        creatorCalleeRoot = self.calleeRootByActivation.get(create.activation_id)
        if key in self.tombstonedKeys or (
            creatorCalleeRoot is not None and self.roots[creatorCalleeRoot].state != _PENDING
        ):
            command.obsolete = True
            return
        self.roots[rootId] = _Root(rootId=rootId)

    def createCall(
        self,
        command: Any,
        *,
        target: "_FakeCallSidecar",
        servicePort: str,
        createCall,
    ) -> None:
        key = (createCall.activation_id, createCall.ordinal)
        self._claimOrdinal(key, "call")
        existing = self.callerRootByKey.get(key)
        if existing is not None:
            command.root_id = existing
            command.replayed = True
            deadline = self.deadlineByCallerRoot[existing]
            if deadline is not None:
                command.deadline_unix_micros = deadline
            return
        creatorCalleeRoot = self.calleeRootByActivation.get(createCall.activation_id)
        if key in self.tombstonedKeys or (
            creatorCalleeRoot is not None and self.roots[creatorCalleeRoot].state != _PENDING
        ):
            command.obsolete = True
            return
        callerRootId = str(uuid.uuid5(uuid.NAMESPACE_URL, f"call:{key[0]}:{key[1]}"))
        calleeRootId = str(uuid.uuid5(uuid.NAMESPACE_URL, f"service:{callerRootId}"))
        deliveryId = str(uuid.uuid5(uuid.NAMESPACE_URL, f"delivery:{calleeRootId}"))
        self.roots[callerRootId] = _Root(rootId=callerRootId, linkedRootId=calleeRootId)
        self.roots[calleeRootId] = _Root(rootId=calleeRootId, linkedRootId=callerRootId)
        self.callerRootByKey[key] = callerRootId
        deadline = createCall.deadline_unix_micros if createCall.HasField("deadline_unix_micros") else None
        self.deadlineByCallerRoot[callerRootId] = deadline
        self.calleeRootByActivation[deliveryId] = calleeRootId
        self.calleeDeliveryByCallerRoot[callerRootId] = deliveryId
        delivery = operator_pb2.DeliverRequest(port=servicePort, message_id=deliveryId, delivery_attempt=1)
        delivery.service_payload.request.ParseFromString(createCall.request)
        if deadline is not None:
            delivery.message_context.deadline_ts = deadline
        target.enqueue(delivery)
        command.root_id = callerRootId
        if deadline is not None:
            command.deadline_unix_micros = deadline

    def settle(self, rootId: str, *, state: int, outcome: multi_queue_common_pb2.MultiQueuePromiseOutcome) -> bool:
        """Settle a pending root and its linked root in one step; False (obsolete) when not pending."""

        root = self.roots[rootId]
        if root.state != _PENDING:
            return False
        # A task-less Promise root has no linked root; a call root has its pair.
        linked = (self.roots[root.linkedRootId],) if root.linkedRootId else ()
        for target in (root, *linked):
            target.state = state
            target.outcome.CopyFrom(outcome)
            target.changed.set()
        return True

    def cancel(self, rootId: str) -> bool:
        return self.settle(rootId, state=_CANCELLED, outcome=multi_queue_common_pb2.MultiQueuePromiseOutcome())

    def abortCall(self, callerRootId: str, kind: int) -> bool:
        """The deadlock detector's `AbortCall`, or a dropped call delivery: fail both roots with `kind`."""

        return self.settle(
            callerRootId,
            state=_FULFILLED_ERROR,
            outcome=multi_queue_common_pb2.MultiQueuePromiseOutcome(error_kind=kind),
        )

    def isCalleePending(self, deliveryId: str) -> bool:
        # A delivery with no callee root, as one reclaimed past its tombstone, is not pending.
        rootId = self.calleeRootByActivation.get(deliveryId)
        return rootId is not None and self.roots[rootId].state == _PENDING


class _FakeCallSidecar(operator_grpc.OperatorSidecarBase):
    """An OperatorSidecar for one operator, speaking `operator.proto` as sidecar design section 13 says.

    `callTargets` maps each of the operator's CALL ports to the sidecar and
    SERVICE port its call edge reaches. A sidecar no operator connects to
    keeps its call deliveries ready, as a starved SERVICE port does.
    """

    def __init__(self, substrate: _FakeCallSubstrate, name: str) -> None:
        self._substrate = substrate
        self.name = name
        self.callTargets: dict[str, tuple[_FakeCallSidecar, str]] = {}
        self.promiseRequests: list[operator_pb2.PromiseRequest] = []
        # How many coming create_call requests to answer UNAVAILABLE.
        self.unavailableCreateCalls = 0
        # Per Promise operation ("await_future", "create_call", ...), the answers its next requests
        # get instead of being served: (google.rpc code, message), as the sidecar reports a failure.
        self.failNext: dict[str, list[tuple[int, str]]] = {}
        # The KV stores this sidecar serves, and the KV requests it received.
        self.kvStores: set[str] = set()
        self.kvRequests: list[operator_pb2.KvRequest] = []
        # The time left to each Promise and KV RPC's deadline as it arrived, by operation; None for none.
        self.rpcDeadlines: list[tuple[str, Optional[float]]] = []
        # When set, every publish is refused with this google.rpc code.
        self.publishRefusalCode = 0
        self.acks: list[operator_pb2.AckRequest] = []
        # The obsolete deliveries the operator acked (sidecar design section 13.2).
        self.obsoleteAcks: list[str] = []
        self.publishes: list[operator_pb2.DeliverRequest] = []
        self.protocolErrors: list[str] = []
        self._deliveries: asyncio.Queue[operator_pb2.DeliverRequest] = asyncio.Queue()
        self._inFlight: dict[str, operator_pb2.DeliverRequest] = {}
        self._closing = asyncio.Event()

    def close(self) -> None:
        """End the operator's streams, as a sidecar going away does."""

        self._closing.set()

    async def _async_untilClosing(self, work) -> None:
        workTask = asyncio.ensure_future(work)
        closingTask = asyncio.ensure_future(self._closing.wait())
        try:
            await asyncio.wait({workTask, closingTask}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (workTask, closingTask):
                task.cancel()
            await asyncio.gather(workTask, closingTask, return_exceptions=True)

    def enqueue(self, delivery: operator_pb2.DeliverRequest) -> None:
        self._deliveries.put_nowait(delivery)

    def createCalls(self) -> list[operator_pb2.PromiseRequest]:
        return [request for request in self.promiseRequests if request.WhichOneof("op") == "create_call"]

    def awaits(self) -> list[operator_pb2.PromiseRequest]:
        return [request for request in self.promiseRequests if request.WhichOneof("op") == "await_future"]

    def ackFor(self, messageId: str) -> Optional[operator_pb2.AckRequest]:
        final = [ack for ack in self.acks if ack.message_id == messageId and not ack.extend]
        return final[-1] if final else None

    async def Publish(self, stream) -> None:
        async def serve() -> None:
            async for publish in stream:
                # As the substrate does: a new message id is accepted, a repeated one is a duplicate.
                duplicate = any(seen.message_id == publish.message_id for seen in self.publishes)
                self.publishes.append(publish)
                response = operator_pb2.PublishResponse(port=publish.port, message_id=publish.message_id)
                if self.publishRefusalCode:
                    response.error.code = self.publishRefusalCode
                    response.error.message = "refused by the test"
                elif duplicate:
                    response.error.code = _GOOGLE_RPC_CODE_ALREADY_EXISTS
                    response.disposition = operator_pb2.PUBLISH_DISPOSITION_DUPLICATE
                else:
                    response.disposition = operator_pb2.PUBLISH_DISPOSITION_ACCEPTED
                await stream.send_message(response)

        await self._async_untilClosing(serve())

    async def Ack(self, stream) -> None:
        await self._async_untilClosing(self._async_serveAck(stream))

    async def _async_serveAck(self, stream) -> None:
        handshake = await stream.recv_message()
        if handshake is None or handshake.message_id:
            self.protocolErrors.append(f"bad Ack handshake {handshake}")
            return
        sender = asyncio.create_task(self._async_sendDeliveries(stream))
        try:
            async for ack in stream:
                await self._async_onAck(ack)
        finally:
            sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)

    async def _async_sendDeliveries(self, stream) -> None:
        while True:
            delivery = await self._deliveries.get()
            if delivery.WhichOneof("payload_envelope") == "service_payload" and not self._substrate.isCalleePending(
                delivery.message_id
            ):
                # Sidecar design section 13.2: a settled or cancelled callee root reaches the operator as
                # obsolete, with no request; the operator's ack acks it.
                LOG.info(f"{self.name} hands over obsolete service delivery {delivery.message_id}")
                obsolete = operator_pb2.DeliverRequest(
                    port=delivery.port,
                    message_id=delivery.message_id,
                    delivery_attempt=delivery.delivery_attempt,
                    obsolete=True,
                )
                delivery = obsolete
            self._inFlight[delivery.message_id] = delivery
            await stream.send_message(delivery)

    async def _async_onAck(self, ack: operator_pb2.AckRequest) -> None:
        if ack.extend:
            self.acks.append(ack)
            return
        self.acks.append(ack)
        delivery = self._inFlight.pop(ack.message_id, None)
        if delivery is None:
            self.protocolErrors.append(f"ack for unknown delivery {ack.message_id}")
            return
        if delivery.obsolete:
            if ack.HasField("service_result"):
                self.protocolErrors.append(f"service_result on obsolete delivery {ack.message_id}")
            elif ack.HasField("error"):
                self.enqueue(delivery)
            else:
                self.obsoleteAcks.append(ack.message_id)
            return
        isService = delivery.WhichOneof("payload_envelope") == "service_payload"
        if ack.HasField("service_result"):
            if not isService:
                self.protocolErrors.append(f"service_result on non-service delivery {ack.message_id}")
                return
            self._settleCallee(delivery, ack.service_result)
            return
        if ack.HasField("error"):
            if ack.error.code == _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED:
                # Past its deadline: the substrate drops it rather than redeliver.
                return
            # A nack: redeliver with the next attempt.
            redelivery = operator_pb2.DeliverRequest()
            redelivery.CopyFrom(delivery)
            redelivery.delivery_attempt += 1
            self.enqueue(redelivery)
            return
        if isService:
            self.protocolErrors.append(f"service delivery {ack.message_id} acked without a service_result")

    def _settleCallee(self, delivery: operator_pb2.DeliverRequest, result: operator_pb2.ServiceResult) -> None:
        calleeRootId = self._substrate.calleeRootByActivation[delivery.message_id]
        if result.WhichOneof("result") == "response":
            outcome = multi_queue_common_pb2.MultiQueuePromiseOutcome(
                inline_bytes=result.response.SerializeToString(deterministic=True)
            )
            self._substrate.settle(calleeRootId, state=_FULFILLED_VALUE, outcome=outcome)
            return
        error = result.error
        outcome = multi_queue_common_pb2.MultiQueuePromiseOutcome(
            error_kind=error.kind or multi_queue_common_pb2.APPLICATION,
            error_type=error.type,
            error_message=error.message,
        )
        # A replayed or obsolete fail is success (sidecar design section 13.2).
        self._substrate.settle(calleeRootId, state=_FULFILLED_ERROR, outcome=outcome)

    async def Promise(self, stream) -> None:
        request = await stream.recv_message()
        self.promiseRequests.append(request)
        self.rpcDeadlines.append(
            (request.WhichOneof("op"), stream.deadline.time_remaining() if stream.deadline is not None else None)
        )
        response = operator_pb2.PromiseResponse()
        op = request.WhichOneof("op")
        if self.failNext.get(op):
            # Answered with the sidecar's failure, the operation changes nothing in the substrate.
            response.error.code, response.error.message = self.failNext[op].pop(0)
        elif op == "create_call" and self.unavailableCreateCalls > 0:
            # A leader election: the substrate answers UNAVAILABLE and changes nothing.
            self.unavailableCreateCalls -= 1
            response.error.code = _GOOGLE_RPC_CODE_UNAVAILABLE
            response.error.message = "no leader"
        elif op == "create":
            self._substrate.createPromise(response.result, create=request.create)
        elif op == "create_call":
            target = self.callTargets.get(request.call_port)
            if target is None or request.create_call.connection_id:
                response.error.code = _GOOGLE_RPC_CODE_FAILED_PRECONDITION
                response.error.message = f"'{request.call_port}' is not a CALL port of {self.name}"
            else:
                self._substrate.createCall(
                    response.result, target=target[0], servicePort=target[1], createCall=request.create_call
                )
        elif op in ("fulfill", "fail"):
            command = getattr(request, op)
            root = self._substrate.roots.get(command.root_id)
            if root is None:
                response.result.obsolete = True
            else:
                state = _FULFILLED_VALUE if op == "fulfill" else _FULFILLED_ERROR
                response.result.accepted = self._substrate.settle(
                    command.root_id, state=state, outcome=multi_queue_common_pb2.MultiQueuePromiseOutcome()
                )
                response.result.replayed = not response.result.accepted
                response.result.root_id = command.root_id
        elif op == "resolve":
            # A Promise task's node: pending, at the epoch the delivery carries.
            response.result.node_state = _PENDING
            response.result.delivery_epoch = request.resolve.epoch
        elif op == "cancel":
            root = self._substrate.roots.get(request.cancel.root_id)
            response.result.obsolete = root is None or not self._substrate.cancel(request.cancel.root_id)
        elif op == "await_future":
            root = self._substrate.roots.get(request.await_future.root_id)
            if root is None:
                response.result.obsolete = True
            else:
                if root.state == _PENDING:
                    try:
                        await asyncio.wait_for(root.changed.wait(), request.await_future.timeout_millis / 1000.0)
                    except asyncio.TimeoutError:
                        pass
                response.result.root_id = root.rootId
                response.result.node_state = root.state
                response.result.ready = root.state != _PENDING
                response.result.cancelled = root.state == _CANCELLED
                response.result.outcome.CopyFrom(root.outcome)
        else:
            response.error.code = _GOOGLE_RPC_CODE_UNIMPLEMENTED
            response.error.message = f"the fake sidecar does not serve '{op}'"
        await stream.send_message(response)

    async def Kv(self, stream) -> None:
        request = await stream.recv_message()
        self.kvRequests.append(request)
        self.rpcDeadlines.append(("kv", stream.deadline.time_remaining() if stream.deadline is not None else None))
        response = operator_pb2.KvResponse()
        if self.failNext.get("kv"):
            response.error.code, response.error.message = self.failNext["kv"].pop(0)
        elif request.kv_name in self.kvStores and request.WhichOneof("op") == "get":
            # Every key is absent.
            response.outcome = operator_pb2.KV_OUTCOME_OK
        else:
            response.error.code = _GOOGLE_RPC_CODE_UNIMPLEMENTED
            response.error.message = "the fake sidecar serves only a get on a declared KV store"
        await stream.send_message(response)


@operator_ports(
    {
        "ingress": [_port("process", _DURATION)],
        "egress": [],
        "call": [
            _callPort("lookup", request=_DURATION, response=_TIMESTAMP),
            _callPort("parked", request=_DURATION, response=_TIMESTAMP),
        ],
    }
)
class _CallerOperator(Operator):
    """Runs the scenario a test assigns for each ingress delivery and records what it saw."""

    def __init__(self) -> None:
        super().__init__()
        self.scenario: Callable[["_CallerOperator", duration_pb2.Duration], Any] = _callLookup
        self.outcomes: list[Any] = []

    @Operator.on_ingress("process")
    async def handle(self, *, input_port: str, message: duration_pb2.Duration):
        del input_port
        return await self._async_runScenario(message)

    async def _async_runScenario(self, message: duration_pb2.Duration) -> Result:
        try:
            outcome = await self.scenario(self, message)
        except Exception as exc:  # noqa: BLE001 - the test inspects the error
            outcome = exc
        self.outcomes.append(outcome)
        # A scenario that returns a Result answers the delivery with it, as a crash before the ack would.
        return outcome if isinstance(outcome, Result) else Result(ok=True)


async def _callLookup(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
    return await operator.async_call("lookup", message)


@operator_ports(
    {
        "ingress": [],
        "egress": [_port("out", _TIMESTAMP)],
        "call": [_callPort("down", request=_DURATION, response=_TIMESTAMP)],
        "service": [_callPort("answer", request=_DURATION, response=_TIMESTAMP)],
    }
)
class _ServiceOperator(Operator):
    """A tool: `answer` returns Timestamp(seconds=request.seconds * 10) unless a test sets `behavior`."""

    def __init__(self) -> None:
        super().__init__()
        self.requests: list[duration_pb2.Duration] = []
        self.behavior: Optional[Callable[["_ServiceOperator", duration_pb2.Duration], Any]] = None
        self.errors: list[BaseException] = []
        # The activation deadline each run saw, or None.
        self.deadlines: list[Optional[int]] = []

    @Operator.on_service("answer")
    async def answer(self, request: duration_pb2.Duration) -> timestamp_pb2.Timestamp:
        self.requests.append(request)
        messageContext = Operator.currentMessageContext()
        self.deadlines.append(
            messageContext.deadline_ts if messageContext is not None and messageContext.HasField("deadline_ts") else None
        )
        if self.behavior is not None:
            try:
                return await self.behavior(self, request)
            except BaseException as exc:
                self.errors.append(exc)
                raise
        return timestamp_pb2.Timestamp(seconds=request.seconds * 10)


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "service": [_callPort("answer", request=_DURATION, response=_TIMESTAMP)],
        "kv": ["threads"],
    }
)
class _KvServiceOperator(Operator):
    """A tool that reads its KV store before it answers Timestamp(seconds=request.seconds * 10)."""

    @Operator.on_service("answer")
    async def answer(self, request: duration_pb2.Duration) -> timestamp_pb2.Timestamp:
        await self.kv("threads").async_get("thread-1")
        return timestamp_pb2.Timestamp(seconds=request.seconds * 10)


class _CallHarness:
    """Fake sidecars on UDS sockets, and the real operators connected to them."""

    def __init__(self) -> None:
        self.substrate = _FakeCallSubstrate()
        self._tempDir = tempfile.TemporaryDirectory()
        self._servers: list[Server] = []
        self._operators: list[Operator] = []
        self._sidecars: list[_FakeCallSidecar] = []

    async def async_sidecar(self, name: str, operator: Optional[Operator] = None) -> _FakeCallSidecar:
        sidecar = _FakeCallSidecar(self.substrate, name)
        self._sidecars.append(sidecar)
        socketPath = os.path.join(self._tempDir.name, f"{name}.sock")
        server = Server([sidecar])
        await server.start(path=socketPath)
        self._servers.append(server)
        if operator is not None:
            await operator.async_connect(f"unix://{socketPath}")
            self._operators.append(operator)
        return sidecar

    async def async_close(self) -> None:
        shutdowns = [asyncio.create_task(operator.async_shutdown()) for operator in self._operators]
        # Each shutdown marks itself stopping before its first await; ending the sidecar
        # streams then lets it finish without waiting out its stream timeouts or reconnecting.
        await asyncio.sleep(0)
        for sidecar in self._sidecars:
            sidecar.close()
        await asyncio.gather(*shutdowns)
        for server in self._servers:
            server.close()
            await server.wait_closed()
        self._tempDir.cleanup()


def _ingress(seconds: int, *, messageId: str = "", attempt: int = 1, deadlineTs: Optional[int] = None):
    delivery = operator_pb2.DeliverRequest(
        port="process", message_id=messageId or str(uuid.uuid4()), delivery_attempt=attempt
    )
    delivery.payload.Pack(duration_pb2.Duration(seconds=seconds))
    if deadlineTs is not None:
        delivery.message_context.deadline_ts = deadlineTs
    return delivery


class _CallTestCase(unittest.IsolatedAsyncioTestCase):
    """A caller and a tool operator on their own fake sidecars, plus a SERVICE port nobody consumes."""

    async def asyncSetUp(self) -> None:
        self.harness = _CallHarness()
        self.caller = _CallerOperator()
        self.tool = _ServiceOperator()
        self.callerSidecar = await self.harness.async_sidecar("caller", self.caller)
        self.toolSidecar = await self.harness.async_sidecar("tool", self.tool)
        # Nobody consumes this SERVICE port, so its calls stay ready until the test settles them.
        self.parkedSidecar = await self.harness.async_sidecar("parked")
        self.callerSidecar.callTargets = {
            "lookup": (self.toolSidecar, "answer"),
            "parked": (self.parkedSidecar, "parked-service"),
        }
        self.toolSidecar.callTargets = {"down": (self.parkedSidecar, "parked-service")}

    async def asyncTearDown(self) -> None:
        await self.harness.async_close()
        for sidecar in (self.callerSidecar, self.toolSidecar, self.parkedSidecar):
            self.assertEqual(sidecar.protocolErrors, [], msg=sidecar.name)
        self.assertEqual(self.harness.substrate.protocolErrors, [])

    async def _async_run(self, delivery: operator_pb2.DeliverRequest) -> Any:
        """Deliver one ingress message to the caller, wait for its ack, and return what its handler saw."""

        before = len(self.caller.outcomes)
        acksBefore = len(self.callerSidecar.acks)
        self.callerSidecar.enqueue(delivery)
        await _waitFor(
            lambda: any(
                ack.message_id == delivery.message_id and not ack.extend and not ack.HasField("error")
                for ack in self.callerSidecar.acks[acksBefore:]
            ),
            "the caller's ack",
        )
        self.assertGreater(len(self.caller.outcomes), before)
        return self.caller.outcomes[-1]

    async def _async_startInBackground(self, delivery: operator_pb2.DeliverRequest, sidecar: _FakeCallSidecar):
        """Deliver to the caller and wait until its handler has made one more call through `sidecar`."""

        before = len(sidecar.createCalls())
        self.callerSidecar.enqueue(delivery)
        await _waitFor(lambda: len(sidecar.createCalls()) > before, "the call")
        createCall = sidecar.createCalls()[-1].create_call
        return self.harness.substrate.callerRootByKey[(createCall.activation_id, createCall.ordinal)]



class OperatorCallTests(_CallTestCase):
    # Caller API

    async def test_callReturnsTheServiceResponse(self) -> None:
        delivery = _ingress(4)

        outcome = await self._async_run(delivery)

        self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=40))
        self.assertEqual(self.tool.requests, [duration_pb2.Duration(seconds=4)])
        [createCall] = self.callerSidecar.createCalls()
        self.assertEqual(createCall.call_port, "lookup")
        self.assertEqual(createCall.create_call.activation_id, delivery.message_id)
        self.assertEqual(createCall.create_call.ordinal, 0)
        self.assertEqual(createCall.create_call.connection_id, "")
        self.assertFalse(createCall.create_call.HasField("deadline_unix_micros"))
        packed = any_pb2.Any()
        packed.ParseFromString(createCall.create_call.request)
        self.assertEqual(packed.type_url, f"type.googleapis.com/{_DURATION}")
        # The await names the caller's delivery so the sidecar can register the wait.
        awaitRequest = self.callerSidecar.awaits()[0]
        self.assertEqual(
            (awaitRequest.awaiting_port, awaitRequest.await_future.awaiting_message_id),
            ("process", delivery.message_id),
        )

    async def test_startCallFutureIsAwaitedWithAwaitFuture(self) -> None:
        async def scenario(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            first = await operator.async_startCall("lookup", message)
            second = await operator.async_startCall("lookup", duration_pb2.Duration(seconds=message.seconds + 1))
            self.assertIsInstance(first, Future)
            return [await operator.async_awaitFuture(second), await operator.async_awaitFuture(first)]

        self.caller.scenario = scenario

        outcome = await self._async_run(_ingress(2))

        self.assertEqual(outcome, [timestamp_pb2.Timestamp(seconds=30), timestamp_pb2.Timestamp(seconds=20)])
        self.assertEqual([request.create_call.ordinal for request in self.callerSidecar.createCalls()], [0, 1])

    async def test_callsShareThePromiseOrdinalCounterAndReplayGetsTheStoredOutcome(self) -> None:
        async def scenario(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            first = await operator.async_call("lookup", message)
            second = await operator.async_call("lookup", duration_pb2.Duration(seconds=message.seconds + 1))
            return [first, second]

        self.caller.scenario = scenario
        messageId = str(uuid.uuid4())

        first = await self._async_run(_ingress(1, messageId=messageId, attempt=1))
        replay = await self._async_run(_ingress(1, messageId=messageId, attempt=2))

        expected = [timestamp_pb2.Timestamp(seconds=10), timestamp_pb2.Timestamp(seconds=20)]
        self.assertEqual(first, expected)
        self.assertEqual(replay, expected)
        keys = [(r.create_call.activation_id, r.create_call.ordinal) for r in self.callerSidecar.createCalls()]
        self.assertEqual(keys, [(messageId, 0), (messageId, 1)] * 2)
        # The replay re-issued the same calls and created nothing: the tool ran each once.
        self.assertEqual(self.tool.requests, [duration_pb2.Duration(seconds=1), duration_pb2.Duration(seconds=2)])

    async def test_callOnAnUndeclaredPortIsRefused(self) -> None:
        async def scenario(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            return await operator.async_call("process", message)

        self.caller.scenario = scenario

        outcome = await self._async_run(_ingress(1))

        self.assertIsInstance(outcome, ValueError)
        self.assertIn("'process' is not declared in the call section", str(outcome))
        self.assertEqual(self.callerSidecar.promiseRequests, [])

    async def test_callDeadlineIsTheEarlierOfTimeoutAndActivationDeadline(self) -> None:
        async def scenario(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            await operator.async_call("lookup", message, timeout=3600.0)
            await operator.async_call("lookup", message, timeout=1.0)
            return None

        self.caller.scenario = scenario
        activationDeadline = int(time.time() * 1_000_000) + 60_000_000

        before = int(time.time() * 1_000_000)
        await self._async_run(_ingress(1, deadlineTs=activationDeadline))
        after = int(time.time() * 1_000_000)

        longTimeout, shortTimeout = self.callerSidecar.createCalls()
        self.assertEqual(longTimeout.create_call.deadline_unix_micros, activationDeadline)
        self.assertGreaterEqual(shortTimeout.create_call.deadline_unix_micros, before + 1_000_000)
        self.assertLessEqual(shortTimeout.create_call.deadline_unix_micros, after + 1_000_000)
        # Each callee activation sees its call's deadline as its own.
        self.assertEqual(
            self.tool.deadlines,
            [longTimeout.create_call.deadline_unix_micros, shortTimeout.create_call.deadline_unix_micros],
        )

    async def test_eachFailureKindRaisesItsErrorClass(self) -> None:
        async def scenario(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            return await operator.async_call("parked", message)

        self.caller.scenario = scenario
        for kind in (PromiseErrorKind.DEADLOCK, PromiseErrorKind.DROPPED):
            delivery = _ingress(1)
            callerRoot = await self._async_startInBackground(delivery, self.callerSidecar)
            self.assertTrue(self.harness.substrate.abortCall(callerRoot, int(kind)))
            await _waitFor(lambda: self.callerSidecar.ackFor(delivery.message_id) is not None, "the ack")
            error = self.caller.outcomes[-1]
            self.assertIsInstance(error, PromiseFailedError, msg=kind.name)
            self.assertEqual(error.kind, kind)
            self.assertEqual(isinstance(error, CallDeadlockError), kind == PromiseErrorKind.DEADLOCK, msg=kind.name)

        delivery = _ingress(1)
        callerRoot = await self._async_startInBackground(delivery, self.callerSidecar)
        self.assertTrue(self.harness.substrate.cancel(callerRoot))
        await _waitFor(lambda: self.callerSidecar.ackFor(delivery.message_id) is not None, "the ack")
        cancelled = self.caller.outcomes[-1]
        self.assertIsInstance(cancelled, PromiseFailedError)
        self.assertNotIsInstance(cancelled, CallDeadlockError)
        self.assertEqual(cancelled.kind, PromiseErrorKind.CANCELLED)

        async def failing(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            raise ValueError(f"no answer for {request.seconds}")

        self.caller.scenario = _callLookup
        self.tool.behavior = failing
        application = await self._async_run(_ingress(7))
        self.assertIsInstance(application, PromiseFailedError)
        self.assertNotIsInstance(application, CallDeadlockError)
        self.assertEqual(
            (application.kind, application.errorType, application.errorMessage),
            (PromiseErrorKind.APPLICATION, "ValueError", "no answer for 7"),
        )

    # Callee API

    async def test_serviceHandlerResponseRoundTrip(self) -> None:
        await self._async_run(_ingress(5))

        [serviceAck] = [ack for ack in self.toolSidecar.acks if not ack.extend]
        self.assertFalse(serviceAck.HasField("error"))
        self.assertEqual(serviceAck.port, "answer")
        response = timestamp_pb2.Timestamp()
        self.assertTrue(serviceAck.service_result.response.Unpack(response))
        self.assertEqual(response, timestamp_pb2.Timestamp(seconds=50))
        callerRoot = self.harness.substrate.callerRootByKey[
            (self.callerSidecar.createCalls()[0].create_call.activation_id, 0)
        ]
        self.assertEqual(serviceAck.message_id, self.harness.substrate.calleeDeliveryByCallerRoot[callerRoot])

    async def test_uncaughtPromiseFailedErrorKeepsKindTypeAndMessage(self) -> None:
        async def reraise(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            raise PromiseFailedError("inner tool refused", kind=PromiseErrorKind.APPLICATION, errorType="KeyError")

        self.tool.behavior = reraise

        outcome = await self._async_run(_ingress(1))

        serviceError = self.toolSidecar.acks[-1].service_result.error
        self.assertEqual(
            (serviceError.kind, serviceError.type, serviceError.message),
            (multi_queue_common_pb2.APPLICATION, "KeyError", "inner tool refused"),
        )
        self.assertEqual(
            (outcome.kind, outcome.errorType, outcome.errorMessage),
            (PromiseErrorKind.APPLICATION, "KeyError", "inner tool refused"),
        )

    async def test_deadlockInANestedCallSurfacesAtEveryFrame(self) -> None:
        async def nested(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            return await tool.async_call("down", request)

        self.tool.behavior = nested
        delivery = _ingress(1)
        self.callerSidecar.enqueue(delivery)
        await _waitFor(lambda: len(self.toolSidecar.createCalls()) == 1, "the nested call")
        nestedCall = self.toolSidecar.createCalls()[0].create_call
        nestedRoot = self.harness.substrate.callerRootByKey[(nestedCall.activation_id, nestedCall.ordinal)]

        self.assertTrue(self.harness.substrate.abortCall(nestedRoot, multi_queue_common_pb2.DEADLOCK))
        await _waitFor(lambda: self.callerSidecar.ackFor(delivery.message_id) is not None, "the caller's ack")

        self.assertIsInstance(self.tool.errors[0], CallDeadlockError)
        serviceError = self.toolSidecar.acks[-1].service_result.error
        self.assertEqual((serviceError.kind, serviceError.type), (multi_queue_common_pb2.DEADLOCK, "CallDeadlockError"))
        self.assertIsInstance(self.caller.outcomes[-1], CallDeadlockError)
        self.assertEqual(self.caller.outcomes[-1].kind, PromiseErrorKind.DEADLOCK)

    async def test_otherUncaughtExceptionFailsTheCallAsApplication(self) -> None:
        async def broken(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            return {"seconds": request.seconds}

        self.tool.behavior = broken

        outcome = await self._async_run(_ingress(1))

        serviceError = self.toolSidecar.acks[-1].service_result.error
        self.assertEqual((serviceError.kind, serviceError.type), (multi_queue_common_pb2.APPLICATION, "TypeError"))
        self.assertIn("must return type.googleapis.com/google.protobuf.Timestamp", serviceError.message)
        self.assertEqual((outcome.kind, outcome.errorType), (PromiseErrorKind.APPLICATION, "TypeError"))

    async def test_serviceHandlerMakesANestedCall(self) -> None:
        nestedTool = _ServiceOperator()
        nestedSidecar = await self.harness.async_sidecar("nested", nestedTool)
        self.toolSidecar.callTargets = {"down": (nestedSidecar, "answer")}

        async def nested(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            inner = await tool.async_call("down", duration_pb2.Duration(seconds=request.seconds + 1))
            return timestamp_pb2.Timestamp(seconds=inner.seconds + 1)

        self.tool.behavior = nested

        async def callWithTimeout(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            return await operator.async_call("lookup", message, timeout=30.0)

        self.caller.scenario = callWithTimeout

        outcome = await self._async_run(_ingress(2))

        self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=31))
        # The nested call has no timeout of its own, so it inherits the tool activation's deadline,
        # which is the outer call's deadline.
        [outerCall] = self.callerSidecar.createCalls()
        self.assertTrue(outerCall.create_call.HasField("deadline_unix_micros"))
        self.assertEqual(self.tool.deadlines, [outerCall.create_call.deadline_unix_micros])
        self.assertEqual(
            self.toolSidecar.createCalls()[0].create_call.deadline_unix_micros,
            outerCall.create_call.deadline_unix_micros,
        )
        self.assertEqual(nestedTool.deadlines, [outerCall.create_call.deadline_unix_micros])
        self.assertEqual(nestedTool.requests, [duration_pb2.Duration(seconds=3)])
        # The nested call's activation is the tool's call delivery, and its await names that delivery.
        [nestedCall] = self.toolSidecar.createCalls()
        toolDelivery = [ack for ack in self.toolSidecar.acks if not ack.extend][0].message_id
        self.assertEqual((nestedCall.create_call.activation_id, nestedCall.create_call.ordinal), (toolDelivery, 0))
        awaitRequest = self.toolSidecar.awaits()[0]
        self.assertEqual(
            (awaitRequest.awaiting_port, awaitRequest.await_future.awaiting_message_id), ("answer", toolDelivery)
        )
        self.assertEqual(nestedSidecar.protocolErrors, [])

    async def test_callFromACancelledServiceActivationRaisesCancelled(self) -> None:
        release = asyncio.Event()
        started = asyncio.Event()

        async def waitThenCall(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            started.set()
            await release.wait()
            return await tool.async_call("down", request)

        async def cancelWhileRunning(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            future = await operator.async_startCall("lookup", message)
            await started.wait()
            cancel = await operator.async_cancelFuture(future, "no longer needed")
            release.set()
            try:
                return await operator.async_awaitFuture(future)
            finally:
                self.assertFalse(cancel.obsolete)

        self.tool.behavior = waitThenCall
        self.caller.scenario = cancelWhileRunning

        outcome = await self._async_run(_ingress(1))
        await _waitFor(lambda: len(self.tool.errors) == 1, "the tool's error")

        self.assertIsInstance(outcome, PromiseFailedError)
        self.assertEqual(outcome.kind, PromiseErrorKind.CANCELLED)
        toolError = self.tool.errors[0]
        self.assertIsInstance(toolError, PromiseFailedError)
        self.assertEqual(toolError.kind, PromiseErrorKind.CANCELLED)
        [refused] = self.toolSidecar.createCalls()
        self.assertEqual(refused.call_port, "down")
        await _waitFor(lambda: any(ack.HasField("service_result") for ack in self.toolSidecar.acks), "the tool's ack")
        serviceError = self.toolSidecar.acks[-1].service_result.error
        self.assertEqual(serviceError.kind, multi_queue_common_pb2.CANCELLED)


class OperatorObsoleteDeliveryTests(_CallTestCase):
    async def test_anObsoleteServiceDeliveryIsAckedWithoutRunningTheHandler(self) -> None:
        # Sidecar design section 13.2: a call delivery whose callee root is no
        # longer pending reaches the operator as obsolete. The SDK acks it, with
        # no service result and no handler run; the sidecar never acks it itself.
        delivery = operator_pb2.DeliverRequest(port="answer", message_id=str(uuid.uuid4()), delivery_attempt=2)
        delivery.service_payload.request.Pack(duration_pb2.Duration(seconds=3))
        self.toolSidecar.enqueue(delivery)

        await _waitFor(lambda: self.toolSidecar.obsoleteAcks == [delivery.message_id], "the obsolete delivery's ack")
        final = self.toolSidecar.ackFor(delivery.message_id)
        self.assertFalse(final.HasField("error"))
        self.assertFalse(final.HasField("service_result"))
        self.assertEqual(self.tool.requests, [])


class OperatorCallActivationTests(_CallTestCase):
    """Calls from every activation kind, and a service handler's own outputs."""

    async def test_startedCallsAwaitedTogetherReplayToTheSameRootsAfterACrash(self) -> None:
        attempts: list[list[Future]] = []

        async def scenario(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            futures = [
                await operator.async_startCall("lookup", duration_pb2.Duration(seconds=seconds))
                for seconds in range(1, 5)
            ]
            attempts.append(futures)
            if len(attempts) == 1:
                # Crash before awaiting: the delivery is nacked and redelivered.
                return Result(ok=False, message="simulated crash")
            return list(await asyncio.gather(*(operator.async_awaitFuture(future) for future in futures)))

        self.caller.scenario = scenario
        delivery = _ingress(0)

        outcome = await self._async_run(delivery)

        self.assertEqual(outcome, [timestamp_pb2.Timestamp(seconds=seconds * 10) for seconds in range(1, 5)])
        first, replay = attempts
        self.assertEqual([future.rootId for future in replay], [future.rootId for future in first])
        self.assertEqual([future.replayed for future in first], [False] * 4)
        self.assertEqual([future.replayed for future in replay], [True] * 4)
        deliveries = [ack for ack in self.callerSidecar.acks if ack.message_id == delivery.message_id]
        self.assertEqual([ack.HasField("error") for ack in deliveries if not ack.extend], [True, False])
        keys = [(r.create_call.activation_id, r.create_call.ordinal) for r in self.callerSidecar.createCalls()]
        self.assertEqual(keys, [(delivery.message_id, ordinal) for ordinal in range(4)] * 2)
        # The redelivered activation created no second call.
        self.assertEqual(self.tool.requests, [duration_pb2.Duration(seconds=seconds) for seconds in range(1, 5)])

    async def test_promisesAndCallsShareOneOrdinalCounterAcrossRedelivery(self) -> None:
        attempts: list[list[str]] = []

        async def interleave(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            _, first = await operator.async_makePromise()
            call = await operator.async_startCall("lookup", message)
            _, last = await operator.async_makePromise()
            attempts.append([first.rootId, call.rootId, last.rootId])
            response = await operator.async_awaitFuture(call)
            if len(attempts) == 1:
                return Result(ok=False, message="simulated crash")
            return response

        self.caller.scenario = interleave
        delivery = _ingress(2)

        outcome = await self._async_run(delivery)

        self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=20))
        sent = [
            (request.WhichOneof("op"), getattr(request, request.WhichOneof("op")).ordinal)
            for request in self.callerSidecar.promiseRequests
            if request.WhichOneof("op") in ("create", "create_call")
        ]
        self.assertEqual(sent, [("create", 0), ("create_call", 1), ("create", 2)] * 2)
        self.assertEqual(attempts[1], attempts[0])
        self.assertEqual(self.tool.requests, [duration_pb2.Duration(seconds=2)])

    async def test_sidecarCommandNotAcceptedInAServiceHandlerNacksForRedelivery(self) -> None:
        nestedTool = _ServiceOperator()
        nestedSidecar = await self.harness.async_sidecar("nested", nestedTool)
        self.toolSidecar.callTargets = {"down": (nestedSidecar, "answer")}
        self.toolSidecar.unavailableCreateCalls = 1

        async def nested(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            inner = await tool.async_call("down", request)
            return timestamp_pb2.Timestamp(seconds=inner.seconds + 1)

        self.tool.behavior = nested

        outcome = await self._async_run(_ingress(4))

        self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=41))
        toolAcks = [ack for ack in self.toolSidecar.acks if not ack.extend]
        self.assertEqual(
            [(ack.HasField("error"), ack.HasField("service_result")) for ack in toolAcks],
            [(True, False), (False, True)],
        )
        self.assertEqual(toolAcks[0].message_id, toolAcks[1].message_id)
        self.assertTrue(toolAcks[1].service_result.HasField("response"))
        self.assertEqual(nestedTool.requests, [duration_pb2.Duration(seconds=4)])

    async def _async_nestedCallWithFailedToolRead(self, code: int, message: str) -> tuple[Any, list, list]:
        """caller -> tool -> nested; the tool's first read of its nested call is answered `code`.

        Returns the caller's outcome, the tool's final acks for this delivery, and the nested tool's requests.
        """

        nestedTool = _ServiceOperator()
        nestedSidecar = await self.harness.async_sidecar(f"nested-{code}", nestedTool)
        self.toolSidecar.callTargets = {"down": (nestedSidecar, "answer")}
        self.toolSidecar.failNext = {"await_future": [(code, message)]}

        async def nested(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            inner = await tool.async_call("down", request)
            return timestamp_pb2.Timestamp(seconds=inner.seconds + 1)

        self.tool.behavior = nested
        acksBefore = len(self.toolSidecar.acks)

        outcome = await self._async_run(_ingress(4))

        toolAcks = [ack for ack in self.toolSidecar.acks[acksBefore:] if not ack.extend]
        return outcome, toolAcks, nestedTool.requests

    async def test_transportFailureOfAReadIsReadAgainInPlace(self) -> None:
        for code, message in _TRANSPORT_FAILURES:
            with self.subTest(code=code):
                awaitsBefore = len(self.toolSidecar.awaits())
                outcome, toolAcks, nestedRequests = await self._async_nestedCallWithFailedToolRead(code, message)

                # The failed read is not the call's outcome, and a read is idempotent: the tool reads
                # again and answers, without failing the call or giving the delivery back.
                self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=41))
                self.assertEqual(
                    [(ack.HasField("error"), ack.HasField("service_result")) for ack in toolAcks],
                    [(False, True)],
                )
                self.assertTrue(toolAcks[0].service_result.HasField("response"))
                self.assertGreaterEqual(len(self.toolSidecar.awaits()) - awaitsBefore, 2)
                self.assertEqual(nestedRequests, [duration_pb2.Duration(seconds=4)])

    async def test_transportFailureOfACommandInAServiceHandlerNacksForRedelivery(self) -> None:
        nestedTool = _ServiceOperator()
        nestedSidecar = await self.harness.async_sidecar("nested", nestedTool)
        self.toolSidecar.callTargets = {"down": (nestedSidecar, "answer")}

        async def create(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            await tool.async_makePromise()
            return timestamp_pb2.Timestamp(seconds=request.seconds * 10 + 1)

        async def createCall(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            inner = await tool.async_call("down", request)
            return timestamp_pb2.Timestamp(seconds=inner.seconds + 1)

        async def fulfill(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            promise, _ = await tool.async_makePromise()
            await tool.async_fulfillPromise(promise, timestamp_pb2.Timestamp(seconds=1))
            return timestamp_pb2.Timestamp(seconds=request.seconds * 10 + 1)

        async def fail(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            promise, _ = await tool.async_makePromise()
            await tool.async_failPromise(promise, "the tool's Promise failed")
            return timestamp_pb2.Timestamp(seconds=request.seconds * 10 + 1)

        async def cancel(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            _, future = await tool.async_makePromise()
            await tool.async_cancelFuture(future, "no longer needed")
            return timestamp_pb2.Timestamp(seconds=request.seconds * 10 + 1)

        for op, behavior in (
            ("create", create),
            ("create_call", createCall),
            ("fulfill", fulfill),
            ("fail", fail),
            ("cancel", cancel),
        ):
            for code, message in _TRANSPORT_FAILURES:
                with self.subTest(op=op, code=code):
                    self.toolSidecar.failNext = {op: [(code, message)]}
                    self.tool.behavior = behavior
                    acksBefore = len(self.toolSidecar.acks)

                    outcome = await self._async_run(_ingress(4))

                    # The command was not accepted: the delivery is nacked, not failed, and its
                    # redelivery sends the command again and answers.
                    self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=41))
                    toolAcks = [ack for ack in self.toolSidecar.acks[acksBefore:] if not ack.extend]
                    self.assertEqual(
                        [(ack.HasField("error"), ack.HasField("service_result")) for ack in toolAcks],
                        [(True, False), (False, True)],
                    )
                    self.assertTrue(toolAcks[1].service_result.HasField("response"))

    async def test_transportFailureOfAKvOperationInAServiceHandlerNacksForRedelivery(self) -> None:
        kvTool = _KvServiceOperator()
        kvSidecar = await self.harness.async_sidecar("kv-tool", kvTool)
        kvSidecar.kvStores = {"threads"}
        self.callerSidecar.callTargets = {"lookup": (kvSidecar, "answer")}
        for code, message in (
            (_GOOGLE_RPC_CODE_ABORTED, "multiplexed stream finished: ABORTED"),
            (_GOOGLE_RPC_CODE_INTERNAL, "multiplexed stream finished: INTERNAL"),
        ):
            with self.subTest(code=code):
                kvSidecar.failNext = {"kv": [(code, message)]}
                acksBefore = len(kvSidecar.acks)

                outcome = await self._async_run(_ingress(4))

                self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=40))
                kvAcks = [ack for ack in kvSidecar.acks[acksBefore:] if not ack.extend]
                self.assertEqual(
                    [(ack.HasField("error"), ack.HasField("service_result")) for ack in kvAcks],
                    [(True, False), (False, True)],
                )

    async def test_cycleDeadlockSurvivesATransportCancelledRead(self) -> None:
        """The tool-call smoke cycle, agent -> cycle-a -> cycle-b -> (cycle-a again), with the
        GKE kill run's fault: cycle-b's read of its starved call fails once in transport.

        Each frame catches `CallDeadlockError`, appends its name and raises it again, as the
        smoke app's `cycle_frame` does. The detector's abort is the test's `abortCall`.
        """

        cycleA = self.tool
        cycleASidecar = self.toolSidecar
        cycleB = _ServiceOperator()
        cycleBSidecar = await self.harness.async_sidecar("cycle-b", cycleB)
        cycleASidecar.callTargets = {"down": (cycleBSidecar, "answer")}
        # The call that closes the cycle starves; nobody consumes it until the detector aborts it.
        cycleBSidecar.callTargets = {"down": (self.parkedSidecar, "parked-service")}
        cycleBSidecar.failNext = {"await_future": [(_GOOGLE_RPC_CODE_CANCELLED, _STREAM_FINISHED)]}

        def frame(name: str):
            async def runFrame(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
                try:
                    return await tool.async_call("down", request)
                except CallDeadlockError as exc:
                    raise CallDeadlockError(f"{exc.errorMessage}|{name}", errorType=exc.errorType) from exc

            return runFrame

        cycleA.behavior = frame("cycle-a")
        cycleB.behavior = frame("cycle-b")
        delivery = _ingress(1)
        self.callerSidecar.enqueue(delivery)

        # cycle-b reads its starved call again after the failed read, or (wrongly) gives up.
        await _waitFor(
            lambda: len(cycleBSidecar.awaits()) >= 2 or self.callerSidecar.ackFor(delivery.message_id) is not None,
            "cycle-b's second read of its call, or the agent's answer",
        )
        if self.callerSidecar.ackFor(delivery.message_id) is None:
            [starved] = cycleBSidecar.createCalls()[-1:]
            starvedRoot = self.harness.substrate.callerRootByKey[
                (starved.create_call.activation_id, starved.create_call.ordinal)
            ]
            self.assertTrue(self.harness.substrate.abortCall(starvedRoot, multi_queue_common_pb2.DEADLOCK))
        await _waitFor(lambda: self.callerSidecar.ackFor(delivery.message_id) is not None, "the agent's answer")

        outcome = self.caller.outcomes[-1]
        self.assertIsInstance(outcome, CallDeadlockError)
        self.assertEqual(outcome.kind, PromiseErrorKind.DEADLOCK)
        self.assertEqual(outcome.errorMessage.split("|")[1:], ["cycle-b", "cycle-a"])
        for sidecar in (cycleASidecar, cycleBSidecar):
            [result] = [ack.service_result for ack in sidecar.acks if ack.HasField("service_result")]
            self.assertEqual((result.error.kind, result.error.type), (multi_queue_common_pb2.DEADLOCK, "CallDeadlockError"))
        # cycle-b read its call again in place: one delivery, one call, no nack.
        cycleBAcks = [ack for ack in cycleBSidecar.acks if not ack.extend]
        self.assertEqual([ack.HasField("error") for ack in cycleBAcks], [False])
        self.assertEqual(len(cycleBSidecar.createCalls()), 1)

    async def test_applicationErrorsStillFailTheCallAsApplication(self) -> None:
        async def readUnknownRoot(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            # A read the substrate refuses for the Future itself, not for its transport.
            return await tool.async_awaitFuture(Future(rootId=str(uuid.uuid4())))

        async def raiseValueError(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            raise ValueError("the tool's own error")

        self.toolSidecar.failNext = {"await_future": [(_GOOGLE_RPC_CODE_NOT_FOUND, "root not found")]}
        for behavior, errorType, message in (
            (readUnknownRoot, "PromiseError", "root not found"),
            (raiseValueError, "ValueError", "the tool's own error"),
        ):
            with self.subTest(errorType=errorType):
                self.tool.behavior = behavior
                acksBefore = len(self.toolSidecar.acks)

                outcome = await self._async_run(_ingress(1))

                toolAcks = [ack for ack in self.toolSidecar.acks[acksBefore:] if not ack.extend]
                self.assertEqual([ack.HasField("error") for ack in toolAcks], [False])
                serviceError = toolAcks[0].service_result.error
                self.assertEqual(
                    (serviceError.kind, serviceError.type, serviceError.message),
                    (multi_queue_common_pb2.APPLICATION, errorType, message),
                )
                self.assertIsInstance(outcome, PromiseFailedError)
                self.assertEqual((outcome.kind, outcome.errorType), (PromiseErrorKind.APPLICATION, errorType))

    async def test_publishRefusedAsInvalidArgumentFailsTheCallAsApplication(self) -> None:
        self.toolSidecar.publishRefusalCode = _GOOGLE_RPC_CODE_INVALID_ARGUMENT

        async def emitThenAnswer(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            await tool.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=1))
            return timestamp_pb2.Timestamp(seconds=request.seconds)

        self.tool.behavior = emitThenAnswer

        outcome = await self._async_run(_ingress(1))

        # A refused publish is the handler's error, not infrastructure: no nack, no redelivery.
        toolAcks = [ack for ack in self.toolSidecar.acks if not ack.extend]
        self.assertEqual([ack.HasField("error") for ack in toolAcks], [False])
        serviceError = toolAcks[0].service_result.error
        self.assertEqual((serviceError.kind, serviceError.type), (multi_queue_common_pb2.APPLICATION, "RuntimeError"))
        self.assertIn("(code=3)", serviceError.message)
        self.assertIsInstance(outcome, PromiseFailedError)
        self.assertEqual((outcome.kind, outcome.errorType), (PromiseErrorKind.APPLICATION, "RuntimeError"))
        self.assertEqual(len(self.tool.requests), 1)

    async def test_obsoleteCallOutsideAServiceHandlerRaisesPromiseError(self) -> None:
        messageId = str(uuid.uuid4())
        self.harness.substrate.tombstonedKeys.add((messageId, 0))

        outcome = await self._async_run(_ingress(1, messageId=messageId))

        self.assertIsInstance(outcome, PromiseError)
        self.assertNotIsInstance(outcome, PromiseFailedError)
        self.assertIn("was refused as obsolete", str(outcome))
        self.assertEqual(self.tool.requests, [])

    async def test_nonFiniteOrNonPositiveTimeoutIsRefusedBeforeAnOrdinalIsTaken(self) -> None:
        refused: list[Exception] = []

        async def badTimeouts(operator: _CallerOperator, message: duration_pb2.Duration) -> Any:
            # 1e13 seconds from now is past the largest int64 microsecond deadline.
            for timeout in (float("inf"), float("nan"), 0.0, -1.0, 1e13):
                try:
                    await operator.async_startCall("lookup", message, timeout=timeout)
                except ValueError as exc:
                    refused.append(exc)
            return await operator.async_call("lookup", message, timeout=5.0)

        self.caller.scenario = badTimeouts

        outcome = await self._async_run(_ingress(1))

        self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=10))
        self.assertEqual(len(refused), 5)
        self.assertEqual([request.create_call.ordinal for request in self.callerSidecar.createCalls()], [0])

    async def test_servicePortWithoutAHandlerIsRefusedAtConnect(self) -> None:
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "service": [_callPort("answer", request=_DURATION, response=_TIMESTAMP)],
            }
        )
        class _NoHandler(Operator):
            pass

        operator = _NoHandler()
        with self.assertRaisesRegex(TypeError, "declares SERVICE port 'answer' .* no Operator.on_service handler"):
            await operator.async_connect("unix:///nonexistent/sidecar.sock")
        self.assertIsNone(operator._sidecar_stub)

    async def test_serviceHandlerReentersItsOwnServicePort(self) -> None:
        # Each waiting frame holds one delivery of the SERVICE port (dataflow model section 7.5).
        self.toolSidecar.callTargets = {"down": (self.toolSidecar, "answer")}

        async def recurse(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            if request.seconds == 0:
                return timestamp_pb2.Timestamp(seconds=100)
            inner = await tool.async_call("down", duration_pb2.Duration(seconds=request.seconds - 1))
            return timestamp_pb2.Timestamp(seconds=inner.seconds + 1)

        self.tool.behavior = recurse

        outcome = await self._async_run(_ingress(3))

        self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=103))
        self.assertEqual([request.seconds for request in self.tool.requests], [3, 2, 1, 0])

    async def test_serviceHandlerEmitsKeyedByItsDeliveryMessageId(self) -> None:
        seen: list[tuple[Optional[str], int]] = []

        async def emitThenAnswer(tool: _ServiceOperator, request: duration_pb2.Duration) -> Any:
            seen.append((Operator.currentMessageId(), Operator.currentDeliveryAttempt()))
            await tool.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=1))
            await tool.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=2))
            if len(seen) == 1:
                # The first attempt fails after emitting; the quota nack redelivers it.
                raise PromiseQuotaError("too many roots", code=8)
            return timestamp_pb2.Timestamp(seconds=request.seconds * 10)

        self.tool.behavior = emitThenAnswer

        outcome = await self._async_run(_ingress(3))

        self.assertEqual(outcome, timestamp_pb2.Timestamp(seconds=30))
        [createCall] = self.callerSidecar.createCalls()
        callerRoot = self.harness.substrate.callerRootByKey[(createCall.create_call.activation_id, 0)]
        deliveryId = self.harness.substrate.calleeDeliveryByCallerRoot[callerRoot]
        self.assertEqual(seen, [(deliveryId, 1), (deliveryId, 2)])
        publishIds = [publish.message_id for publish in self.toolSidecar.publishes]
        self.assertEqual(len(publishIds), 4)
        # The redelivery reproduced the same output slots.
        self.assertEqual(publishIds[2:], publishIds[:2])
        self.assertNotEqual(publishIds[0], publishIds[1])
        self.assertEqual(
            publishIds[:2],
            [
                _deterministicOutputMessageId(idempotency_root=deliveryId, output_port="out", emission_sequence=0),
                _deterministicOutputMessageId(idempotency_root=deliveryId, output_port="out", emission_sequence=1),
            ],
        )
        self.assertEqual({publish.port for publish in self.toolSidecar.publishes}, {"out"})


class OperatorServiceDecoratorTests(unittest.TestCase):
    def test_serviceHandlerOnAnUndeclaredPortIsRejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "service handler port 'missing' via Operator.on_service"):

            @operator_ports({"ingress": [], "egress": [], "service": [_callPort("answer", request=_DURATION, response=_TIMESTAMP)]})
            class _Undeclared(Operator):
                @Operator.on_service("missing")
                async def answer(self, request):
                    return request

    def test_serviceHandlerOnACallPortIsRejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "port 'lookup'"):

            @operator_ports({"ingress": [], "egress": [], "call": [_callPort("lookup", request=_DURATION, response=_TIMESTAMP)]})
            class _CallPortHandler(Operator):
                @Operator.on_service("lookup")
                async def answer(self, request):
                    return request

    def test_twoHandlersForOneServicePortAreRejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "duplicate service handler registered for port 'answer'"):

            class _Twice(Operator):
                @Operator.on_service("answer")
                async def first(self, request):
                    return request

                @Operator.on_service("answer")
                async def second(self, request):
                    return request

    def test_subclassReusingAnInheritedServiceHandlerNameIsRejected(self) -> None:
        class _Base(Operator):
            @Operator.on_service("lookup")
            async def handle(self, request):
                return request

        with self.assertRaisesRegex(TypeError, "registers method 'handle' for port 'search', but inherited port 'lookup'"):

            class _Sub(_Base):
                @Operator.on_service("search")
                async def handle(self, request):
                    return request

        with self.assertRaisesRegex(TypeError, "inherited port 'lookup' also maps to 'handle'"):

            class _IngressSub(_Base):
                @Operator.on_ingress("process")
                async def handle(self, *, input_port, message):
                    return None

    def test_serviceHandlerMustBeAnAsyncMethodOfRequest(self) -> None:
        with self.assertRaisesRegex(TypeError, "must be an async method"):
            Operator.on_service("answer")(lambda self, request: request)
        with self.assertRaisesRegex(TypeError, r"must be defined as \(self, request\)"):

            async def keywordOnly(self, *, request):
                return request

            Operator.on_service("answer")(keywordOnly)


class PromiseFailureDecodingTests(unittest.TestCase):
    def test_outcomeKindPicksTheErrorClass(self) -> None:
        from lumecode.actgraph.runtime.v1.operator import promise as promise_api

        deadlock = promise_api.decodeFailure(
            multi_queue_common_pb2.MultiQueuePromiseOutcome(error_kind=multi_queue_common_pb2.DEADLOCK)
        )
        application = promise_api.decodeFailure(
            multi_queue_common_pb2.MultiQueuePromiseOutcome(
                error_kind=multi_queue_common_pb2.APPLICATION, error_type="KeyError", error_message="gone"
            )
        )
        task = promise_api.decodeFailure(promise_api.encodeError("boom"))

        self.assertIsInstance(deadlock, CallDeadlockError)
        self.assertEqual(deadlock.kind, PromiseErrorKind.DEADLOCK)
        self.assertEqual((application.kind, application.errorType, str(application)), (PromiseErrorKind.APPLICATION, "KeyError", "gone"))
        self.assertEqual((task.kind, task.errorType, str(task)), (PromiseErrorKind.APPLICATION, "", "boom"))
        self.assertTrue(PromiseFailedError("x", dropped=True).dropped)
        self.assertEqual(PromiseFailedError("x", cancelled=True).kind, PromiseErrorKind.CANCELLED)


# The lease every lease-keeper test runs with; the fake clock makes its length free.
_LEASE_MS = 10_000
_LEASE_SECONDS = _LEASE_MS / 1000
_RENEWAL_SECONDS = _LEASE_SECONDS / 3


def _setEnv(testCase: unittest.TestCase, name: str, value: str) -> None:
    """Set an environment variable for one test, restoring its old value after."""

    previous = os.environ.get(name)
    os.environ[name] = value

    def restore() -> None:
        if previous is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = previous

    testCase.addCleanup(restore)


@operator_ports(
    {
        "ingress": [_port("process", _DURATION)],
        "egress": [],
        "call": [_callPort("lookup", request=_DURATION, response=_TIMESTAMP)],
    }
)
class _GatedOperator(Operator):
    """Every ingress handler and task waits on `gate`; it records what it saw and whether it was cancelled.

    `onTaskCancelled` is what the `gated` task does once cancelled: "raise" an
    error of its own (as a `finally:` cleanup that raises does), "return" a
    value, or "fulfill" its Promise itself.
    """

    def __init__(self) -> None:
        super().__init__()
        self.gate = asyncio.Event()
        self.started: list[str] = []
        self.cancelled: list[str] = []
        self.finished: list[str] = []
        self.onTaskCancelled = "raise"

    @Operator.task("gated", input=duration_pb2.Duration, output=duration_pb2.Duration)
    async def gatedTask(self, *, promise: Promise, message: duration_pb2.Duration) -> duration_pb2.Duration:
        self.started.append(f"task-{message.seconds}")
        try:
            await self.gate.wait()
        except asyncio.CancelledError:
            self.cancelled.append(f"task-{message.seconds}")
            if self.onTaskCancelled == "raise":
                raise RuntimeError("cleanup failed after the cancellation")
            if self.onTaskCancelled == "fulfill":
                await self.async_fulfillPromise(promise, duration_pb2.Duration(seconds=message.seconds))
            return duration_pb2.Duration(seconds=message.seconds)
        return duration_pb2.Duration(seconds=message.seconds)

    @Operator.on_ingress("process")
    async def handle(self, *, input_port: str, message: duration_pb2.Duration):
        del input_port, message
        messageContext = Operator.currentMessageContext()
        traceId = messageContext.trace_id if messageContext is not None else ""
        self.started.append(traceId)
        try:
            await self.gate.wait()
        except asyncio.CancelledError:
            self.cancelled.append(traceId)
            raise
        self.finished.append(traceId)
        return Result(ok=True)


class OperatorLeaseKeeperTests(unittest.IsolatedAsyncioTestCase):
    """The SDK renews what it holds, from receipt to its final ack, and stops at the deadline.

    The real relay and SDK against the fake sidecar, with the lease keeper on a
    clock the test moves, so a lease of 10 s costs no wall time.
    """

    async def asyncSetUp(self) -> None:
        self.clock = FakeLeaseClock(time.time())
        self.harness = _CallHarness()
        _setEnv(self, "LUMEFLOW_OPERATOR_DELIVERY_LEASE_MS", str(_LEASE_MS))
        self.operator = _GatedOperator()
        self.operator._leaseClock = self.clock
        self.sidecar = await self.harness.async_sidecar("gated", self.operator)

    async def asyncTearDown(self) -> None:
        self.operator.gate.set()
        await self.harness.async_close()
        self.assertEqual(self.sidecar.protocolErrors, [])

    def _deadlineTs(self, deadlineInSeconds: Optional[float]) -> Optional[int]:
        if deadlineInSeconds is None:
            return None
        return int((self.clock.nowUnixSeconds() + deadlineInSeconds) * 1_000_000)

    def _delivery(
        self, traceId: str, *, deadlineInSeconds: Optional[float] = None, attempt: int = 1
    ) -> operator_pb2.DeliverRequest:
        delivery = _ingress(1, attempt=attempt, deadlineTs=self._deadlineTs(deadlineInSeconds))
        delivery.message_context.trace_id = traceId
        return delivery

    def _taskDelivery(self, seconds: int, *, deadlineInSeconds: float) -> operator_pb2.DeliverRequest:
        delivery = operator_pb2.DeliverRequest(
            port=Operator.PROMISE_TASK_PORT, message_id=str(uuid.uuid4()), delivery_attempt=1
        )
        delivery.payload.Pack(
            multi_queue_common_pb2.MultiQueuePromiseTaskDelivery(
                root_id=f"task-root-{seconds}",
                index=0,
                task_spec=self.operator.gatedTask(duration_pb2.Duration(seconds=seconds)).spec(),
            )
        )
        delivery.message_context.deadline_ts = self._deadlineTs(deadlineInSeconds)
        return delivery

    def _firstFinalAck(self, messageId: str) -> Optional[operator_pb2.AckRequest]:
        final = [ack for ack in self.sidecar.acks if ack.message_id == messageId and not ack.extend]
        return final[0] if final else None

    def _extends(self, messageId: str) -> int:
        return sum(1 for ack in self.sidecar.acks if ack.message_id == messageId and ack.extend)

    async def _async_renewalStep(self, messageIds: list[str], expected: int) -> None:
        """Advance one renewal interval and wait until each delivery has `expected` extends."""

        await self.clock.async_advance(_RENEWAL_SECONDS)
        await _waitFor(
            lambda: all(self._extends(messageId) >= expected for messageId in messageIds),
            f"{expected} extends of {messageIds}",
        )

    async def test_aQueuedSerialDeliveryIsRenewedWhileItWaits(self) -> None:
        running = self._delivery("running")
        queued = self._delivery("queued")
        self.sidecar.enqueue(running)
        self.sidecar.enqueue(queued)
        await _waitFor(lambda: self.operator.started == ["running"], "the first handler")
        # Read off the stream and queued behind the running serial handler.
        await _waitFor(lambda: self.operator._relay._lease_keeper.heldCount() == 2, "both deliveries held")

        # Nothing is sent before the first interval; then both are renewed
        # every lease/3, the queued one too, for longer than a lease.
        await self.clock.async_advance(_RENEWAL_SECONDS / 2)
        self.assertEqual(self._extends(queued.message_id), 0)
        await self.clock.async_advance(_RENEWAL_SECONDS / 2)
        await _waitFor(lambda: self._extends(queued.message_id) == 1, "the first renewal of the queued delivery")
        for renewal in range(2, 6):
            await self._async_renewalStep([running.message_id, queued.message_id], renewal)
        self.assertEqual(self.operator.started, ["running"])

        self.operator.gate.set()
        await _waitFor(lambda: self.sidecar.ackFor(queued.message_id) is not None, "the queued delivery's ack")
        for delivery in (running, queued):
            final = self.sidecar.ackFor(delivery.message_id)
            self.assertFalse(final.HasField("error"))
            # No renewal follows the final ack.
            lastIndex = max(i for i, ack in enumerate(self.sidecar.acks) if ack.message_id == delivery.message_id)
            self.assertFalse(self.sidecar.acks[lastIndex].extend)

    async def test_aCrashStopsRenewal(self) -> None:
        held = self._delivery("held")
        self.sidecar.enqueue(held)
        await _waitFor(lambda: self.operator.started == ["held"], "the handler")
        await self._async_renewalStep([held.message_id], 1)
        keeper = self.operator._relay._lease_keeper

        # The operator's deliver stream dies, as with a crash: the relay ends,
        # and with it every renewal, though nothing acked the delivery.
        self.sidecar.close()
        await _waitFor(lambda: keeper.heldCount() == 0 and self.clock.sleeperCount() == 0, "renewal stopped")
        extendsAtCrash = self._extends(held.message_id)
        for _ in range(6):
            await self.clock.async_advance(_RENEWAL_SECONDS)
            self.assertEqual(self.clock.sleeperCount(), 0)
        self.assertEqual(self._extends(held.message_id), extendsAtCrash)
        self.assertIsNone(self.sidecar.ackFor(held.message_id))

    async def test_theHandlerIsCancelledAtTheDeadlineAndTheDeliveryIsNotAccepted(self) -> None:
        # A 40 s deadline: renewed every lease/3, then cancelled at the deadline.
        late = self._delivery("late", deadlineInSeconds=40)
        self.sidecar.enqueue(late)
        await _waitFor(lambda: self.operator.started == ["late"], "the handler")
        for renewal in range(1, 12):
            await self._async_renewalStep([late.message_id], renewal)
        self.assertEqual(self.operator.cancelled, [])

        # 37 s in; past 41 s (the deadline plus its grace) the handler is cancelled.
        await self.clock.async_advance(5)
        await _waitFor(lambda: self.sidecar.ackFor(late.message_id) is not None, "the delivery's nack")
        self.assertEqual(self.operator.cancelled, ["late"])
        self.assertEqual(self.operator.finished, [])
        final = self.sidecar.ackFor(late.message_id)
        self.assertEqual(final.error.code, _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED)
        self.assertFalse(final.HasField("service_result"))
        extendsAtDeadline = self._extends(late.message_id)
        await self.clock.async_advance(_LEASE_SECONDS)
        self.assertEqual(self._extends(late.message_id), extendsAtDeadline)

    async def _async_assertTaskCancelledAtDeadlineSettlesNothing(self, seconds: int) -> None:
        task = self._taskDelivery(seconds, deadlineInSeconds=40)
        self.sidecar.enqueue(task)
        await _waitFor(lambda: self.operator.started == [f"task-{seconds}"], "the task")
        # Past 41 s (the deadline plus its grace) the task is cancelled.
        await self.clock.async_advance(42)
        await _waitFor(lambda: self._firstFinalAck(task.message_id) is not None, "the task's nack")
        self.assertEqual(self.operator.cancelled, [f"task-{seconds}"])
        final = self._firstFinalAck(task.message_id)
        self.assertEqual(final.error.code, _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED)
        # Its cancellation is not an application outcome: the Promise is neither failed nor fulfilled.
        self.assertEqual(
            [request.WhichOneof("op") for request in self.sidecar.promiseRequests], ["resolve"]
        )

    async def test_aTaskThatRaisesOnceCancelledAtTheDeadlineDoesNotFailItsPromise(self) -> None:
        self.operator.onTaskCancelled = "raise"
        await self._async_assertTaskCancelledAtDeadlineSettlesNothing(1)

    async def test_aTaskThatReturnsOnceCancelledAtTheDeadlineDoesNotFulfillItsPromise(self) -> None:
        self.operator.onTaskCancelled = "return"
        await self._async_assertTaskCancelledAtDeadlineSettlesNothing(2)

    async def test_aTaskThatFulfillsItselfOnceCancelledAtTheDeadlineSettlesNothing(self) -> None:
        self.operator.onTaskCancelled = "fulfill"
        await self._async_assertTaskCancelledAtDeadlineSettlesNothing(3)

    async def test_renewalsKeepTheirPaceWhenTheWallClockStepsBack(self) -> None:
        held = self._delivery("held")
        self.sidecar.enqueue(held)
        await _waitFor(lambda: self.operator.started == ["held"], "the handler")
        await self._async_renewalStep([held.message_id], 1)
        # An NTP step of the wall clock does not delay the next renewal: it
        # still comes one interval after the last on the monotonic clock.
        self.clock.stepWall(-7)
        await self._async_renewalStep([held.message_id], 2)
        self.clock.stepWall(+20)
        await self._async_renewalStep([held.message_id], 3)
        self.assertEqual(self._extends(held.message_id), 3)

    async def test_aRedeliveryDoesNotWarnAboutTheDeadlineItHasLeft(self) -> None:
        with self.assertLogs("lumecode.actgraph.runtime.v1.operator.lease_keeper", level=logging.WARNING) as logs:
            # A redelivery spent part of the caller's deadline on the lost
            # attempt: what it has left does not say the deadline was short.
            redelivered = self._delivery("redelivered", deadlineInSeconds=20, attempt=2)
            self.sidecar.enqueue(redelivered)
            await _waitFor(lambda: self.operator.started == ["redelivered"], "the handler")
            self.operator.gate.set()
            await _waitFor(lambda: self.sidecar.ackFor(redelivered.message_id) is not None, "the ack")
            self.operator.gate.clear()
            first = self._delivery("first", deadlineInSeconds=25)
            self.sidecar.enqueue(first)
            await _waitFor(lambda: len(self.operator.started) == 2, "the handler")
            self.operator.gate.set()
            await _waitFor(lambda: self.sidecar.ackFor(first.message_id) is not None, "the ack")
        warnings = [record.getMessage() for record in logs.records if "delivery lease" in record.getMessage()]
        self.assertEqual(len(warnings), 1, warnings)
        self.assertIn("delivery on port 'process' has 25.0 s to its deadline", warnings[0])

    async def test_aShortDeadlineWarnsOncePerMinutePerPortAndKind(self) -> None:
        with self.assertLogs("lumecode.actgraph.runtime.v1.operator.lease_keeper", level=logging.WARNING) as logs:
            # Under 3 x 10 s: warned once, not again within the minute.
            for index in range(3):
                delivery = self._delivery(f"short-{index}", deadlineInSeconds=20)
                self.sidecar.enqueue(delivery)
                await _waitFor(lambda: len(self.operator.started) == index + 1, "the handler")
                self.operator.gate.set()
                await _waitFor(lambda: self.sidecar.ackFor(delivery.message_id) is not None, "the ack")
                self.operator.gate.clear()
            # A deadline of 3 leases or more is not warned about.
            longDelivery = self._delivery("long", deadlineInSeconds=31)
            self.sidecar.enqueue(longDelivery)
            await _waitFor(lambda: len(self.operator.started) == 4, "the handler")
            self.operator.gate.set()
            await _waitFor(lambda: self.sidecar.ackFor(longDelivery.message_id) is not None, "the ack")
            self.operator.gate.clear()
            # A minute later it warns again.
            await self.clock.async_advance(61)
            again = self._delivery("again", deadlineInSeconds=20)
            self.sidecar.enqueue(again)
            await _waitFor(lambda: len(self.operator.started) == 5, "the handler")
            self.operator.gate.set()
            await _waitFor(lambda: self.sidecar.ackFor(again.message_id) is not None, "the ack")
            # A startCall timeout under the floor warns on its own port and kind.
            self.operator._shortDeadlineWarner.check(port="lookup", kind="startCall", seconds=5.0)
        warnings = [record.getMessage() for record in logs.records if "delivery lease" in record.getMessage()]
        self.assertEqual(len(warnings), 3, warnings)
        self.assertIn("delivery on port 'process' has 20.0 s to its deadline", warnings[0])
        self.assertIn("delivery on port 'process'", warnings[1])
        self.assertIn("startCall on port 'lookup'", warnings[2])


@operator_ports(
    {
        "ingress": [_port("process", _DURATION)],
        "egress": [],
        "scatter": [{"name": "fanout", "egress": [_port("only", _TIMESTAMP)]}],
        "call": [_callPort("lookup", request=_DURATION, response=_TIMESTAMP)],
        "kv": ["threads"],
    }
)
class _DeadlineOperator(Operator):
    """Runs the scenario a test assigns inside its one ingress activation and records what it raised."""

    def __init__(self) -> None:
        super().__init__()
        self.scenario: Optional[Callable[["_DeadlineOperator"], Any]] = None
        self.raised: list[BaseException] = []

    @Operator.on_ingress("process")
    async def handle(self, *, input_port: str, message: duration_pb2.Duration):
        del input_port, message
        assert self.scenario is not None
        try:
            await self.scenario(self)
        except BaseException as exc:
            self.raised.append(exc)
            raise
        return Result(ok=True)


class OperatorActivationDeadlineTests(unittest.IsolatedAsyncioTestCase):
    """Scatter, KV and Promise calls follow the activation's deadline; a Future read waits a transport outage out."""

    async def asyncSetUp(self) -> None:
        self.clock = FakeLeaseClock(time.time())
        self.harness = _CallHarness()
        _setEnv(self, "LUMEFLOW_OPERATOR_DELIVERY_LEASE_MS", str(_LEASE_MS))
        self.operator = _DeadlineOperator()
        self.operator._leaseClock = self.clock
        self.sidecar = await self.harness.async_sidecar("deadline", self.operator)
        self.sidecar.kvStores = {"threads"}
        self.tool = _ServiceOperator()
        self.toolSidecar = await self.harness.async_sidecar("tool", self.tool)
        self.sidecar.callTargets = {"lookup": (self.toolSidecar, "answer")}

    async def asyncTearDown(self) -> None:
        await self.harness.async_close()
        self.assertEqual(self.sidecar.protocolErrors, [])

    async def _async_runWithDeadline(self, scenario, *, deadlineInSeconds: float) -> operator_pb2.AckRequest:
        self.operator.scenario = scenario
        delivery = _ingress(1, deadlineTs=int((time.time() + deadlineInSeconds) * 1_000_000))
        self.sidecar.enqueue(delivery)
        await _waitFor(lambda: self.sidecar.ackFor(delivery.message_id) is not None, "the delivery's final ack")
        return self.sidecar.ackFor(delivery.message_id)

    def _scatterTimeouts(self) -> list[int]:
        return [
            publish.scatter_payload.timeout_millis_override
            for publish in self.sidecar.publishes
            if publish.WhichOneof("payload_envelope") == "scatter_payload"
        ]

    async def test_aScatterTimeoutDefaultsToAndIsClippedByTheActivationDeadline(self) -> None:
        async def scatter(operator: _DeadlineOperator, timeoutMs: Optional[int]) -> None:
            await operator.async_scatter(
                output_port="fanout",
                messages={"only": (None, timestamp_pb2.Timestamp(seconds=1))},
                timeout_ms=timeoutMs,
            )

        async def scenario(operator: _DeadlineOperator) -> None:
            await scatter(operator, None)
            await scatter(operator, 600_000)
            await scatter(operator, 45_000)

        ack = await self._async_runWithDeadline(scenario, deadlineInSeconds=60)
        self.assertFalse(ack.HasField("error"), ack)
        defaulted, clipped, kept = self._scatterTimeouts()
        # None and a longer timeout both become the time left, about 60 s.
        for timeoutMs in (defaulted, clipped):
            self.assertGreater(timeoutMs, 50_000)
            self.assertLessEqual(timeoutMs, 60_000)
        self.assertEqual(kept, 45_000)

    async def test_kvAndPromiseCallsCarryTheActivationDeadline(self) -> None:
        async def scenario(operator: _DeadlineOperator) -> None:
            await operator.kv("threads").async_get("thread-1")
            await operator.async_startCall("lookup", duration_pb2.Duration(seconds=2))

        ack = await self._async_runWithDeadline(scenario, deadlineInSeconds=90)
        self.assertFalse(ack.HasField("error"), ack)
        kvDeadlines = [deadline for op, deadline in self.sidecar.rpcDeadlines if op == "kv"]
        callDeadlines = [deadline for op, deadline in self.sidecar.rpcDeadlines if op == "create_call"]
        self.assertEqual(len(kvDeadlines), 1)
        self.assertEqual(len(callDeadlines), 1)
        for deadline in kvDeadlines + callDeadlines:
            self.assertIsNotNone(deadline)
            self.assertGreater(deadline, 60)
            self.assertLessEqual(deadline, 90)

    async def test_aFutureReadWaitsATransportOutageOutUntilTheActivationDeadline(self) -> None:
        self.sidecar.failNext["await_future"] = [(_GOOGLE_RPC_CODE_UNAVAILABLE, "leader lost")] * 1000

        async def scenario(operator: _DeadlineOperator) -> None:
            await operator.async_awaitFuture(Future(rootId="70000000-0000-4000-8000-000000000001"))

        self.operator.scenario = scenario
        # A 40 s deadline on the lease clock: four leases of transport failures fit before it.
        delivery = _ingress(1, deadlineTs=int((self.clock.nowUnixSeconds() + 40) * 1_000_000))
        self.sidecar.enqueue(delivery)
        await _waitFor(lambda: len(self.sidecar.awaits()) >= 2, "the reads to fail in transport")
        # 3.3 leases (33 s) of transport failures: the read keeps reading and the delivery stays held.
        for _ in range(10):
            readsBefore = len(self.sidecar.awaits())
            await self.clock.async_advance(_RENEWAL_SECONDS)
            await _waitFor(lambda: len(self.sidecar.awaits()) > readsBefore, "another read after the step")
            self.assertIsNone(self.sidecar.ackFor(delivery.message_id))
        self.assertEqual(self.operator.raised, [])
        # Past the deadline and its grace the lease keeper cancels the handler: the delivery is not accepted.
        await self.clock.async_advance(10)
        await _waitFor(lambda: self.sidecar.ackFor(delivery.message_id) is not None, "the delivery's nack")
        self.assertEqual(self.sidecar.ackFor(delivery.message_id).error.code, _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED)

    async def test_aScatterWithNoTimeoutDoesNotWarnAboutTheActivationDeadline(self) -> None:
        async def scenario(operator: _DeadlineOperator) -> None:
            await operator.async_scatter(
                output_port="fanout", messages={"only": (None, timestamp_pb2.Timestamp(seconds=1))}
            )
            await operator.async_scatter(
                output_port="fanout", messages={"only": (None, timestamp_pb2.Timestamp(seconds=1))}, timeout_ms=5_000
            )

        with self.assertLogs("lumecode.actgraph.runtime.v1.operator.lease_keeper", level=logging.WARNING) as logs:
            ack = await self._async_runWithDeadline(scenario, deadlineInSeconds=20)
        self.assertFalse(ack.HasField("error"), ack)
        warnings = [record.getMessage() for record in logs.records if "to its deadline" in record.getMessage()]
        # The delivery's own warning and the one for the timeout the author set; none for the defaulted scatter.
        self.assertEqual(len(warnings), 2, warnings)
        self.assertIn("delivery on port 'process'", warnings[0])
        self.assertIn("scatter on port 'fanout' has 5.0 s", warnings[1])


if __name__ == "__main__":
    unittest.main()
