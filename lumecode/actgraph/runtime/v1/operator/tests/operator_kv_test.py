"""The Python SDK side of declared KV stores (dataflow model §6.1, sidecar design §13.5).

The operator talks to a fake sidecar over a Unix socket. The fake serves
`OperatorSidecar.Kv` as the C++ sidecar does: it refuses a name the node did not
declare, keeps each key's value and version, takes every version from one
log-index counter shared by all writes, answers a refused write in-band with the
key's current version, and pages a list in key order.
"""

import logging
import os
import tempfile
import unittest
from dataclasses import dataclass

from typing import Any, Callable, Optional

from google.protobuf import duration_pb2, timestamp_pb2
from google.protobuf.message import Message
from grpclib.client import Channel
from grpclib.const import Status as GrpcStatus
from grpclib.exceptions import GRPCError
from grpclib.server import Server

from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import multi_queue_common_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result

from lumecode.actgraph.runtime.v1.operator import operator_grpc, operator_pb2
from lumecode.actgraph.runtime.v1.operator.kv_store import (
    KvConflictError,
    KvEntry,
    KvKeyAbsentError,
    KvKeyExistsError,
    KvPage,
    KvRequestError,
    KvVersionMismatchError,
)
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports
from lumecode.actgraph.runtime.v1.operator.promise import Promise

logging.basicConfig(level=logging.INFO)

_GOOGLE_RPC_CODE_NOT_FOUND = 5
_GOOGLE_RPC_CODE_INVALID_ARGUMENT = 3
_GOOGLE_RPC_CODE_UNIMPLEMENTED = 12
_GOOGLE_RPC_CODE_UNAVAILABLE = 14
_GOOGLE_RPC_CODE_DEADLINE_EXCEEDED = 4
_GOOGLE_RPC_CODE_CANCELLED = 1
_GOOGLE_RPC_CODE_RESOURCE_EXHAUSTED = 8
_TIMESTAMP = timestamp_pb2.Timestamp.DESCRIPTOR.full_name
_DURATION = duration_pb2.Duration.DESCRIPTOR.full_name
_MAX_VALUE_BYTES = 64
_DEFAULT_PAGE_SIZE = 100


def _port(name: str) -> dict:
    return {"name": name, "serialization_format": "PROTO", "type_url": f"type.googleapis.com/{_DURATION}"}


@operator_ports({"ingress": [], "egress": [_port("out")], "kv": ["threads", "checkpoints"]})
class _KvOperator(Operator):
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "service": [
            {
                "name": "answer",
                "request": {"serialization_format": "PROTO", "type_url": f"type.googleapis.com/{_DURATION}"},
                "response": {"serialization_format": "PROTO", "type_url": f"type.googleapis.com/{_TIMESTAMP}"},
            }
        ],
        "kv": ["threads"],
    }
)
class _KvServiceOperator(Operator):
    """A service handler and a Promise task that each run `behavior`, which reads the `threads` store."""

    def __init__(self) -> None:
        super().__init__()
        self.behavior: Callable[["_KvServiceOperator"], Any] = _readThread

    @Operator.on_service("answer")
    async def answer(self, request: duration_pb2.Duration) -> timestamp_pb2.Timestamp:
        await self.behavior(self)
        return timestamp_pb2.Timestamp(seconds=request.seconds)

    @Operator.task("lookup", input=duration_pb2.Duration, output=duration_pb2.Duration)
    async def lookup(self, *, promise: Promise, message: Message) -> duration_pb2.Duration:
        await self.behavior(self)
        return duration_pb2.Duration(seconds=message.seconds)


async def _readThread(operator: _KvServiceOperator) -> None:
    await operator.kv("threads").async_get("t1/")


async def _createThreadTwice(operator: _KvServiceOperator) -> None:
    await operator.kv("threads").async_createIfAbsent("t1/", b"IDLE")
    await operator.kv("threads").async_createIfAbsent("t1/", b"IDLE")


@dataclass
class _Record:
    value: bytes
    version: int


class _FakeKvSidecar(operator_grpc.OperatorSidecarBase):
    """Serves OperatorSidecar.Kv for the node's declared stores; Publish, Ack and Promise are unused."""

    def __init__(self, declared: tuple[str, ...]) -> None:
        self.stores: dict[str, dict[str, _Record]] = {name: {} for name in declared}
        self.requests: list[operator_pb2.KvRequest] = []
        self.logIndex = 100
        # The next Kv call answers this code in KvResponse.error (the sidecar's
        # answer when the substrate fails), or fails the RPC itself (transport).
        self.nextErrorCode: Optional[int] = None
        self.nextTransportFailure = False
        self.promiseRequests: list[operator_pb2.PromiseRequest] = []

    async def Publish(self, stream) -> None:
        raise NotImplementedError

    async def Ack(self, stream) -> None:
        raise NotImplementedError

    async def Promise(self, stream) -> None:
        # The task runner's resolve finds the node pending at the delivery's
        # epoch; fulfill and fail are recorded and succeed.
        request = await stream.recv_message()
        self.promiseRequests.append(request)
        response = operator_pb2.PromiseResponse()
        if request.WhichOneof("op") == "resolve":
            response.result.root_id = request.resolve.root_id
            response.result.node_state = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
            response.result.delivery_epoch = request.resolve.epoch
        await stream.send_message(response)

    async def Kv(self, stream) -> None:
        request = await stream.recv_message()
        self.requests.append(request)
        if self.nextTransportFailure:
            self.nextTransportFailure = False
            raise GRPCError(GrpcStatus.UNAVAILABLE, "sidecar connection lost")
        if self.nextErrorCode is not None:
            response = operator_pb2.KvResponse()
            response.error.code = self.nextErrorCode
            response.error.message = "KV read barrier failed"
            self.nextErrorCode = None
            await stream.send_message(response)
            return
        await stream.send_message(self._answer(request))

    def promiseOps(self) -> list[str]:
        return [request.WhichOneof("op") for request in self.promiseRequests]

    def _answer(self, request: operator_pb2.KvRequest) -> operator_pb2.KvResponse:
        response = operator_pb2.KvResponse()
        store = self.stores.get(request.kv_name)
        if store is None:
            response.error.code = _GOOGLE_RPC_CODE_NOT_FOUND
            response.error.message = f"no declared KV store named {request.kv_name}"
            return response
        op = request.WhichOneof("op")
        if op == "get":
            record = store.get(request.get.key)
            response.kv.found = record is not None
            if record is not None:
                response.kv.value = record.value
                response.kv.version = record.version
        elif op == "create_if_absent":
            if len(request.create_if_absent.value) > _MAX_VALUE_BYTES:
                response.error.code = _GOOGLE_RPC_CODE_INVALID_ARGUMENT
                response.error.message = "value is over max_value_bytes"
                return response
            record = store.get(request.create_if_absent.key)
            if record is not None:
                response.outcome = operator_pb2.KV_OUTCOME_KEY_EXISTS
                response.kv.found = True
                response.kv.current_version = record.version
                return response
            store[request.create_if_absent.key] = _Record(request.create_if_absent.value, self._nextVersion())
            response.kv.version = store[request.create_if_absent.key].version
        elif op in ("compare_and_set", "delete"):
            operation = getattr(request, op)
            record = store.get(operation.key)
            if record is None or record.version != operation.expected_version:
                response.outcome = (
                    operator_pb2.KV_OUTCOME_KEY_ABSENT if record is None else operator_pb2.KV_OUTCOME_VERSION_MISMATCH
                )
                response.kv.found = record is not None
                response.kv.current_version = 0 if record is None else record.version
                return response
            if op == "delete":
                del store[operation.key]
            else:
                store[operation.key] = _Record(operation.value, self._nextVersion())
                response.kv.version = store[operation.key].version
        elif op == "list":
            limit = request.list.limit or _DEFAULT_PAGE_SIZE
            keys = sorted(
                key for key in store if key.startswith(request.list.prefix) and key > request.list.page_token
            )
            for key in keys[:limit]:
                response.kv.entries.add(key=key, value=store[key].value, version=store[key].version)
            if len(keys) > limit:
                response.kv.next_page_token = keys[limit - 1]
        else:
            response.error.code = _GOOGLE_RPC_CODE_UNIMPLEMENTED
            response.error.message = f"no operation {op}"
            return response
        response.outcome = operator_pb2.KV_OUTCOME_OK
        return response

    def _nextVersion(self) -> int:
        # Every write is a log entry; other entries take indexes too.
        self.logIndex += 3
        return self.logIndex


class OperatorKvTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        socketPath = os.path.join(self._tempDir.name, "sidecar.sock")
        self._sidecar = _FakeKvSidecar(declared=("threads", "checkpoints"))
        self._server = Server([self._sidecar])
        await self._server.start(path=socketPath)
        self._channel = Channel(path=socketPath)
        self._operator = _KvOperator()
        self._operator._sidecar_stub = operator_grpc.OperatorSidecarStub(self._channel)

    async def asyncTearDown(self) -> None:
        self._channel.close()
        self._server.close()
        await self._server.wait_closed()
        self._tempDir.cleanup()

    async def test_writesAndReadsGoToTheDeclaredStoreWithLogIndexVersions(self):
        threads = self._operator.kv("threads")

        self.assertIsNone(await threads.async_get("t1/"))
        created = await threads.async_createIfAbsent("t1/", b"IDLE")
        self.assertEqual(await threads.async_get("t1/"), KvEntry(key="t1/", value=b"IDLE", version=created))
        updated = await threads.async_compareAndSet("t1/", created, b"RUNNING")
        self.assertGreater(updated, created)
        self.assertEqual((await threads.async_get("t1/")).value, b"RUNNING")
        await threads.async_delete("t1/", updated)
        self.assertIsNone(await threads.async_get("t1/"))
        # A re-created key gets a higher version than the deleted one: no ABA.
        recreated = await threads.async_createIfAbsent("t1/", b"IDLE")
        self.assertGreater(recreated, updated)

        self.assertEqual(
            [request.WhichOneof("op") for request in self._sidecar.requests],
            ["get", "create_if_absent", "get", "compare_and_set", "get", "delete", "get", "create_if_absent"],
        )
        self.assertTrue(all(request.kv_name == "threads" for request in self._sidecar.requests))
        self.assertEqual(self._sidecar.requests[3].compare_and_set.expected_version, created)
        self.assertEqual(self._sidecar.requests[5].delete.expected_version, updated)
        self.assertEqual(self._sidecar.stores["checkpoints"], {})
        # The same store object each time.
        self.assertIs(self._operator.kv("threads"), threads)

    async def test_refusedWritesRaiseTypedConflictsWithTheCurrentVersion(self):
        threads = self._operator.kv("threads")
        version = await threads.async_createIfAbsent("t1/", b"IDLE")

        with self.assertRaises(KvKeyExistsError) as exists:
            await threads.async_createIfAbsent("t1/", b"OTHER")
        self.assertEqual((exists.exception.key, exists.exception.currentVersion), ("t1/", version))

        with self.assertRaises(KvVersionMismatchError) as mismatch:
            await threads.async_compareAndSet("t1/", version - 1, b"RUNNING")
        self.assertEqual(
            (mismatch.exception.expectedVersion, mismatch.exception.currentVersion),
            (version - 1, version),
        )
        with self.assertRaises(KvVersionMismatchError) as deleteMismatch:
            await threads.async_delete("t1/", version + 1)
        self.assertEqual(deleteMismatch.exception.currentVersion, version)

        with self.assertRaises(KvKeyAbsentError) as absent:
            await threads.async_compareAndSet("t2/", 1, b"RUNNING")
        self.assertEqual(absent.exception.key, "t2/")
        with self.assertRaises(KvKeyAbsentError):
            await threads.async_delete("t2/", 1)
        # Every refusal is a conflict, not a request failure, and changed nothing.
        self.assertTrue(issubclass(KvKeyAbsentError, KvConflictError))
        self.assertFalse(issubclass(KvRequestError, KvConflictError))
        self.assertEqual(await threads.async_get("t1/"), KvEntry(key="t1/", value=b"IDLE", version=version))
        self.assertIsNone(await threads.async_get("t2/"))

    async def test_listPagesInKeyOrderWithTheContinuationToken(self):
        threads = self._operator.kv("threads")
        versions = {}
        for key in ("t1/ns/writes/c1/b", "t1/ns", "t1/ns/writes/c1/a", "t2/ns", "t1/ns/writes/c1/c"):
            versions[key] = await threads.async_createIfAbsent(key, key.encode())

        first = await threads.async_list("t1/ns/writes/c1/", limit=2)
        self.assertEqual(
            first,
            KvPage(
                entries=(
                    KvEntry(key="t1/ns/writes/c1/a", value=b"t1/ns/writes/c1/a", version=versions["t1/ns/writes/c1/a"]),
                    KvEntry(key="t1/ns/writes/c1/b", value=b"t1/ns/writes/c1/b", version=versions["t1/ns/writes/c1/b"]),
                ),
                nextPageToken=first.nextPageToken,
            ),
        )
        self.assertTrue(first.nextPageToken)
        second = await threads.async_list("t1/ns/writes/c1/", limit=2, after=first.nextPageToken)
        self.assertEqual([entry.key for entry in second.entries], ["t1/ns/writes/c1/c"])
        self.assertEqual(second.nextPageToken, "")
        everything = await threads.async_list()
        self.assertEqual([entry.key for entry in everything.entries], sorted(versions))

    async def test_aFailureThatIsNotTheKvsAnswerIsARequestError(self):
        threads = self._operator.kv("threads")
        with self.assertRaises(KvRequestError) as tooBig:
            await threads.async_createIfAbsent("t1/", b"x" * (_MAX_VALUE_BYTES + 1))
        self.assertEqual(tooBig.exception.code, _GOOGLE_RPC_CODE_INVALID_ARGUMENT)
        self.assertIsNone(await threads.async_get("t1/"))

        # A node whose sidecar did not attach the store refuses it by name.
        del self._sidecar.stores["checkpoints"]
        with self.assertRaises(KvRequestError) as undeclared:
            await self._operator.kv("checkpoints").async_get("k")
        self.assertEqual(undeclared.exception.code, _GOOGLE_RPC_CODE_NOT_FOUND)
        self.assertEqual(undeclared.exception.kvName, "checkpoints")

    async def test_anUndeclaredNameAndBadArgumentsAreRefusedBeforeTheSidecar(self):
        with self.assertRaisesRegex(ValueError, "declares no KV store 'sessions'"):
            self._operator.kv("sessions")
        threads = self._operator.kv("threads")
        with self.assertRaises(TypeError):
            await threads.async_get("")
        with self.assertRaises(TypeError):
            await threads.async_createIfAbsent("k", "not bytes")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            await threads.async_compareAndSet("k", 0, b"v")
        with self.assertRaises(TypeError):
            await threads.async_list(limit=-1)
        self.assertEqual(self._sidecar.requests, [])

    async def test_aKvCallBeforeConnectRaises(self):
        operator = _KvOperator()
        with self.assertRaisesRegex(RuntimeError, "not connected"):
            await operator.kv("threads").async_get("k")


def _serviceDelivery(messageId: str) -> operator_pb2.DeliverRequest:
    delivery = operator_pb2.DeliverRequest(port="answer", message_id=messageId, delivery_attempt=1)
    delivery.service_payload.request.Pack(duration_pb2.Duration(seconds=3))
    return delivery


def _taskDelivery(operator: _KvServiceOperator) -> operator_pb2.DeliverRequest:
    delivery = operator_pb2.DeliverRequest(
        port=Operator.PROMISE_TASK_PORT,
        message_id="50000000-0000-4000-8000-0000000000aa",
        delivery_attempt=1,
    )
    delivery.payload.Pack(
        multi_queue_common_pb2.MultiQueuePromiseTaskDelivery(
            root_id="60000000-0000-4000-8000-0000000000aa",
            index=0,
            task_spec=operator.lookup(duration_pb2.Duration(seconds=3)).spec(),
        )
    )
    return delivery


class OperatorKvInfrastructureFailureTest(unittest.IsolatedAsyncioTestCase):
    """A KV failure that is not the KV's answer nacks the delivery, as a Promise command's does."""

    async def asyncSetUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        socketPath = os.path.join(self._tempDir.name, "sidecar.sock")
        self._sidecar = _FakeKvSidecar(declared=("threads",))
        self._server = Server([self._sidecar])
        await self._server.start(path=socketPath)
        self._channel = Channel(path=socketPath)
        self._operator = _KvServiceOperator()
        self._operator._sidecar_stub = operator_grpc.OperatorSidecarStub(self._channel)

    async def asyncTearDown(self) -> None:
        self._channel.close()
        self._server.close()
        await self._server.wait_closed()
        self._tempDir.cleanup()

    async def test_aTransientKvFailureInAServiceHandlerNacksTheDelivery(self):
        for failure in ("UNAVAILABLE", "DEADLINE_EXCEEDED", "CANCELLED", "transport"):
            with self.subTest(failure=failure):
                messageId = f"40000000-0000-4000-8000-0000000000{len(self._sidecar.requests):02d}"
                if failure == "transport":
                    self._sidecar.nextTransportFailure = True
                else:
                    self._sidecar.nextErrorCode = {
                        "UNAVAILABLE": _GOOGLE_RPC_CODE_UNAVAILABLE,
                        "DEADLINE_EXCEEDED": _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED,
                        "CANCELLED": _GOOGLE_RPC_CODE_CANCELLED,
                    }[failure]

                result = await self._operator._async_processDeliverRequest(_serviceDelivery(messageId))

                self.assertEqual(result.ok, False, result.message)
                self.assertNotIn(("answer", messageId), self._operator._pendingServiceResults)

                # The redelivery reaches the KV and answers.
                retried = await self._operator._async_processDeliverRequest(_serviceDelivery(messageId))
                self.assertTrue(retried.ok, retried.message)
                answer = self._operator._pendingServiceResults[("answer", messageId)]
                self.assertTrue(answer.HasField("response"))

    async def test_kvAnswersAndRefusalsInAServiceHandlerStayApplicationErrors(self):
        for behavior, errorType in ((_createThreadTwice, "KvKeyExistsError"), (None, "KvRequestError")):
            with self.subTest(errorType=errorType):
                messageId = f"40000000-0000-4000-8000-0000000001{len(self._sidecar.requests):02d}"
                self._sidecar.stores["threads"].clear()
                if behavior is None:
                    self._operator.behavior = _readThread
                    self._sidecar.nextErrorCode = _GOOGLE_RPC_CODE_RESOURCE_EXHAUSTED
                else:
                    self._operator.behavior = behavior

                result = await self._operator._async_processDeliverRequest(_serviceDelivery(messageId))

                self.assertTrue(result.ok, result.message)
                error = self._operator._pendingServiceResults[("answer", messageId)].error
                self.assertEqual((error.kind, error.type), (multi_queue_common_pb2.APPLICATION, errorType))

    async def test_aTransientKvFailureInAPromiseTaskNacksAndLeavesThePromisePending(self):
        self._sidecar.nextErrorCode = _GOOGLE_RPC_CODE_UNAVAILABLE

        result = await self._operator._async_processDeliverRequest(_taskDelivery(self._operator))

        self.assertFalse(result.ok)
        self.assertEqual(self._sidecar.promiseOps(), ["resolve"])

        # The redelivery runs the task again and fulfills the Promise.
        retried = await self._operator._async_processDeliverRequest(_taskDelivery(self._operator))
        self.assertTrue(retried.ok, retried.message)
        self.assertEqual(self._sidecar.promiseOps(), ["resolve", "resolve", "fulfill"])

    async def test_aKvConflictInAPromiseTaskFailsItsPromise(self):
        self._operator.behavior = _createThreadTwice

        result = await self._operator._async_processDeliverRequest(_taskDelivery(self._operator))

        self.assertTrue(result.ok, result.message)
        self.assertEqual(self._sidecar.promiseOps(), ["resolve", "fail"])
        failed = self._sidecar.promiseRequests[1].fail.error
        self.assertEqual(failed.error_kind, multi_queue_common_pb2.APPLICATION)
        self.assertTrue(failed.inline_bytes.startswith(b"KvKeyExistsError: "), failed.inline_bytes)


class OperatorPortsKvSectionTest(unittest.TestCase):
    def test_theKvSectionIsReadSortedIntoTheContract(self):
        self.assertEqual(_KvOperator.operatorPorts().kv, ("checkpoints", "threads"))

        @operator_ports({"ingress": [], "egress": [_port("out")]})
        class _NoKv(Operator):
            pass

        self.assertEqual(_NoKv.operatorPorts().kv, ())

    def test_badKvSectionsAreRefused(self):
        for section, error in (
            ("threads", TypeError),
            ([""], TypeError),
            (["has space"], TypeError),
            (["x" * 129], TypeError),
            ([7], TypeError),
            (["threads", "threads"], ValueError),
        ):
            with self.subTest(section=section):
                with self.assertRaises(error):

                    @operator_ports({"ingress": [], "egress": [_port("out")], "kv": section})
                    class _Bad(Operator):
                        pass


if __name__ == "__main__":
    unittest.main()
