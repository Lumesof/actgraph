import asyncio
import collections.abc
import contextlib
import os
import queue
import tempfile
import threading
import unittest
import uuid
from typing import Any, Optional
from unittest.mock import MagicMock, patch

from google.protobuf import duration_pb2
from google.protobuf import timestamp_pb2
from google.protobuf.message import Message
from google.rpc import status_pb2
from grpclib.client import Channel
from grpclib.const import Status as GrpcStatus
from grpclib.exceptions import GRPCError
from grpclib.server import Server

from google.protobuf import any_pb2

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
    multi_queue_result_pb2,
)
from lumecode.actgraph.runtime.v1.operator import operator_grpc, operator_pb2
from lumecode.actgraph.runtime.v1.operator import promise as promise_api
from lumecode.actgraph.runtime.v1.operator.promise import (
    Future,
    Promise,
    PromiseError,
    PromiseFailedError,
    PromiseQuotaError,
    StalePromiseError,
)
from lumecode.actgraph.runtime.v1.operator.operator import (
    _OUTPUT_SLOT_DOMAIN,
    Operator,
    OperatorPorts,
    _deterministicOutputMessageId,
    operator_ports,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import MessageContext, Result


# Publishing outside ingress or gather dispatch has no invocation identity to
# derive an output slot from, so tests that call the publish APIs directly must
# supply an explicit idempotency root the same way production code would.
_TEST_IDEMPOTENCY_ROOT = "3f2504e0-4f89-41d3-9a0c-0305e82c3301"


class _DummyStream:
    def __init__(self) -> None:
        self.sent: list[Any] = []
        self._incoming: queue.Queue[Optional[Any]] = queue.Queue()
        self.closed = threading.Event()
        self.sent_event = asyncio.Event()

    async def recvMessage(self):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self._incoming.get)

    async def sendMessage(self, request: Any):
        self.sent.append(request)
        self.sent_event.set()

    recv_message = recvMessage
    send_message = sendMessage

    async def end(self):
        self.closed.set()

    def close(self) -> None:
        self._incoming.put(None)


class _AutoPublishResponseStream(_DummyStream):
    def __init__(
        self,
        *,
        error: Optional[status_pb2.Status] = None,
        disposition: int = operator_pb2.PUBLISH_DISPOSITION_UNSPECIFIED,
    ) -> None:
        super().__init__()
        self._error = status_pb2.Status()
        self._disposition = disposition
        if error is not None:
            self._error.CopyFrom(error)

    async def sendMessage(self, request: Any):
        await super().sendMessage(request)
        if not isinstance(request, operator_pb2.DeliverRequest):
            return
        publish_response = operator_pb2.PublishResponse(
            port=request.port,
            message_id=request.message_id,
            disposition=self._disposition,
        )
        if self._error.code != 0 or bool(self._error.message):
            publish_response.error.CopyFrom(self._error)
        self._incoming.put(publish_response)

    send_message = sendMessage


class _FailingAckStream(_DummyStream):
    async def sendMessage(self, request: Any):
        del request
        raise FileNotFoundError("sidecar socket not ready")

    send_message = sendMessage


class _StubWithStream:
    def __init__(self, publish_stream: _DummyStream, ack_stream: _DummyStream) -> None:
        self.publish_stream = publish_stream
        self.ack_stream = ack_stream
        self.publish_calls = 0
        self.ack_calls = 0

    def Publish(self):
        self.publish_calls += 1
        return self.publish_stream

    def Ack(self):
        self.ack_calls += 1
        return self.ack_stream


def _protoPort(*, name: str, typeUrl: str) -> dict[str, Any]:
    return {
        "name": name,
        "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
        "type_url": typeUrl,
    }


def _buildOperatorPorts(
    *,
    ingress: list[tuple[str, str]],
    egress: list[tuple[str, str]],
) -> dict[str, list[dict[str, Any]]]:
    return {
        "ingress": [_protoPort(name=name, typeUrl=typeUrl) for name, typeUrl in ingress],
        "egress": [_protoPort(name=name, typeUrl=typeUrl) for name, typeUrl in egress],
    }


def _protoScatterPort(*, name: str, egressSubports: list[tuple[str, str]]) -> dict[str, Any]:
    return {
        "name": name,
        "egress": [_protoPort(name=subportName, typeUrl=typeUrl) for subportName, typeUrl in egressSubports],
    }


def _protoGatherPort(*, name: str, ingressSubports: list[tuple[str, str]]) -> dict[str, Any]:
    return {
        "name": name,
        "ingress": [_protoPort(name=subportName, typeUrl=typeUrl) for subportName, typeUrl in ingressSubports],
    }


def _buildGatherDeliverRequest(
    *,
    inputPort: str,
    messageId: str,
    payloadsBySubport: dict[str, Message],
    masterTraceId: Optional[str] = None,
) -> operator_pb2.DeliverRequest:
    request = operator_pb2.DeliverRequest(port=inputPort, message_id=messageId)
    if masterTraceId is not None:
        request.gather_payload.master_message_context.trace_id = masterTraceId
    for subportName, payloadMessage in payloadsBySubport.items():
        request.gather_payload.subport_payloads[subportName].Pack(payloadMessage)
    return request


class OperatorDecoratorTests(unittest.TestCase):
    def testDefaultEventName(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class SampleOperator(Operator):
            @Operator.on_ingress("process")
            def process(self, *, input_port: str, message: Message):
                self.process_port = input_port
                return message.seconds

        op = SampleOperator()
        result = op.dispatch(input_port="process", message=timestamp_pb2.Timestamp(seconds=5))
        self.assertEqual(result, 5)
        self.assertEqual(op.process_port, "process")
        self.assertIn("process", op.handlers())

    def testCustomEventName(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("custom", "type")],
                egress=[],
            )
        )
        class CustomOperator(Operator):
            @Operator.on_ingress("custom")
            def handle(self, *, input_port: str, message: Message):
                self.last_port = input_port
                return message

        op = CustomOperator()
        payload = timestamp_pb2.Timestamp(seconds=123)
        self.assertEqual(
            op.dispatch(input_port="custom", message=payload),
            payload,
        )
        self.assertEqual(op.last_port, "custom")
        self.assertNotIn("handle", op.handlers())
        self.assertIn("custom", op.handlers())

    def testRequiresOperatorPortsDecorator(self):
        class MissingOperatorPortsDecoratorOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                return message

        with self.assertRaisesRegex(TypeError, "must be decorated with @operator_ports"):
            MissingOperatorPortsDecoratorOperator()

    def testDispatchMissingHandlerReturnsNotFound(self):
        @operator_ports(_buildOperatorPorts(ingress=[], egress=[]))
        class NoHandlers(Operator):
            pass

        op = NoHandlers()
        result = op.dispatch(input_port="unknown", message=timestamp_pb2.Timestamp())
        self.assertIsInstance(result, Result)
        self.assertFalse(result.ok)
        self.assertEqual(result.message, "handler for input_port 'unknown' not found")

    def testDuplicateEventRegistrationFails(self):
        with self.assertRaises(ValueError):
            class DuplicateEvents(Operator):
                @Operator.on_ingress("event")
                def first(self, *, input_port: str, message: Message):
                    return None

                @Operator.on_ingress("event")
                def second(self, *, input_port: str, message: Message):
                    return None

    def testDuplicateGatherEventRegistrationFails(self):
        with self.assertRaises(ValueError):
            class DuplicateGatherEvents(Operator):
                @Operator.on_gather("fanin")
                def first(self, *, input_port: str, message: Message):
                    return None

                @Operator.on_gather("fanin")
                def second(self, *, input_port: str, message: Message):
                    return None

    def testHandlerRequiresInputPortAndMessageParameters(self):
        with self.assertRaises(TypeError):
            class MissingKwargs(Operator):
                @Operator.on_ingress("bad")
                def bad(self):
                    return None

        with self.assertRaises(TypeError):
            class MissingMessage(Operator):
                @Operator.on_ingress("bad")
                def bad(self, *, input_port: str):
                    return None

    def testHandlerRejectsExtraKeywordOnlyParameter(self):
        with self.assertRaises(TypeError):
            class KeywordMessageIdOperator(Operator):
                @Operator.on_ingress("process")
                def handle(self, *, input_port: str, message: Message, message_id: Optional[str] = None):
                    _ = (input_port, message, message_id)
                    return None

    def testOperatorPortsRequiresOnPortDeclaration(self):
        with self.assertRaisesRegex(ValueError, "@operator_ports ingress does not declare it"):
            @operator_ports(_buildOperatorPorts(ingress=[], egress=[]))
            class MissingIngressPortOperator(Operator):
                @Operator.on_ingress("process")
                def handle(self, *, input_port: str, message: Message):
                    _ = (input_port, message)
                    return None

    def testOperatorPortsRequiresHandlerForEveryDeclaredIngress(self):
        with self.assertRaisesRegex(ValueError, "has no Operator.on_ingress handler"):
            @operator_ports(
                _buildOperatorPorts(
                    ingress=[("process", "pkg.InType")],
                    egress=[],
                )
            )
            class MissingHandlerOperator(Operator):
                pass

    def testOperatorPortsRequiresOnGatherPortDeclaration(self):
        with self.assertRaisesRegex(ValueError, "@operator_ports gather does not declare it"):
            @operator_ports(
                {
                    "ingress": [],
                    "egress": [],
                    "gather": [],
                }
            )
            class MissingGatherPortOperator(Operator):
                @Operator.on_gather("fanin")
                def handle(self, *, input_port: str, message: Message):
                    _ = (input_port, message)
                    return None

    def testOperatorPortsAllowsHandlerWithoutOnTypeDeclaration(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", "pkg.SomeType")],
                egress=[],
            )
        )
        class IngressTypeFromOperatorPorts(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                _ = (input_port, message)
                return None

    def testOperatorPortsAllowsMatchingDeclaration(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", "pkg.InType")],
                egress=[("out", "pkg.OutType")],
            )
        )
        class MatchingPortsOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                _ = (input_port, message)
                return None

        contract = MatchingPortsOperator._operatorPortContract()
        self.assertIn("out", contract["egress"])


_TIMESTAMP_TYPE_URL = "type.googleapis.com/google.protobuf.Timestamp"
_DURATION_TYPE_URL = "type.googleapis.com/google.protobuf.Duration"


@operator_ports(
    {
        "ingress": [_protoPort(name="process", typeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
        "egress": [_protoPort(name="out", typeUrl=duration_pb2.Duration.DESCRIPTOR.full_name)],
        "scatter": [
            _protoScatterPort(
                name="fanout",
                egressSubports=[("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        ],
        "gather": [
            _protoGatherPort(
                name="fanin",
                ingressSubports=[("right", duration_pb2.Duration.DESCRIPTOR.full_name)],
            )
        ],
    }
)
class _AllSectionsOperator(Operator):
    @Operator.on_ingress("process")
    def handle(self, *, input_port: str, message: Message):
        del input_port, message
        return Result(ok=True)


def _protoCallPort(*, name: str, requestTypeUrl: str, responseTypeUrl: str) -> dict[str, Any]:
    return {
        "name": name,
        "request": {"serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO, "type_url": requestTypeUrl},
        "response": {"serialization_format": "PROTO", "type_url": responseTypeUrl},
    }


@operator_ports(
    {
        "ingress": [_protoPort(name="process", typeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
        "egress": [],
        "call": [
            {
                **_protoCallPort(
                    name="lookup",
                    requestTypeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name,
                    responseTypeUrl=duration_pb2.Duration.DESCRIPTOR.full_name,
                ),
                "description": "Looks the time up.",
            },
            _protoCallPort(
                name="plain",
                requestTypeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name,
                responseTypeUrl=duration_pb2.Duration.DESCRIPTOR.full_name,
            ),
        ],
        "service": [
            _protoCallPort(
                name="answer",
                requestTypeUrl=duration_pb2.Duration.DESCRIPTOR.full_name,
                responseTypeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name,
            )
        ],
    }
)
class _CallAndServiceOperator(Operator):
    @Operator.on_ingress("process")
    def handle(self, *, input_port: str, message: Message):
        del input_port, message
        return Result(ok=True)

    @Operator.on_service("answer")
    async def answer(self, request: duration_pb2.Duration) -> timestamp_pb2.Timestamp:
        return timestamp_pb2.Timestamp(seconds=request.seconds)


class OperatorCallPortsTests(unittest.TestCase):
    """The `call` and `service` sections of @operator_ports (dataflow model §7.1)."""

    def test_operatorPortsReadsCallAndServiceSections(self) -> None:
        ports = _CallAndServiceOperator.operatorPorts()

        self.assertEqual(
            dict(ports.call["lookup"]["request"]),
            {
                "serialization_format": int(opnet_types_pb2.OpNetPayloadType.PROTO),
                "serialization_format_name": "PROTO",
                "type_url": _TIMESTAMP_TYPE_URL,
            },
        )
        self.assertEqual(ports.call["lookup"]["response"]["type_url"], _DURATION_TYPE_URL)
        self.assertEqual(ports.call["lookup"]["description"], "Looks the time up.")
        self.assertNotIn("description", ports.call["plain"])
        self.assertEqual(ports.service["answer"]["request"]["type_url"], _DURATION_TYPE_URL)
        self.assertEqual(ports.service["answer"]["response"]["type_url"], _TIMESTAMP_TYPE_URL)
        with self.assertRaises(TypeError):
            ports.call["lookup"]["request"]["type_url"] = _DURATION_TYPE_URL

    def test_operatorWithoutCallPortsHasEmptySections(self) -> None:
        ports = _AllSectionsOperator.operatorPorts()

        self.assertEqual((dict(ports.call), dict(ports.service)), ({}, {}))

    def test_descriptionIsAStringOnACallEntryOnly(self) -> None:
        callPort = {
            **_protoCallPort(name="lookup", requestTypeUrl=_TIMESTAMP_TYPE_URL, responseTypeUrl=_DURATION_TYPE_URL),
            "description": 3,
        }
        with self.assertRaisesRegex(TypeError, r"call\[0\]\.description must be a string"):
            @operator_ports({"ingress": [], "egress": [], "call": [callPort]})
            class _NumberDescriptionOperator(Operator):
                pass

        servicePort = {**callPort, "description": "a service entry takes none"}
        with self.assertRaisesRegex(TypeError, r"service\[0\] requires exactly .*extra=\['description'\]"):
            @operator_ports({"ingress": [], "egress": [], "service": [servicePort]})
            class _ServiceDescriptionOperator(Operator):
                pass

    def test_callPortWithoutResponseIsRejected(self) -> None:
        callPort = _protoCallPort(name="lookup", requestTypeUrl=_TIMESTAMP_TYPE_URL, responseTypeUrl=_DURATION_TYPE_URL)
        del callPort["response"]

        with self.assertRaisesRegex(TypeError, r"call\[0\] requires exactly .*missing=\['response'\]"):
            @operator_ports({"ingress": [], "egress": [], "call": [callPort]})
            class _MissingResponseOperator(Operator):
                pass

    def test_callPayloadWithAnExtraKeyIsRejected(self) -> None:
        servicePort = _protoCallPort(name="answer", requestTypeUrl=_TIMESTAMP_TYPE_URL, responseTypeUrl=_DURATION_TYPE_URL)
        servicePort["request"]["name"] = "answer"

        with self.assertRaisesRegex(TypeError, r"service\[0\]\.request requires exactly .*extra=\['name'\]"):
            @operator_ports({"ingress": [], "egress": [], "service": [servicePort]})
            class _ExtraKeyOperator(Operator):
                pass

    def test_callPortNamedLikeAnotherPortIsRejected(self) -> None:
        callPort = _protoCallPort(name="out", requestTypeUrl=_TIMESTAMP_TYPE_URL, responseTypeUrl=_DURATION_TYPE_URL)

        with self.assertRaisesRegex(ValueError, "declares 'out' as a call or service port and as another port"):
            @operator_ports({"ingress": [], "egress": [_protoPort(name="out", typeUrl=_TIMESTAMP_TYPE_URL)], "call": [callPort]})
            class _ReusedNameOperator(Operator):
                pass


class OperatorPortsReaderTests(unittest.TestCase):
    def test_operatorPortsReturnsDeclaredPorts(self) -> None:
        ports = _AllSectionsOperator.operatorPorts()

        self.assertIsInstance(ports, OperatorPorts)
        self.assertEqual(list(ports.ingress), ["process"])
        self.assertEqual(ports.ingress["process"]["type_url"], _TIMESTAMP_TYPE_URL)
        self.assertEqual(ports.ingress["process"]["serialization_format_name"], "PROTO")
        self.assertEqual(list(ports.egress), ["out"])
        self.assertEqual(ports.egress["out"]["type_url"], _DURATION_TYPE_URL)
        self.assertEqual(ports.scatter["fanout"]["egress"]["left"]["type_url"], _TIMESTAMP_TYPE_URL)
        self.assertEqual(ports.gather["fanin"]["ingress"]["right"]["type_url"], _DURATION_TYPE_URL)

    def test_operatorPortsCannotChangeTheClassContract(self) -> None:
        ports = _AllSectionsOperator.operatorPorts()

        with self.assertRaises(TypeError):
            ports.egress["extra"] = {}
        with self.assertRaises(TypeError):
            ports.ingress["process"]["type_url"] = _DURATION_TYPE_URL
        with self.assertRaises(TypeError):
            ports.scatter["fanout"]["egress"]["left"]["type_url"] = _DURATION_TYPE_URL
        with self.assertRaises(TypeError):
            ports.gather["fanin"]["ingress"]["extra"] = {}
        with self.assertRaises(AttributeError):
            ports.egress = {}

        again = _AllSectionsOperator.operatorPorts()
        self.assertEqual(list(again.egress), ["out"])
        self.assertEqual(again.ingress["process"]["type_url"], _TIMESTAMP_TYPE_URL)
        self.assertEqual(again.scatter["fanout"]["egress"]["left"]["type_url"], _TIMESTAMP_TYPE_URL)
        self.assertEqual(list(again.gather["fanin"]["ingress"]), ["right"])

    def test_operatorPortsOfUndecoratedSubclassAreTheBasePorts(self) -> None:
        class InheritingOperator(_AllSectionsOperator):
            pass

        ports = InheritingOperator.operatorPorts()

        self.assertEqual(list(ports.ingress), ["process"])
        self.assertEqual(ports.egress["out"]["type_url"], _DURATION_TYPE_URL)
        self.assertEqual(list(ports.scatter["fanout"]["egress"]), ["left"])
        self.assertEqual(list(ports.gather["fanin"]["ingress"]), ["right"])

    def test_operatorPortsOfBaseOperatorAreEmpty(self) -> None:
        ports = Operator.operatorPorts()

        self.assertEqual(
            (
                dict(ports.ingress),
                dict(ports.egress),
                dict(ports.scatter),
                dict(ports.gather),
                dict(ports.call),
                dict(ports.service),
            ),
            ({}, {}, {}, {}, {}, {}),
        )

    def test_operatorPortsIsNotHashable(self) -> None:
        ports = _AllSectionsOperator.operatorPorts()

        self.assertNotIsInstance(ports, collections.abc.Hashable)
        with self.assertRaises(TypeError):
            hash(ports)

    def test_operatorPortsWithoutDeclarationRaises(self) -> None:
        class UndeclaredOperator(Operator):
            pass

        with self.assertRaisesRegex(TypeError, "must be decorated with @operator_ports"):
            UndeclaredOperator.operatorPorts()


class OperatorScatterGatherAnnotationTests(unittest.TestCase):
    def testOperatorPortsDefaultsScatterGatherToEmpty(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class LegacyOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                return Result(ok=True)

        contract = LegacyOperator._operatorPortContract()
        self.assertEqual(contract["scatter"], {})
        self.assertEqual(contract["gather"], {})

    def testOperatorPortsAcceptsScatterAndGatherSections(self):
        @operator_ports(
            {
                "ingress": [_protoPort(name="process", typeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                "egress": [_protoPort(name="out", typeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
                "gather": [
                    _protoGatherPort(
                        name="fanin",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class ScatterGatherDeclaredOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                return Result(ok=True)

        contract = ScatterGatherDeclaredOperator._operatorPortContract()
        self.assertEqual(
            sorted(contract["scatter"]["fanout"]["egress"].keys()),
            ["left", "right"],
        )
        self.assertEqual(
            sorted(contract["gather"]["fanin"]["ingress"].keys()),
            ["left", "right"],
        )
        self.assertEqual(
            contract["scatter"]["fanout"]["egress"]["left"]["type_url"],
            "type.googleapis.com/google.protobuf.Timestamp",
        )
        self.assertEqual(
            contract["gather"]["fanin"]["ingress"]["right"]["type_url"],
            "type.googleapis.com/google.protobuf.Duration",
        )

    def testOperatorPortsRejectsUnexpectedTopLevelKey(self):
        with self.assertRaisesRegex(TypeError, "optional \\{'scatter', 'gather', 'call', 'service', 'kv'\\}"):
            @operator_ports(
                {
                    "ingress": [],
                    "egress": [],
                    "extra": [],
                }
            )
            class InvalidOperator(Operator):
                pass

    def testOperatorPortsRejectsInvalidScatterPortShape(self):
        with self.assertRaisesRegex(TypeError, "scatter\\[0\\] requires exactly"):
            @operator_ports(
                {
                    "ingress": [],
                    "egress": [],
                    "scatter": [{"name": "fanout"}],
                }
            )
            class InvalidScatterOperator(Operator):
                pass

    def testOperatorPortsRejectsInvalidGatherPortShape(self):
        with self.assertRaisesRegex(TypeError, "gather\\[0\\] requires exactly"):
            @operator_ports(
                {
                    "ingress": [],
                    "egress": [],
                    "gather": [{"name": "fanin"}],
                }
            )
            class InvalidGatherOperator(Operator):
                pass

    def testOperatorPortsRejectsDuplicateScatterSubports(self):
        with self.assertRaisesRegex(ValueError, "duplicate subport 'left'"):
            @operator_ports(
                {
                    "ingress": [],
                    "egress": [],
                    "scatter": [
                        _protoScatterPort(
                            name="fanout",
                            egressSubports=[
                                ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                                ("left", duration_pb2.Duration.DESCRIPTOR.full_name),
                            ],
                        )
                    ],
                }
            )
            class DuplicateScatterSubportOperator(Operator):
                pass

    def testOperatorPortsRejectsDuplicateGatherSubports(self):
        with self.assertRaisesRegex(ValueError, "duplicate subport 'left'"):
            @operator_ports(
                {
                    "ingress": [],
                    "egress": [],
                    "gather": [
                        _protoGatherPort(
                            name="fanin",
                            ingressSubports=[
                                ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                                ("left", duration_pb2.Duration.DESCRIPTOR.full_name),
                            ],
                        )
                    ],
                }
            )
            class DuplicateGatherSubportOperator(Operator):
                pass

    def testOperatorPortsRejectsUnsupportedScatterSubportSerialization(self):
        with self.assertRaisesRegex(TypeError, "unsupported serialization_format"):
            @operator_ports(
                {
                    "ingress": [],
                    "egress": [],
                    "scatter": [
                        {
                            "name": "fanout",
                            "egress": [
                                {
                                    "name": "left",
                                    "serialization_format": opnet_types_pb2.OpNetPayloadType.JSON,
                                    "type_url": timestamp_pb2.Timestamp.DESCRIPTOR.full_name,
                                }
                            ],
                        }
                    ],
                }
            )
            class InvalidScatterSerializationOperator(Operator):
                pass


class OperatorConnectionTests(unittest.IsolatedAsyncioTestCase):
    async def _async_waitForCondition(self, predicate, *, timeoutSeconds: float = 1.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeoutSeconds
        while asyncio.get_running_loop().time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        self.fail("timed out waiting for condition")

    async def testConnectTcpUriAssignsChannelAndStub(self):
        op = Operator()

        channel_instance = MagicMock(name="channel")
        publish_stream = _DummyStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance) as channel_cls, \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance) as stub_cls:
            await op.async_connect("tcp://example.com:50051")

        try:
            channel_cls.assert_called_once_with(
                "tcp://example.com:50051",
                caCertPath="",
            )
            stub_cls.assert_called_once_with(channel_instance)
            self.assertIs(op._channel, channel_instance)
            self.assertIs(op._sidecar_stub, stub_instance)
            self.assertEqual(stub_instance.publish_calls, 1)
            self.assertEqual(stub_instance.ack_calls, 1)
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testConnectUnixUriAssignsChannelAndStub(self):
        op = Operator()

        channel_instance = MagicMock(name="unix_channel")
        publish_stream = _DummyStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance) as channel_cls, \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance) as stub_cls:
            await op.async_connect("unix:///tmp/op.sock")

        try:
            channel_cls.assert_called_once_with(
                "unix:///tmp/op.sock",
                caCertPath="",
            )
            stub_cls.assert_called_once_with(channel_instance)
            self.assertIs(op._channel, channel_instance)
            self.assertIs(op._sidecar_stub, stub_instance)
            self.assertEqual(stub_instance.publish_calls, 1)
            self.assertEqual(stub_instance.ack_calls, 1)
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testConnectRequiresStringUri(self):
        op = Operator()
        with self.assertRaises(TypeError):
            await op.async_connect(None)  # type: ignore[arg-type]

    async def testConnectRejectsUnknownScheme(self):
        op = Operator()
        with self.assertRaises(ValueError):
            await op.async_connect("udp://example.com:1234")

    async def testConnectRequiresSocketPathWithUnixScheme(self):
        op = Operator()
        with self.assertRaises(ValueError):
            await op.async_connect("unix:///")

    async def testConnectRequiresIntegerPortWithTcpScheme(self):
        op = Operator()
        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget") as channel_cls:
            with self.assertRaises(ValueError):
                await op.async_connect("tcp://example.com:notaport")
        channel_cls.assert_not_called()

    async def testConnectRetriesUntilStreamReady(self):
        op = Operator()

        first_channel = MagicMock(name="first_channel")
        second_channel = MagicMock(name="second_channel")
        publish_stream = _DummyStream()
        failing_ack_stream = _FailingAckStream()
        healthy_ack_stream = _DummyStream()
        failing_stub = _StubWithStream(publish_stream, failing_ack_stream)
        healthy_stub = _StubWithStream(publish_stream, healthy_ack_stream)

        with patch.dict(
            "os.environ",
            {
                "LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS": "2",
                "LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS": "0",
            },
            clear=False,
        ):
            with patch(
                "lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget",
                side_effect=[first_channel, second_channel],
            ) as channel_cls, patch(
                "lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType",
                side_effect=[failing_stub, healthy_stub],
            ) as stub_cls:
                await op.async_connect("tcp://example.com:50051")

        try:
            self.assertEqual(channel_cls.call_count, 2)
            self.assertEqual(stub_cls.call_count, 2)
            self.assertIs(op._channel, second_channel)
            self.assertIs(op._sidecar_stub, healthy_stub)
            self.assertEqual(failing_stub.ack_calls, 1)
            self.assertEqual(healthy_stub.ack_calls, 1)
        finally:
            publish_stream.close()
            failing_ack_stream.close()
            healthy_ack_stream.close()
            await op._async_shutdownStream()

    async def testConnectRaisesAfterRetryBudgetExhausted(self):
        op = Operator()

        first_channel = MagicMock(name="first_channel")
        second_channel = MagicMock(name="second_channel")
        publish_stream = _DummyStream()
        first_failing_ack_stream = _FailingAckStream()
        second_failing_ack_stream = _FailingAckStream()
        first_stub = _StubWithStream(publish_stream, first_failing_ack_stream)
        second_stub = _StubWithStream(publish_stream, second_failing_ack_stream)

        with patch.dict(
            "os.environ",
            {
                "LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS": "2",
                "LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS": "0",
            },
            clear=False,
        ):
            with patch(
                "lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget",
                side_effect=[first_channel, second_channel],
            ):
                with patch(
                    "lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType",
                    side_effect=[first_stub, second_stub],
                ):
                    with self.assertLogs(
                        "lumecode.actgraph.runtime.v1.operator.operator", level="WARNING"
                    ) as logs:
                        with self.assertRaises(RuntimeError):
                            await op.async_connect("tcp://example.com:50051")

        self.assertTrue(
            any("attempt=1/2" in message and "retrying" in message for message in logs.output),
            "Expected retry warning log was not emitted",
        )
        self.assertTrue(
            any("CRITICAL:lumecode.actgraph.runtime.v1.operator.operator:Operator connect failed" in message for message in logs.output),
            "Expected terminal critical log was not emitted",
        )

    async def testReconnectsWhenAckStreamCloses(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class ReconnectingOperator(Operator):
            pass

        op = ReconnectingOperator()
        first_channel = MagicMock(name="first_channel")
        second_channel = MagicMock(name="second_channel")
        first_publish_stream = _AutoPublishResponseStream()
        first_ack_stream = _DummyStream()
        second_publish_stream = _AutoPublishResponseStream()
        second_ack_stream = _DummyStream()
        first_stub = _StubWithStream(first_publish_stream, first_ack_stream)
        second_stub = _StubWithStream(second_publish_stream, second_ack_stream)
        channel_sequence = [first_channel, second_channel]
        stub_sequence = [first_stub, second_stub]

        def _nextChannel(*args, **kwargs):
            del args, kwargs
            if channel_sequence:
                return channel_sequence.pop(0)
            return second_channel

        def _nextStub(channel):
            del channel
            if stub_sequence:
                return stub_sequence.pop(0)
            return second_stub

        with patch.dict(
            "os.environ",
            {
                "LUMEFLOW_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS": "1",
                "LUMEFLOW_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS": "1",
            },
            clear=False,
        ):
            with patch(
                "lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget",
                side_effect=_nextChannel,
            ) as channel_cls, patch(
                "lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType",
                side_effect=_nextStub,
            ) as stub_cls:
                await op.async_connect("tcp://example.com:50051")

                first_ack_stream.close()
                await self._async_waitForCondition(lambda: stub_cls.call_count >= 2, timeoutSeconds=2.0)
                await self._async_waitForCondition(lambda: op._stream_ready.is_set(), timeoutSeconds=2.0)

                self.assertGreaterEqual(channel_cls.call_count, 2)
                self.assertIs(op._sidecar_stub, second_stub)
                with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
                    await op.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=12))
                self.assertTrue(
                    any(
                        isinstance(message, operator_pb2.DeliverRequest) and message.port == "out"
                        for message in second_publish_stream.sent
                    )
                )

        first_publish_stream.close()
        first_ack_stream.close()
        second_publish_stream.close()
        second_ack_stream.close()
        await op._async_shutdownStream()

    async def testEmitSucceedsAfterReconnect(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class ReconnectingEmitOperator(Operator):
            pass

        op = ReconnectingEmitOperator()
        first_channel = MagicMock(name="first_channel")
        second_channel = MagicMock(name="second_channel")
        first_publish_stream = _AutoPublishResponseStream()
        first_ack_stream = _DummyStream()
        second_publish_stream = _AutoPublishResponseStream()
        second_ack_stream = _DummyStream()
        first_stub = _StubWithStream(first_publish_stream, first_ack_stream)
        second_stub = _StubWithStream(second_publish_stream, second_ack_stream)
        channel_sequence = [first_channel, second_channel]
        stub_sequence = [first_stub, second_stub]

        def _nextChannel(*args, **kwargs):
            del args, kwargs
            if channel_sequence:
                return channel_sequence.pop(0)
            return second_channel

        def _nextStub(channel):
            del channel
            if stub_sequence:
                return stub_sequence.pop(0)
            return second_stub

        with patch.dict(
            "os.environ",
            {
                "LUMEFLOW_OPERATOR_STREAM_RECONNECT_BASE_BACKOFF_MS": "1",
                "LUMEFLOW_OPERATOR_STREAM_RECONNECT_MAX_BACKOFF_MS": "1",
                "LUMEFLOW_OPERATOR_EMIT_READY_WAIT_MS": "2000",
            },
            clear=False,
        ):
            with patch(
                "lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget",
                side_effect=_nextChannel,
            ) as channel_cls, patch(
                "lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType",
                side_effect=_nextStub,
            ) as stub_cls:
                await op.async_connect("tcp://example.com:50051")

                first_ack_stream.close()
                await self._async_waitForCondition(lambda: stub_cls.call_count >= 2, timeoutSeconds=2.0)
                await self._async_waitForCondition(lambda: op._stream_ready.is_set(), timeoutSeconds=2.0)
                self.assertGreaterEqual(channel_cls.call_count, 2)

                with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
                    await op.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=21))
                self.assertTrue(
                    any(
                        isinstance(message, operator_pb2.DeliverRequest) and message.port == "out"
                        for message in second_publish_stream.sent
                    )
                )

        first_publish_stream.close()
        first_ack_stream.close()
        second_publish_stream.close()
        second_ack_stream.close()
        await op._async_shutdownStream()


class OperatorDeliverTests(unittest.IsolatedAsyncioTestCase):
    async def testHandleDeliverRequestDispatchesUnpackedPayload(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class SampleOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.received = None

            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                self.received = (input_port, message)

        op = SampleOperator()
        op._deliver_stop = asyncio.Event()
        op._sidecar_stub = object()
        request = operator_pb2.DeliverRequest(port="process")
        payload = timestamp_pb2.Timestamp(seconds=42)
        request.payload.Pack(payload)

        result = await op._async_processDeliverRequest(request)

        self.assertIsNotNone(op.received)
        port, message = op.received
        self.assertEqual(port, "process")
        self.assertIsInstance(message, timestamp_pb2.Timestamp)
        self.assertEqual(message.seconds, 42)
        self.assertTrue(result.ok)

    async def testHandleDeliverRequestLogsHandlerException(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("fail", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class FailingOperator(Operator):
            @Operator.on_ingress("fail")
            def handle(self, *, input_port: str, message: Message):
                raise RuntimeError("boom")

        op = FailingOperator()
        op._deliver_stop = asyncio.Event()
        op._sidecar_stub = object()
        request = operator_pb2.DeliverRequest(port="fail")
        payload = timestamp_pb2.Timestamp(seconds=99)
        request.payload.Pack(payload)

        with self.assertLogs("lumecode.actgraph.runtime.v1.operator.operator", level="ERROR") as logs:
            result = await op._async_processDeliverRequest(request)

        self.assertTrue(any("Unhandled exception in handler for input_port='fail'" in message for message in logs.output))
        self.assertFalse(result.ok)

    async def testHandleDeliverRequestReturnsErrorWhenTypedUnpackFails(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", duration_pb2.Duration.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class StrictTypeOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                return Result(ok=True)

        op = StrictTypeOperator()
        request = operator_pb2.DeliverRequest(port="process")
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=42))

        with self.assertLogs("lumecode.actgraph.runtime.v1.operator.operator", level="ERROR") as logs:
            result = await op._async_processDeliverRequest(request)

        self.assertFalse(result.ok)
        self.assertIn("does not match declared", result.message)
        self.assertTrue(
            any("does not match declared_type" in message for message in logs.output),
            "Expected unpack failure log was not emitted",
        )

    async def testHandleDeliverRequestWarnsOnNonCanonicalTypeUrl(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class NonCanonicalOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.received = None

            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                self.received = (input_port, message)
                return Result(ok=True)

        op = NonCanonicalOperator()
        request = operator_pb2.DeliverRequest(port="process")
        payload = timestamp_pb2.Timestamp(seconds=9)
        request.payload.type_url = payload.DESCRIPTOR.full_name
        request.payload.value = payload.SerializeToString()

        with self.assertLogs("lumecode.actgraph.runtime.v1.operator.operator", level="WARNING") as logs:
            result = await op._async_processDeliverRequest(request)

        self.assertTrue(result.ok)
        self.assertIsNotNone(op.received)
        self.assertTrue(
            any("Received non-canonical payload type_url" in message for message in logs.output),
            "Expected non-canonical type-url warning was not emitted",
        )

    async def testAsyncHandlerAwaited(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("async", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class AsyncOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.invocations = 0

            @Operator.on_ingress("async")
            async def handle(self, *, input_port: str, message: Message) -> None:
                await asyncio.sleep(0)
                self.invocations += 1

        op = AsyncOperator()
        op._deliver_stop = asyncio.Event()
        op._sidecar_stub = object()
        request = operator_pb2.DeliverRequest(port="async")
        payload = timestamp_pb2.Timestamp(seconds=1)
        request.payload.Pack(payload)

        result = await op._async_processDeliverRequest(request)

        self.assertTrue(result.ok)
        self.assertEqual(op.invocations, 1)

    @staticmethod
    def _decoratedBaseOperator() -> type[Operator]:
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class BaseOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.received: list[tuple[str, int]] = []

            @Operator.on_ingress("process")
            async def async_handle(self, *, input_port: str, message: Message) -> None:
                self.received.append(("base", message.seconds))

        return BaseOperator

    @staticmethod
    def _deliverRequest(seconds: int) -> operator_pb2.DeliverRequest:
        request = operator_pb2.DeliverRequest(port="process")
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=seconds))
        return request

    async def test_undecoratedSubclassDeliversToInheritedHandler(self):
        BaseOperator = self._decoratedBaseOperator()

        class UndecoratedOperator(BaseOperator):
            pass

        op = UndecoratedOperator()
        result = await op._async_processDeliverRequest(self._deliverRequest(11))

        self.assertTrue(result.ok, result.message)
        self.assertEqual(op.received, [("base", 11)])

    async def test_undecoratedSubclassOverrideIsCalled(self):
        BaseOperator = self._decoratedBaseOperator()

        class OverridingOperator(BaseOperator):
            async def async_handle(self, *, input_port: str, message: Message) -> None:
                self.received.append(("override", message.seconds))

        op = OverridingOperator()
        result = await op._async_processDeliverRequest(self._deliverRequest(12))

        self.assertTrue(result.ok, result.message)
        self.assertEqual(op.received, [("override", 12)])

    async def test_decoratedSubclassRegisteringHandlerAgainStillWorks(self):
        BaseOperator = self._decoratedBaseOperator()

        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class DecoratedOperator(BaseOperator):
            @Operator.on_ingress("process")
            async def async_handleAgain(self, *, input_port: str, message: Message) -> None:
                self.received.append(("decorated", message.seconds))

        op = DecoratedOperator()
        result = await op._async_processDeliverRequest(self._deliverRequest(13))

        self.assertTrue(result.ok, result.message)
        self.assertEqual(op.received, [("decorated", 13)])
        # The base class keeps its own handler.
        base = BaseOperator()
        await base._async_processDeliverRequest(self._deliverRequest(14))
        self.assertEqual(base.received, [("base", 14)])

    def test_subclassReusingInheritedHandlerNameForAnotherPortIsRefused(self):
        BaseOperator = self._decoratedBaseOperator()

        with self.assertRaisesRegex(
            TypeError,
            "'ReusingOperator' registers method 'async_handle' for port 'other', "
            "but inherited port 'process' also maps to 'async_handle'",
        ):
            class ReusingOperator(BaseOperator):
                @Operator.on_ingress("other")
                async def async_handle(self, *, input_port: str, message: Message) -> None:
                    del input_port, message

    def test_subclassOfTwoOperatorBasesIsRefused(self):
        BaseOperator = self._decoratedBaseOperator()

        @operator_ports(
            _buildOperatorPorts(
                ingress=[("other", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class OtherOperator(Operator):
            @Operator.on_ingress("other")
            async def async_handleOther(self, *, input_port: str, message: Message) -> None:
                del input_port, message

        with self.assertRaisesRegex(
            TypeError,
            r"'BothOperator' has operator bases \['BaseOperator', 'OtherOperator'\]; "
            "an operator may have only one Operator base",
        ):
            class BothOperator(BaseOperator, OtherOperator):
                pass

    def test_decoratedSubclassOmittingInheritedPortNamesIt(self):
        BaseOperator = self._decoratedBaseOperator()

        with self.assertRaisesRegex(
            ValueError,
            "'NarrowOperator' inherits handler port 'process' from 'BaseOperator' "
            "but @operator_ports ingress does not declare it",
        ):
            @operator_ports(_buildOperatorPorts(ingress=[], egress=[]))
            class NarrowOperator(BaseOperator):
                pass

    def test_undecoratedSubclassAddingUndeclaredPortIsRefused(self):
        BaseOperator = self._decoratedBaseOperator()

        class ExtraPortOperator(BaseOperator):
            @Operator.on_ingress("extra")
            async def async_handleExtra(self, *, input_port: str, message: Message) -> None:
                del input_port, message

        with self.assertRaisesRegex(
            ValueError,
            "'ExtraPortOperator' registers handler port 'extra' via Operator.on_ingress, "
            "but port 'extra' is not declared in the ingress section of the @operator_ports "
            "contract that 'ExtraPortOperator' inherits from 'BaseOperator'",
        ):
            ExtraPortOperator()

    @staticmethod
    def _decoratedGatherBaseOperator() -> type[Operator]:
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "gather": [
                    _protoGatherPort(
                        name="fanin",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class GatherBaseOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.received: list[tuple[str, int, int]] = []

            @Operator.on_gather("fanin")
            async def async_gather(self, *, input_port: str, message: Message) -> None:
                self.received.append((input_port, message["left"].seconds, message["right"].seconds))

        return GatherBaseOperator

    async def test_undecoratedSubclassDeliversToInheritedGatherHandler(self):
        GatherBaseOperator = self._decoratedGatherBaseOperator()

        class UndecoratedGatherOperator(GatherBaseOperator):
            pass

        op = UndecoratedGatherOperator()
        request = _buildGatherDeliverRequest(
            inputPort="fanin",
            messageId="gather-inherited",
            payloadsBySubport={
                "left": timestamp_pb2.Timestamp(seconds=3),
                "right": duration_pb2.Duration(seconds=4),
            },
        )

        result = await op._async_processDeliverRequest(request)

        self.assertTrue(result.ok, result.message)
        self.assertEqual(op.received, [("fanin", 3, 4)])

    def test_subclassReusingInheritedGatherHandlerNameIsRefused(self):
        GatherBaseOperator = self._decoratedGatherBaseOperator()

        with self.assertRaisesRegex(
            TypeError,
            "'ReusingGatherOperator' registers method 'async_gather' for port 'other', "
            "but inherited port 'fanin' also maps to 'async_gather'",
        ):
            class ReusingGatherOperator(GatherBaseOperator):
                @Operator.on_gather("other")
                async def async_gather(self, *, input_port: str, message: Message) -> None:
                    del input_port, message

    async def testProcessDeliverRequestSetsMessageContextForHandler(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class ContextCapturingOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                active_context = self.currentMessageContext()
                self.trace_id = active_context.trace_id if active_context is not None else None
                return Result(ok=True)

        op = ContextCapturingOperator()
        request = operator_pb2.DeliverRequest(port="process")
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=7))
        request.message_context.trace_id = "trace-handler"

        result = await op._async_processDeliverRequest(request)

        self.assertTrue(result.ok)
        self.assertEqual(op.trace_id, "trace-handler")
        self.assertIsNone(op.currentMessageContext())

    async def test_processDeliverRequestExposesDeliveryAttempt(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class AttemptCapturingOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                self.attempts.append(self.currentDeliveryAttempt())
                return Result(ok=True)

        op = AttemptCapturingOperator()
        op.attempts = []
        for attempt in (1, 2):
            request = operator_pb2.DeliverRequest(
                port="process",
                message_id="40000000-0000-4000-8000-000000000001",
                delivery_attempt=attempt,
            )
            request.payload.Pack(timestamp_pb2.Timestamp(seconds=attempt))
            result = await op._async_processDeliverRequest(request)
            self.assertTrue(result.ok)

        self.assertEqual(op.attempts, [1, 2])
        self.assertIsNone(op.currentDeliveryAttempt())

    async def testProcessDeliverRequestResetsMessageContextAfterFailure(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[],
            )
        )
        class FailingContextOperator(Operator):
            @Operator.on_ingress("process")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                raise RuntimeError("boom")

        op = FailingContextOperator()
        request = operator_pb2.DeliverRequest(port="process")
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=8))
        request.message_context.trace_id = "trace-fail"

        result = await op._async_processDeliverRequest(request)

        self.assertFalse(result.ok)
        self.assertIsNone(op.currentMessageContext())

    async def testProcessDeliverRequestDispatchesGatherPayload(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "gather": [
                    _protoGatherPort(
                        name="fanin",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class GatherOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.receivedInputPort: Optional[str] = None
                self.receivedMessages: Optional[dict[str, Message]] = None
                self.observedTraceId: Optional[str] = None

            @Operator.on_gather("fanin")
            def handle(self, *, input_port: str, message: Message):
                self.receivedInputPort = input_port
                self.receivedMessages = dict(message)
                context = self.currentMessageContext()
                self.observedTraceId = context.trace_id if context is not None else None
                return Result(ok=True)

        op = GatherOperator()
        request = _buildGatherDeliverRequest(
            inputPort="fanin",
            messageId="gather-1",
            masterTraceId="trace-master",
            payloadsBySubport={
                "left": timestamp_pb2.Timestamp(seconds=42),
                "right": duration_pb2.Duration(seconds=7),
            },
        )
        request.message_context.trace_id = "trace-ignored"

        result = await op._async_processDeliverRequest(request)

        self.assertTrue(result.ok)
        self.assertEqual(op.receivedInputPort, "fanin")
        self.assertIsNotNone(op.receivedMessages)
        receivedMessages = op.receivedMessages or {}
        self.assertIsInstance(receivedMessages["left"], timestamp_pb2.Timestamp)
        self.assertIsInstance(receivedMessages["right"], duration_pb2.Duration)
        self.assertEqual(receivedMessages["left"].seconds, 42)
        self.assertEqual(receivedMessages["right"].seconds, 7)
        self.assertEqual(op.observedTraceId, "trace-master")
        self.assertIsNone(op.currentMessageContext())

    async def testProcessDeliverRequestRejectsGatherSubportMismatch(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "gather": [
                    _protoGatherPort(
                        name="fanin",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class GatherOperator(Operator):
            @Operator.on_gather("fanin")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                return Result(ok=True)

        op = GatherOperator()
        request = _buildGatherDeliverRequest(
            inputPort="fanin",
            messageId="gather-2",
            payloadsBySubport={
                "left": timestamp_pb2.Timestamp(seconds=1),
            },
        )

        result = await op._async_processDeliverRequest(request)

        self.assertFalse(result.ok)
        self.assertIn("missing=['right']", result.message)

    async def testProcessDeliverRequestRejectsGatherTypeMismatch(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "gather": [
                    _protoGatherPort(
                        name="fanin",
                        ingressSubports=[
                            ("left", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class GatherOperator(Operator):
            @Operator.on_gather("fanin")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                return Result(ok=True)

        op = GatherOperator()
        request = _buildGatherDeliverRequest(
            inputPort="fanin",
            messageId="gather-3",
            payloadsBySubport={
                "left": timestamp_pb2.Timestamp(seconds=9),
            },
        )

        result = await op._async_processDeliverRequest(request)

        self.assertFalse(result.ok)
        self.assertIn("does not match declared", result.message)

    async def testProcessDeliverRequestGatherHandlerExceptionReturnsError(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "gather": [
                    _protoGatherPort(
                        name="fanin",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class FailingGatherOperator(Operator):
            @Operator.on_gather("fanin")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                raise RuntimeError("boom")

        op = FailingGatherOperator()
        request = _buildGatherDeliverRequest(
            inputPort="fanin",
            messageId="gather-4",
            payloadsBySubport={
                "left": timestamp_pb2.Timestamp(seconds=5),
            },
        )

        result = await op._async_processDeliverRequest(request)

        self.assertFalse(result.ok)
        self.assertEqual(result.message, "handler for gather input_port 'fanin' failed")

    async def testProcessDeliverRequestReturnsGatherHandlerResult(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "gather": [
                    _protoGatherPort(
                        name="fanin",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class NonOkGatherOperator(Operator):
            @Operator.on_gather("fanin")
            def handle(self, *, input_port: str, message: Message):
                del input_port, message
                return Result(ok=False, message="gather-declined")

        op = NonOkGatherOperator()
        request = _buildGatherDeliverRequest(
            inputPort="fanin",
            messageId="gather-5",
            payloadsBySubport={
                "left": timestamp_pb2.Timestamp(seconds=11),
            },
        )

        result = await op._async_processDeliverRequest(request)

        self.assertFalse(result.ok)
        self.assertEqual(result.message, "gather-declined")


class OperatorPublishResponseTests(unittest.TestCase):
    def testHandlePublishResponseInvokesOnPublishError(self):
        @operator_ports(_buildOperatorPorts(ingress=[], egress=[]))
        class ErrorCapturingOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.errors = []

            def onPublishError(
                self,
                *,
                port: str,
                error: status_pb2.Status,
            ) -> None:
                self.errors.append((port, error))

        op = ErrorCapturingOperator()
        error_status = status_pb2.Status(code=7, message="denied")
        response = operator_pb2.PublishResponse(port="out", error=error_status)

        op._handlePublishResponse(response)

        self.assertEqual(len(op.errors), 1)
        recorded_port, recorded_error = op.errors[0]
        self.assertEqual(recorded_port, "out")
        self.assertEqual(recorded_error.code, 7)
        self.assertEqual(recorded_error.message, "denied")

    def testDefaultOnPublishErrorLogs(self):
        op = Operator()
        error_status = status_pb2.Status(code=13, message="internal")

        with self.assertLogs("lumecode.actgraph.runtime.v1.operator.operator", level="ERROR") as logs:
            op.onPublishError(port="out", error=error_status)

        self.assertTrue(
            any("Publish to port 'out' failed" in message for message in logs.output),
            "Expected error message not found in logs",
        )

    def test_unknownChildTokenFailureIsCountedForSummary(self):
        op = Operator()

        op._handlePublishResponse(
            operator_pb2.PublishResponse(
                port="out",
                message_id="11111111-1111-4111-8111-111111111111",
                error=status_pb2.Status(
                    code=5,
                    message=(
                        "child_token=abc does not exist on "
                        "gatherer_key=job:gatherer"
                    ),
                ),
            )
        )

        self.assertEqual(op._publish_unknown_child_token_count, 1)


class OperatorEmitTests(unittest.IsolatedAsyncioTestCase):
    async def testEmitRequiresConnection(self):
        op = Operator()
        message = timestamp_pb2.Timestamp()
        with self.assertRaises(RuntimeError):
            await op.async_emit(output_port="out", message=message)

    async def testEmitValidatesOutputPort(self):
        op = Operator()
        op._sidecar_stub = MagicMock()
        message = timestamp_pb2.Timestamp()

        with self.assertRaises(TypeError):
            await op.async_emit(output_port="", message=message)

        with self.assertRaises(TypeError):
            await op.async_emit(output_port=None, message=message)  # type: ignore[arg-type]

    async def testEmitValidatesMessageType(self):
        op = Operator()
        op._sidecar_stub = MagicMock()
        with self.assertRaises(TypeError):
            await op.async_emit(output_port="out", message=object())

    async def testEmitRejectsUndeclaredEgressPort(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("declared", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class DeclaredEgressOperator(Operator):
            pass

        op = DeclaredEgressOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _DummyStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            with self.assertRaisesRegex(ValueError, "undeclared egress port"):
                await op.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=1))
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testEmitRejectsTypeMismatchForDeclaredEgressPort(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", duration_pb2.Duration.DESCRIPTOR.full_name)],
            )
        )
        class DurationEgressOperator(Operator):
            pass

        op = DurationEgressOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _DummyStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            with self.assertRaisesRegex(ValueError, "cannot publish protobuf type"):
                await op.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=1))
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testEmitPublishesWrappedMessageViaStub(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class EmittingRootOperator(Operator):
            pass

        op = EmittingRootOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        message = timestamp_pb2.Timestamp(seconds=42)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emit(output_port="out", message=message)
        await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=0.1)

        self.assertEqual(len(publish_stream.sent), 1)
        publish_request = publish_stream.sent[0]
        self.assertIsInstance(publish_request, operator_pb2.DeliverRequest)
        self.assertEqual(publish_request.port, "out")
        self.assertTrue(bool(publish_request.message_id))
        self.assertEqual(str(uuid.UUID(publish_request.message_id)), publish_request.message_id)
        self.assertTrue(publish_request.payload.Is(timestamp_pb2.Timestamp.DESCRIPTOR))
        unpacked = timestamp_pb2.Timestamp()
        publish_request.payload.Unpack(unpacked)
        self.assertEqual(unpacked.seconds, 42)

        publish_stream.close()
        ack_stream.close()
        await op._async_shutdownStream()

    async def testEmitRaisesOnPublishErrorResponse(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class EmittingRootOperator(Operator):
            pass

        op = EmittingRootOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(code=14, message="unavailable"),
        )
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            with self.assertRaisesRegex(RuntimeError, "Publish failed for output_port 'out'"), \
                op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
                await op.async_emit(output_port="out", message=timestamp_pb2.Timestamp(seconds=42))
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testEmitBestEffortSurfacesPublishErrorCallback(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class BestEffortOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.publish_errors: list[tuple[str, status_pb2.Status]] = []

            def onPublishError(self, *, port: str, error: status_pb2.Status) -> None:
                self.publish_errors.append((port, error))

        op = BestEffortOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(code=13, message="internal"),
        )
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
                await op.async_emitBestEffort(output_port="out", message=timestamp_pb2.Timestamp(seconds=1))
            await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=0.1)
            for _ in range(20):
                if op.publish_errors:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(len(op.publish_errors), 1)
            self.assertEqual(op.publish_errors[0][0], "out")
            self.assertEqual(op.publish_errors[0][1].code, 13)
            self.assertEqual(op.publish_errors[0][1].message, "internal")
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testEmitUsesHandlerMessageContextWhenOverrideMissing(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class EmittingOperator(Operator):
            @Operator.on_ingress("process")
            async def handle(self, *, input_port: str, message: Message):
                del input_port, message
                await self.async_emit(
                    output_port="out",
                    message=timestamp_pb2.Timestamp(seconds=7),
                )
                return Result(ok=True)

        op = EmittingOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        request = operator_pb2.DeliverRequest(port="process", message_id="root-1")
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=9))
        request.message_context.trace_id = "trace-inherited"
        request.message_context.bridge_link_refs.extend(["link-a", "link-b"])

        try:
            result = await op._async_processDeliverRequest(request)
            self.assertTrue(result.ok)
            await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=0.1)
            emitted = publish_stream.sent[-1]
            self.assertEqual(str(uuid.UUID(emitted.message_id)), emitted.message_id)
            self.assertEqual(emitted.message_context.trace_id, "trace-inherited")
            self.assertEqual(
                list(emitted.message_context.bridge_link_refs),
                ["link-a", "link-b"],
            )
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testEmitUsesExplicitMessageContextOverride(self):
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class OverrideContextOperator(Operator):
            @Operator.on_ingress("process")
            async def handle(self, *, input_port: str, message: Message):
                del input_port, message
                override_context = MessageContext(
                    trace_id="trace-override",
                    bridge_link_refs=["link-override"],
                )
                await self.async_emit(
                    output_port="out",
                    message=timestamp_pb2.Timestamp(seconds=8),
                    message_context=override_context,
                )
                return Result(ok=True)

        op = OverrideContextOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        request = operator_pb2.DeliverRequest(port="process", message_id="root-2")
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=10))
        request.message_context.trace_id = "trace-inherited"
        request.message_context.bridge_link_refs.extend(["link-a", "link-b"])

        try:
            result = await op._async_processDeliverRequest(request)
            self.assertTrue(result.ok)
            await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=0.1)
            emitted = publish_stream.sent[-1]
            self.assertEqual(str(uuid.UUID(emitted.message_id)), emitted.message_id)
            self.assertEqual(emitted.message_context.trace_id, "trace-override")
            self.assertEqual(
                list(emitted.message_context.bridge_link_refs),
                ["link-override"],
            )
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testAsyncScatterRequiresConnection(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class ScatterOperator(Operator):
            pass

        op = ScatterOperator()
        with self.assertRaises(RuntimeError):
            await op.async_scatter(
                output_port="fanout",
                messages={
                    "left": (None, timestamp_pb2.Timestamp(seconds=1)),
                    "right": (None, duration_pb2.Duration(seconds=2)),
                },
            )

    async def testAsyncScatterRejectsUndeclaredScatterPort(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class ScatterOperator(Operator):
            pass

        op = ScatterOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            with self.assertRaisesRegex(ValueError, "undeclared scatter port"):
                await op.async_scatter(
                    output_port="unknown",
                    messages={"left": (None, timestamp_pb2.Timestamp(seconds=1))},
                )
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testAsyncScatterRejectsMissingAndExtraSubports(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class ScatterOperator(Operator):
            pass

        op = ScatterOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            with self.assertRaisesRegex(ValueError, "missing=\\['right'\\]"):
                await op.async_scatter(
                    output_port="fanout",
                    messages={"left": (None, timestamp_pb2.Timestamp(seconds=1))},
                )
            with self.assertRaisesRegex(ValueError, "extra=\\['extra'\\]"):
                await op.async_scatter(
                    output_port="fanout",
                    messages={
                        "left": (None, timestamp_pb2.Timestamp(seconds=1)),
                        "right": (None, duration_pb2.Duration(seconds=2)),
                        "extra": (None, timestamp_pb2.Timestamp(seconds=3)),
                    },
                )
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testAsyncScatterPublishesMasterTraceAndTimeoutOverride(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class ScatterOperator(Operator):
            pass

        op = ScatterOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
                await op.async_scatter(
                    output_port="fanout",
                    master_context=MessageContext(trace_id="trace-master"),
                    timeout_ms=2500,
                    messages={
                        "left": (MessageContext(trace_id="trace-left"), timestamp_pb2.Timestamp(seconds=1)),
                        "right": (MessageContext(), duration_pb2.Duration(seconds=2)),
                    },
                )
            await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=0.1)
            self.assertEqual(len(publish_stream.sent), 1)
            scatter_request = publish_stream.sent[0]
            self.assertEqual(scatter_request.port, "fanout")
            self.assertEqual(scatter_request.message_context.trace_id, "trace-master")
            self.assertEqual(scatter_request.scatter_payload.timeout_millis_override, 2500)
            self.assertEqual(scatter_request.scatter_payload.subport_payloads[0].subport_name, "left")
            self.assertEqual(scatter_request.scatter_payload.subport_payloads[1].subport_name, "right")
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def testAsyncScatterGeneratesMasterTraceWhenMissing(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class ScatterOperator(Operator):
            pass

        op = ScatterOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        generated_master_trace = "10000000-0000-4000-8000-000000000001"
        generated_child_left = "10000000-0000-4000-8000-000000000003"
        generated_child_right = "10000000-0000-4000-8000-000000000004"
        # Trace IDs are still generated per call; the message ID is not. It is the
        # deterministic output slot for this scatter port, so it must equal the slot
        # derivation rather than anything uuid4 produced.
        with patch(
            "lumecode.actgraph.runtime.v1.operator.operator.uuid.uuid4",
            side_effect=[
                generated_master_trace,
                generated_child_left,
                generated_child_right,
            ],
        ):
            try:
                with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
                    await op.async_scatter(
                        output_port="fanout",
                        messages={
                            "left": (None, timestamp_pb2.Timestamp(seconds=1)),
                            "right": (None, duration_pb2.Duration(seconds=2)),
                        },
                    )
                await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=0.1)
                scatter_request = publish_stream.sent[0]
                self.assertEqual(scatter_request.message_context.trace_id, generated_master_trace)
                self.assertEqual(
                    scatter_request.message_id,
                    _deterministicOutputMessageId(
                        idempotency_root=_TEST_IDEMPOTENCY_ROOT,
                        output_port="fanout",
                        emission_sequence=0,
                    ),
                )
            finally:
                publish_stream.close()
                ack_stream.close()
                await op._async_shutdownStream()


class OperatorRunMainTests(unittest.TestCase):
    """Tests for Operator.defineInitArgs and Operator.runMain."""

    def test_defineInitArgsIsCallableOnBaseClass(self) -> None:
        import argparse
        parser = argparse.ArgumentParser()
        result = Operator.defineInitArgs(parser)
        self.assertIsNone(result)
        self.assertEqual(len(parser._actions), 1)  # only -h/--help remains

    def test_runMainWithNoOverrideCallsInitWithNoExtraKwargs(self) -> None:
        captured: list[dict] = []

        class NoArgOp(Operator):
            EMIT_PORTS: Any = {}
            BRIDGE_EMIT_PORTS: Any = {}

            def __init__(self, **kwargs: Any) -> None:
                captured.append(dict(kwargs))

            async def async_runUntilStopped(self, uri: str) -> None:
                pass

        NoArgOp.runMain(["--sidecar-uri", "unix:///tmp/s.sock"])
        self.assertEqual(captured, [{}])

    def test_runMainWithDefineInitArgsPassesKwargsToInit(self) -> None:
        captured: list[dict] = []

        class CountOp(Operator):
            EMIT_PORTS: Any = {}
            BRIDGE_EMIT_PORTS: Any = {}

            @classmethod
            def defineInitArgs(cls, parser: Any) -> None:
                parser.add_argument("--count", type=int, default=1)

            def __init__(self, count: int = 1) -> None:
                captured.append({"count": count})

            async def async_runUntilStopped(self, uri: str) -> None:
                pass

        CountOp.runMain(["--count", "3", "--sidecar-uri", "unix:///tmp/s.sock"])
        self.assertEqual(captured, [{"count": 3}])

    def test_runMainWithMissingOptionalArgUsesDefault(self) -> None:
        captured: list[dict] = []

        class CountOp(Operator):
            EMIT_PORTS: Any = {}
            BRIDGE_EMIT_PORTS: Any = {}

            @classmethod
            def defineInitArgs(cls, parser: Any) -> None:
                parser.add_argument("--count", type=int, default=99)

            def __init__(self, count: int = 99) -> None:
                captured.append({"count": count})

            async def async_runUntilStopped(self, uri: str) -> None:
                pass

        CountOp.runMain(["--sidecar-uri", "unix:///tmp/s.sock"])
        self.assertEqual(captured, [{"count": 99}])

    def test_runMainWithUnknownFlagRaisesSystemExit(self) -> None:
        class SimpleOp(Operator):
            EMIT_PORTS: Any = {}
            BRIDGE_EMIT_PORTS: Any = {}

            def __init__(self) -> None:
                pass

            async def async_runUntilStopped(self, uri: str) -> None:
                pass

        with self.assertRaises(SystemExit):
            SimpleOp.runMain(["--unknown-flag", "--sidecar-uri", "unix:///tmp/s.sock"])
class OperatorDeterministicOutputSlotTests(unittest.IsolatedAsyncioTestCase):
    """Deterministic output slot derivation and duplicate acceptance."""

    _INGRESS_MESSAGE_ID = "8c1a2b3d-4e5f-4a6b-8c9d-0e1f2a3b4c5d"

    @staticmethod
    def _buildEmittingOperator():
        @operator_ports(
            _buildOperatorPorts(
                ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                egress=[
                    ("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                    ("other", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                ],
            )
        )
        class EmittingOperator(Operator):
            def __init__(self, *, emits: list[tuple[str, int]]) -> None:
                super().__init__()
                self._emits = emits
                self.observedMessageIds: list[str] = []
                self.observedCurrentMessageId: Optional[str] = None

            @Operator.on_ingress("process")
            async def handle(self, *, input_port: str, message: Message):
                del input_port, message
                self.observedCurrentMessageId = self.currentMessageId()
                for outputPort, seconds in self._emits:
                    await self.async_emit(
                        output_port=outputPort,
                        message=timestamp_pb2.Timestamp(seconds=seconds),
                    )
                return Result(ok=True)

        return EmittingOperator

    async def _asyncConnect(self, op, publish_stream):
        channel_instance = MagicMock(name="channel")
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)
        with patch(
            "lumecode.actgraph.runtime.v1.operator.operator.buildChannelForTarget",
            return_value=channel_instance,
        ), patch(
            "lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType",
            return_value=stub_instance,
        ):
            await op.async_connect("tcp://example.com:50051")
        self.addAsyncCleanup(self._asyncTeardown, op, publish_stream, ack_stream)
        return ack_stream

    async def _asyncTeardown(self, op, publish_stream, ack_stream) -> None:
        publish_stream.close()
        ack_stream.close()
        await op._async_shutdownStream()

    @staticmethod
    def _buildIngressRequest(*, messageId: str, seconds: int) -> operator_pb2.DeliverRequest:
        request = operator_pb2.DeliverRequest(port="process", message_id=messageId)
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=seconds))
        return request

    def test_deterministicOutputMessageIdMatchesGoldenVectors(self):
        # These vectors pin the canonical length-delimited SHA-256 encoding.
        # Changing the derivation changes every output identity in the system, so
        # a diff here must be a deliberate, versioned decision.
        self.assertEqual(_OUTPUT_SLOT_DOMAIN, "lumeflow.output_slot.v1")
        goldenVectors = {
            ("8c1a2b3d-4e5f-4a6b-8c9d-0e1f2a3b4c5d", "out", 0):
                "b29ac7b6-7a00-54d0-59a7-0b5400f06e0c",
            ("8c1a2b3d-4e5f-4a6b-8c9d-0e1f2a3b4c5d", "out", 1):
                "4ad4d41b-ee86-0914-b823-f050ed84ec20",
            ("8c1a2b3d-4e5f-4a6b-8c9d-0e1f2a3b4c5d", "other", 0):
                "a4a4576f-8a89-9a0c-d0dc-fb9d7097b329",
        }
        for (root, port, sequence), expected in goldenVectors.items():
            derived = _deterministicOutputMessageId(
                idempotency_root=root,
                output_port=port,
                emission_sequence=sequence,
            )
            self.assertEqual(derived, expected)
            # Shape: a canonical UUID string that OpNet's validator accepts.
            self.assertEqual(len(derived), 36)
            self.assertEqual(str(uuid.UUID(derived)), derived)

        # Stability: identical inputs derive identical IDs, and every component
        # of the tuple participates.
        baseline = _deterministicOutputMessageId(
            idempotency_root=self._INGRESS_MESSAGE_ID, output_port="out", emission_sequence=0
        )
        self.assertEqual(
            baseline,
            _deterministicOutputMessageId(
                idempotency_root=self._INGRESS_MESSAGE_ID,
                output_port="out",
                emission_sequence=0,
            ),
        )
        self.assertNotEqual(
            baseline,
            _deterministicOutputMessageId(
                idempotency_root=self._INGRESS_MESSAGE_ID,
                output_port="out",
                emission_sequence=1,
            ),
        )
        self.assertNotEqual(
            baseline,
            _deterministicOutputMessageId(
                idempotency_root=self._INGRESS_MESSAGE_ID,
                output_port="other",
                emission_sequence=0,
            ),
        )
        self.assertNotEqual(
            baseline,
            _deterministicOutputMessageId(
                idempotency_root="0e1f2a3b-4c5d-4e6f-8a9b-0c1d2e3f4a5b",
                output_port="out",
                emission_sequence=0,
            ),
        )

    def test_deterministicOutputMessageIdIsLengthDelimited(self):
        # Without length delimiters, ("ab", "c") and ("a", "bc") would hash
        # identically. They must not.
        self.assertNotEqual(
            _deterministicOutputMessageId(
                idempotency_root="ab", output_port="c", emission_sequence=0
            ),
            _deterministicOutputMessageId(
                idempotency_root="a", output_port="bc", emission_sequence=0
            ),
        )

    async def test_repeatedInvocationProducesIdenticalOutputIds(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[("out", 1)])
        publish_stream = _AutoPublishResponseStream()
        await self._asyncConnect(op, publish_stream)

        firstResult = await op._async_processDeliverRequest(
            self._buildIngressRequest(messageId=self._INGRESS_MESSAGE_ID, seconds=1)
        )
        self.assertTrue(firstResult.ok)
        secondResult = await op._async_processDeliverRequest(
            self._buildIngressRequest(messageId=self._INGRESS_MESSAGE_ID, seconds=1)
        )
        self.assertTrue(secondResult.ok)

        publishedIds = [
            request.message_id
            for request in publish_stream.sent
            if isinstance(request, operator_pb2.DeliverRequest)
        ]
        self.assertEqual(len(publishedIds), 2)
        self.assertEqual(publishedIds[0], publishedIds[1])
        self.assertEqual(
            publishedIds[0],
            _deterministicOutputMessageId(
                idempotency_root=self._INGRESS_MESSAGE_ID,
                output_port="out",
                emission_sequence=0,
            ),
        )

    async def test_differentPortsHaveIndependentCounters(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[("out", 1), ("other", 2), ("out", 3)])
        publish_stream = _AutoPublishResponseStream()
        await self._asyncConnect(op, publish_stream)

        result = await op._async_processDeliverRequest(
            self._buildIngressRequest(messageId=self._INGRESS_MESSAGE_ID, seconds=1)
        )
        self.assertTrue(result.ok)

        publishedByPort: dict[str, list[str]] = {}
        for request in publish_stream.sent:
            if isinstance(request, operator_pb2.DeliverRequest):
                publishedByPort.setdefault(request.port, []).append(request.message_id)

        # "other" starts its own sequence at zero rather than continuing "out".
        self.assertEqual(
            publishedByPort["other"][0],
            _deterministicOutputMessageId(
                idempotency_root=self._INGRESS_MESSAGE_ID,
                output_port="other",
                emission_sequence=0,
            ),
        )
        # Two outputs on one port get stable distinct slots.
        self.assertEqual(
            publishedByPort["out"],
            [
                _deterministicOutputMessageId(
                    idempotency_root=self._INGRESS_MESSAGE_ID,
                    output_port="out",
                    emission_sequence=sequence,
                )
                for sequence in (0, 1)
            ],
        )
        self.assertNotEqual(publishedByPort["out"][0], publishedByPort["out"][1])

    async def test_concurrentInvocationsDoNotShareCounters(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[("out", 1)])
        publish_stream = _AutoPublishResponseStream()
        await self._asyncConnect(op, publish_stream)

        otherIngressMessageId = "0e1f2a3b-4c5d-4e6f-8a9b-0c1d2e3f4a5b"
        results = await asyncio.gather(
            op._async_processDeliverRequest(
                self._buildIngressRequest(messageId=self._INGRESS_MESSAGE_ID, seconds=1)
            ),
            op._async_processDeliverRequest(
                self._buildIngressRequest(messageId=otherIngressMessageId, seconds=2)
            ),
        )
        self.assertTrue(all(result.ok for result in results))

        publishedIds = {
            request.message_id
            for request in publish_stream.sent
            if isinstance(request, operator_pb2.DeliverRequest)
        }
        # Each invocation reserved sequence 0 on "out" against its own root, so
        # neither consumed the other's counter.
        self.assertEqual(
            publishedIds,
            {
                _deterministicOutputMessageId(
                    idempotency_root=root, output_port="out", emission_sequence=0
                )
                for root in (self._INGRESS_MESSAGE_ID, otherIngressMessageId)
            },
        )

    async def test_replayWithDifferentPayloadBytesReusesSlot(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[("out", 1)])
        publish_stream = _AutoPublishResponseStream()
        await self._asyncConnect(op, publish_stream)

        await op._async_processDeliverRequest(
            self._buildIngressRequest(messageId=self._INGRESS_MESSAGE_ID, seconds=1)
        )
        # A nondeterministic operator producing different bytes on replay is
        # explicitly allowed; the slot is unchanged.
        op._emits = [("out", 999)]
        await op._async_processDeliverRequest(
            self._buildIngressRequest(messageId=self._INGRESS_MESSAGE_ID, seconds=1)
        )

        publishedRequests = [
            request
            for request in publish_stream.sent
            if isinstance(request, operator_pb2.DeliverRequest)
        ]
        self.assertEqual(len(publishedRequests), 2)
        self.assertEqual(
            publishedRequests[0].message_id, publishedRequests[1].message_id
        )
        self.assertNotEqual(
            publishedRequests[0].payload.value, publishedRequests[1].payload.value
        )

    async def test_currentMessageIdIsTheDeliveryIdAndClearsAfterDispatch(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[])
        publish_stream = _AutoPublishResponseStream()
        await self._asyncConnect(op, publish_stream)

        self.assertIsNone(op.currentMessageId())
        await op._async_processDeliverRequest(
            self._buildIngressRequest(messageId=self._INGRESS_MESSAGE_ID, seconds=1)
        )
        self.assertEqual(op.observedCurrentMessageId, self._INGRESS_MESSAGE_ID)
        self.assertIsNone(op.currentMessageId())

    async def test_gatherHandlerReplayReusesDownstreamSlots(self):
        gatherDeliveryMessageId = "b17c9f2e-1a2b-4c3d-8e4f-5a6b7c8d9e0f"

        @operator_ports(
            {
                "ingress": [],
                "egress": [_protoPort(name="out", typeUrl=timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
                "gather": [
                    _protoGatherPort(
                        name="aggregate",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                            ("right", duration_pb2.Duration.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class GatherEmittingOperator(Operator):
            @Operator.on_gather("aggregate")
            async def handle(self, *, input_port: str, message):
                del input_port, message
                await self.async_emit(
                    output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
                )
                await self.async_scatter(
                    output_port="fanout",
                    messages={
                        "left": (None, timestamp_pb2.Timestamp(seconds=2)),
                        "right": (None, duration_pb2.Duration(seconds=3)),
                    },
                )
                return Result(ok=True)

        op = GatherEmittingOperator()
        publish_stream = _AutoPublishResponseStream()
        await self._asyncConnect(op, publish_stream)

        def buildGatherRequest() -> operator_pb2.DeliverRequest:
            return _buildGatherDeliverRequest(
                inputPort="aggregate",
                messageId=gatherDeliveryMessageId,
                payloadsBySubport={
                    "left": timestamp_pb2.Timestamp(seconds=4),
                    "right": duration_pb2.Duration(seconds=5),
                },
            )

        firstResult = await op._async_processDeliverRequest(buildGatherRequest())
        self.assertTrue(firstResult.ok, firstResult.message)
        secondResult = await op._async_processDeliverRequest(buildGatherRequest())
        self.assertTrue(secondResult.ok, secondResult.message)

        publishedByPort: dict[str, list[str]] = {}
        for request in publish_stream.sent:
            if isinstance(request, operator_pb2.DeliverRequest):
                publishedByPort.setdefault(request.port, []).append(request.message_id)

        # A gather handler that publishes and then crashes before acking reuses
        # the same downstream slots on redelivery, for both emit and scatter.
        self.assertEqual(publishedByPort["out"][0], publishedByPort["out"][1])
        self.assertEqual(publishedByPort["fanout"][0], publishedByPort["fanout"][1])
        self.assertEqual(
            publishedByPort["out"][0],
            _deterministicOutputMessageId(
                idempotency_root=gatherDeliveryMessageId,
                output_port="out",
                emission_sequence=0,
            ),
        )
        self.assertEqual(
            publishedByPort["fanout"][0],
            _deterministicOutputMessageId(
                idempotency_root=gatherDeliveryMessageId,
                output_port="fanout",
                emission_sequence=0,
            ),
        )

    async def test_publishOutsideDispatchRequiresIdempotencyRoot(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[])
        publish_stream = _AutoPublishResponseStream()
        await self._asyncConnect(op, publish_stream)

        with self.assertRaisesRegex(RuntimeError, "outputIdempotencyScope"):
            await op.async_emit(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )

        # With an explicit root the same publish succeeds and lands on the slot
        # derived from that root.
        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emit(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )
        self.assertEqual(
            publish_stream.sent[0].message_id,
            _deterministicOutputMessageId(
                idempotency_root=_TEST_IDEMPOTENCY_ROOT,
                output_port="out",
                emission_sequence=0,
            ),
        )
        # The scope does not leak past its block.
        self.assertIsNone(op.currentMessageId())

    async def test_idempotencyScopeRejectsEmptyRoot(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[])
        with self.assertRaises(ValueError):
            with op.outputIdempotencyScope(root=""):
                pass

    async def test_strictEmitTreatsDuplicateAsSuccess(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[])
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(
                code=6,
                message=(
                    "child_token=abc output_message_id=def already completed on "
                    "gatherer_key=job:gatherer"
                ),
            )
        )
        await self._asyncConnect(op, publish_stream)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emit(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )

        originalCount, replayCount = op.publishAcceptanceCounts()
        self.assertEqual(originalCount, 0)
        self.assertEqual(replayCount, 1)
        self.assertEqual(op._publish_gatherer_reply_replay_count, 1)

    async def test_strictEmitTreatsMatchedObsoleteAsSuccess(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[])
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(
                code=4,
                message="child_token=abc expired on gatherer_key=job:gatherer",
            ),
            disposition=operator_pb2.PUBLISH_DISPOSITION_OBSOLETE,
        )
        await self._asyncConnect(op, publish_stream)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emit(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )

        self.assertEqual(op.publishAcceptanceCounts(), (0, 0))
        self.assertEqual(op._publish_obsolete_count, 1)

    async def test_expiredOutputPermitsInputAck(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[("out", 1)])
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(
                code=4,
                message="child_token=abc expired on gatherer_key=job:gatherer",
            ),
            disposition=operator_pb2.PUBLISH_DISPOSITION_OBSOLETE,
        )
        await self._asyncConnect(op, publish_stream)
        request = operator_pb2.DeliverRequest(
            port="process",
            message_id=self._INGRESS_MESSAGE_ID,
        )
        request.payload.Pack(timestamp_pb2.Timestamp(seconds=1))

        result = await op._async_processDeliverRequest(request)

        self.assertTrue(result.ok, result.message)

    async def test_strictScatterTreatsDuplicateAsSuccess(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "scatter": [
                    _protoScatterPort(
                        name="fanout",
                        egressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class ScatterOperator(Operator):
            pass

        op = ScatterOperator()
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(code=6, message="scatter already accepted")
        )
        await self._asyncConnect(op, publish_stream)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_scatter(
                output_port="fanout",
                messages={"left": (None, timestamp_pb2.Timestamp(seconds=1))},
            )

        originalCount, replayCount = op.publishAcceptanceCounts()
        self.assertEqual(originalCount, 0)
        self.assertEqual(replayCount, 1)

    async def test_strictEmitStillRaisesOnNonDuplicateError(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[])
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(code=9, message="failed precondition")
        )
        await self._asyncConnect(op, publish_stream)

        with self.assertRaisesRegex(RuntimeError, "Publish failed for output_port 'out'"), \
            op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emit(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )
        self.assertEqual(op.publishAcceptanceCounts(), (0, 0))

    async def test_bestEffortDuplicateDoesNotCallPublishErrorHook(self):
        observedErrors: list[Any] = []

        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class BestEffortOperator(Operator):
            def onPublishError(self, *, port: str, error) -> None:
                observedErrors.append((port, error.code))

        op = BestEffortOperator()
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(code=6, message="message_id already exists")
        )
        await self._asyncConnect(op, publish_stream)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emitBestEffort(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )
        for _ in range(20):
            if op.publishAcceptanceCounts()[1] > 0:
                break
            await asyncio.sleep(0.01)

        self.assertEqual(observedErrors, [])
        self.assertEqual(op.publishAcceptanceCounts()[1], 1)

    async def test_bestEffortMatchedObsoleteDoesNotCallPublishErrorHook(self):
        observedErrors: list[Any] = []

        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class BestEffortOperator(Operator):
            def onPublishError(self, *, port: str, error) -> None:
                observedErrors.append((port, error.code))

        op = BestEffortOperator()
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(
                code=4,
                message="child_token=abc expired on gatherer_key=job:gatherer",
            ),
            disposition=operator_pb2.PUBLISH_DISPOSITION_OBSOLETE,
        )
        await self._asyncConnect(op, publish_stream)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emitBestEffort(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )
        await asyncio.sleep(0.05)

        self.assertEqual(observedErrors, [])
        self.assertEqual(op._publish_obsolete_count, 1)

    async def test_unmatchedObsoleteCallsPublishErrorHook(self):
        observedErrors: list[Any] = []

        @operator_ports(_buildOperatorPorts(ingress=[], egress=[]))
        class ErrorCapturingOperator(Operator):
            def onPublishError(self, *, port: str, error) -> None:
                observedErrors.append((port, error.code))

        op = ErrorCapturingOperator()
        op._handlePublishResponse(
            operator_pb2.PublishResponse(
                port="out",
                message_id="11111111-1111-4111-8111-111111111111",
                error=status_pb2.Status(code=4, message="gatherer ticket expired"),
                disposition=operator_pb2.PUBLISH_DISPOSITION_OBSOLETE,
            )
        )

        self.assertEqual(observedErrors, [("out", 4)])

    async def test_bestEffortNonDuplicateStillCallsPublishErrorHook(self):
        observedErrors: list[Any] = []

        @operator_ports(
            _buildOperatorPorts(
                ingress=[],
                egress=[("out", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
            )
        )
        class BestEffortOperator(Operator):
            def onPublishError(self, *, port: str, error) -> None:
                observedErrors.append((port, error.code))

        op = BestEffortOperator()
        publish_stream = _AutoPublishResponseStream(
            error=status_pb2.Status(code=9, message="failed precondition")
        )
        await self._asyncConnect(op, publish_stream)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            await op.async_emitBestEffort(
                output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
            )
        for _ in range(20):
            if observedErrors:
                break
            await asyncio.sleep(0.01)

        self.assertEqual(observedErrors, [("out", 9)])
        self.assertEqual(op.publishAcceptanceCounts(), (0, 0))

    async def test_secondPublishOnLiveSlotDoesNotOrphanFirstWaiter(self):
        operatorClass = self._buildEmittingOperator()
        op = operatorClass(emits=[])
        # A stream that never answers, so the first publish stays pending.
        publish_stream = _DummyStream()
        await self._asyncConnect(op, publish_stream)

        with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
            firstPublish = asyncio.create_task(
                op.async_emit(
                    output_port="out", message=timestamp_pb2.Timestamp(seconds=1)
                )
            )
            await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=1.0)

            slotMessageId = _deterministicOutputMessageId(
                idempotency_root=_TEST_IDEMPOTENCY_ROOT,
                output_port="out",
                emission_sequence=0,
            )
            liveWaiter = op._pending_publish_responses.get(slotMessageId)
            self.assertIsNotNone(liveWaiter)

            # Reusing the live slot must be refused rather than silently
            # replacing the registry entry and stranding the first waiter.
            with self.assertRaisesRegex(RuntimeError, "already in flight"):
                await op._async_sendPublishRequest(
                    output_port="out",
                    publish_request=operator_pb2.DeliverRequest(
                        port="out", message_id=slotMessageId
                    ),
                    wait_for_publish_response=True,
                )

        self.assertIs(op._pending_publish_responses.get(slotMessageId), liveWaiter)
        self.assertFalse(firstPublish.done())
        firstPublish.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await firstPublish
class _PromiseSidecar(operator_grpc.OperatorSidecarBase):
    """A grpclib OperatorSidecar that answers Promise calls with a fixed result.

    It records each request and the time left on its deadline so a test can
    check what the operator sent.
    """

    def __init__(self) -> None:
        self.requests: list[operator_pb2.PromiseRequest] = []
        self.timeRemaining: list[Optional[float]] = []

    async def Publish(self, stream) -> None:
        raise GRPCError(GrpcStatus.UNIMPLEMENTED, "Publish is not used by this test")

    async def Ack(self, stream) -> None:
        raise GRPCError(GrpcStatus.UNIMPLEMENTED, "Ack is not used by this test")

    async def Kv(self, stream) -> None:
        raise GRPCError(GrpcStatus.UNIMPLEMENTED, "Kv is not used by this test")

    async def Promise(self, stream) -> None:
        request = await stream.recv_message()
        self.requests.append(request)
        self.timeRemaining.append(None if stream.deadline is None else stream.deadline.time_remaining())
        response = operator_pb2.PromiseResponse()
        if request.WhichOneof("op") == "create":
            response.result.root_id = "root-1"
        else:
            response.error.code = 8
            response.error.message = "too many roots"
        await stream.send_message(response)


class PromiseErrorEncodingTests(unittest.TestCase):
    def test_shortErrorIsStoredWhole(self) -> None:
        outcome = promise_api.encodeError(ValueError("boom"))

        self.assertEqual(outcome.inline_bytes, b"ValueError: boom")
        self.assertEqual(outcome.error_kind, multi_queue_common_pb2.APPLICATION)

    def test_longErrorIsCutOnACharacterBoundary(self) -> None:
        # Each "\u00e9" is two UTF-8 bytes. The text before the 15-byte suffix
        # gets 1009 bytes, an odd count, so the cut splits one and drops its first byte.
        outcome = promise_api.encodeError("\u00e9" * 2000)

        data = outcome.inline_bytes
        self.assertEqual(len(data), promise_api.MAX_ERROR_TEXT_BYTES - 1)
        self.assertEqual(data.decode("utf-8"), "\u00e9" * 504 + "... (truncated)")

    def test_loneSurrogateIsReplaced(self) -> None:
        outcome = promise_api.encodeError(ValueError("bad \udc80 byte"))

        self.assertEqual(outcome.inline_bytes, b"ValueError: bad ? byte")


class OperatorPromiseCallTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self._socketPath = os.path.join(self._tempDir.name, "sidecar.sock")
        self._sidecar = _PromiseSidecar()
        self._server = Server([self._sidecar])
        await self._server.start(path=self._socketPath)
        self._channel = Channel(path=self._socketPath)
        self._operator = Operator()
        self._operator._sidecar_stub = operator_grpc.OperatorSidecarStub(self._channel)

    async def asyncTearDown(self) -> None:
        self._channel.close()
        self._server.close()
        await self._server.wait_closed()
        self._tempDir.cleanup()

    async def test_promiseCallRoundTripsThroughTheSidecar(self):
        request = operator_pb2.PromiseRequest()
        request.create.activation_id = "activation-1"
        request.create.task_spec = b"root-task"

        response = await self._operator._async_promiseCall(request)

        self.assertEqual(response.error.code, 0)
        self.assertEqual(response.result.root_id, "root-1")
        self.assertEqual(self._sidecar.requests, [request])
        self.assertEqual(self._sidecar.requests[0].create.connection_id, "")
        self.assertIsNone(self._sidecar.timeRemaining[0])

    async def test_promiseCallReturnsTheSubstrateError(self):
        request = operator_pb2.PromiseRequest()
        request.retire.root_id = "root-1"

        response = await self._operator._async_promiseCall(request)

        self.assertEqual(response.error.code, 8)
        self.assertEqual(response.error.message, "too many roots")
        self.assertFalse(response.HasField("result"))

    async def test_awaitFutureCallDeadlineIsTimeoutPlusOneSecond(self):
        request = operator_pb2.PromiseRequest()
        request.await_future.root_id = "root-1"
        request.await_future.timeout_millis = 4000

        await self._operator._async_promiseCall(request)

        timeRemaining = self._sidecar.timeRemaining[0]
        self.assertIsNotNone(timeRemaining)
        self.assertGreater(timeRemaining, 4.0)
        self.assertLessEqual(timeRemaining, 5.0)

    async def test_promiseCallRequiresAConnectedOperator(self):
        with self.assertRaises(RuntimeError):
            await Operator()._async_promiseCall(operator_pb2.PromiseRequest())


class _ScriptedPromiseSidecar(_PromiseSidecar):
    """A grpclib OperatorSidecar whose Promise answers come from a test function.

    An answer of None resets the stream before any response is sent.
    """

    def __init__(self, answer) -> None:
        super().__init__()
        self._answer = answer

    async def Promise(self, stream) -> None:
        request = await stream.recv_message()
        self.requests.append(request)
        self.timeRemaining.append(None if stream.deadline is None else stream.deadline.time_remaining())
        response = self._answer(request)
        if asyncio.iscoroutine(response):
            response = await response
        if response is None:
            await stream.cancel()
            return
        await stream.send_message(response)


def _okResponse(**resultFields) -> operator_pb2.PromiseResponse:
    response = operator_pb2.PromiseResponse()
    response.result.CopyFrom(multi_queue_result_pb2.MultiQueuePromiseResult(**resultFields))
    return response


def _errorResponse(code: int, message: str) -> operator_pb2.PromiseResponse:
    response = operator_pb2.PromiseResponse()
    response.error.code = code
    response.error.message = message
    return response


@operator_ports(
    _buildOperatorPorts(
        ingress=[("process", timestamp_pb2.Timestamp.DESCRIPTOR.full_name)],
        egress=[],
    )
)
class _PromiseApiOperator(Operator):
    def __init__(self) -> None:
        super().__init__()
        self.taskRuns: list[tuple[Promise, int]] = []
        self.taskError: Optional[Exception] = None
        self.handlerFutures: list[Future] = []
        self.misuseErrors: list[Exception] = []

    @Operator.task("fulfillSelf", input=duration_pb2.Duration, output=duration_pb2.Duration)
    async def fulfillSelf(self, *, promise: Promise, message: Message) -> None:
        await self.async_fulfillPromise(promise, duration_pb2.Duration(seconds=message.seconds))

    @Operator.task("misuse", input=duration_pb2.Duration, output=duration_pb2.Duration)
    async def misuse(self, *, promise: Promise, message: Message) -> duration_pb2.Duration:
        calls = (
            lambda: self.async_makePromise(),
            lambda: self.async_fulfillPromise(
                Promise(rootId=promise.rootId, index=promise.index + 1, epoch=1), None
            ),
            lambda: self.async_failPromise(
                Promise(rootId=promise.rootId, index=promise.index + 1, epoch=1), "not mine"
            ),
            lambda: self.async_awaitFuture(Future(rootId=promise.rootId), timeout=1.0),
        )
        for call in calls:
            try:
                await call()
            except PromiseError as exc:
                self.misuseErrors.append(exc)
        return duration_pb2.Duration(seconds=message.seconds)

    @Operator.task("square", input=duration_pb2.Duration, output=duration_pb2.Duration)
    async def square(self, *, promise: Promise, message: Message) -> duration_pb2.Duration:
        self.taskRuns.append((promise, message.seconds))
        if self.taskError is not None:
            raise self.taskError
        return duration_pb2.Duration(seconds=message.seconds * message.seconds)

    @Operator.on_ingress("process")
    async def handle(self, *, input_port: str, message: Message):
        del input_port
        for _ in range(message.seconds):
            _, future = await self.async_makePromise(self.square(duration_pb2.Duration(seconds=3)))
            self.handlerFutures.append(future)
        return Result(ok=True)


def _taskDelivery(
    *,
    rootId: str,
    index: int,
    attempt: int,
    spec: bytes,
) -> operator_pb2.DeliverRequest:
    request = operator_pb2.DeliverRequest(
        port=Operator.PROMISE_TASK_PORT,
        message_id="50000000-0000-4000-8000-000000000001",
        delivery_attempt=attempt,
    )
    request.payload.Pack(
        multi_queue_common_pb2.MultiQueuePromiseTaskDelivery(
            root_id=rootId, index=index, task_spec=spec
        )
    )
    return request


class OperatorPromiseApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self._socketPath = os.path.join(self._tempDir.name, "sidecar.sock")
        self._answers = []
        self._sidecar = _ScriptedPromiseSidecar(lambda request: self._answers.pop(0)(request))
        self._server = Server([self._sidecar])
        await self._server.start(path=self._socketPath)
        self._channel = Channel(path=self._socketPath)
        self._operator = _PromiseApiOperator()
        self._operator._sidecar_stub = operator_grpc.OperatorSidecarStub(self._channel)

    async def asyncTearDown(self) -> None:
        self._channel.close()
        self._server.close()
        await self._server.wait_closed()
        self._tempDir.cleanup()

    def _squareSpec(self, seconds: int) -> bytes:
        return self._operator.square(duration_pb2.Duration(seconds=seconds)).spec()

    async def test_makePromiseOrdinalRestartsForEachDelivery(self):
        self._answers = [lambda request: _okResponse(root_id=f"root-{request.create.ordinal}")] * 4
        delivery = operator_pb2.DeliverRequest(
            port="process",
            message_id="40000000-0000-4000-8000-000000000009",
            delivery_attempt=1,
        )
        delivery.payload.Pack(timestamp_pb2.Timestamp(seconds=2))

        for attempt in (1, 2):
            delivery.delivery_attempt = attempt
            result = await self._operator._async_processDeliverRequest(delivery)
            self.assertTrue(result.ok)

        creates = [(request.create.activation_id, request.create.ordinal) for request in self._sidecar.requests]
        activationId = "40000000-0000-4000-8000-000000000009"
        self.assertEqual(creates, [(activationId, 0), (activationId, 1)] * 2)
        self.assertEqual(self._sidecar.requests[0].create.task_spec, self._squareSpec(3))
        self.assertEqual(self._sidecar.requests[0].create.connection_id, "")
        self.assertEqual(
            [future.rootId for future in self._operator.handlerFutures],
            ["root-0", "root-1", "root-0", "root-1"],
        )

    async def test_keyedMakePromiseSendsItsKeyAndTakesNoOrdinal(self):
        self._answers = [lambda request: _okResponse(root_id=f"root-{len(self._sidecar.requests)}")] * 3
        keyedFutures: list[Future] = []

        async def handle(*, input_port: str, message: Message):
            del input_port, message
            _, first = await self._operator.async_makePromise(key="thread-1/task-a")
            _, second = await self._operator.async_makePromise()
            _, third = await self._operator.async_makePromise(
                self._operator.square(duration_pb2.Duration(seconds=2)), key="thread-1/task-b"
            )
            keyedFutures.extend([first, second, third])
            for badKey in ("", "k" * 513, 7):
                with self.assertRaises(ValueError):
                    await self._operator.async_makePromise(key=badKey)  # type: ignore[arg-type]
            return Result(ok=True)

        self._operator.handle = handle  # type: ignore[method-assign]
        delivery = operator_pb2.DeliverRequest(
            port="process",
            message_id="40000000-0000-4000-8000-00000000000a",
            delivery_attempt=1,
        )
        delivery.payload.Pack(timestamp_pb2.Timestamp(seconds=0))

        result = await self._operator._async_processDeliverRequest(delivery)

        self.assertTrue(result.ok)
        creates = [
            (
                request.create.activation_id,
                request.create.explicit_key if request.create.HasField("explicit_key") else None,
                request.create.ordinal,
            )
            for request in self._sidecar.requests
        ]
        activationId = "40000000-0000-4000-8000-00000000000a"
        # The unkeyed create gets ordinal 0: the keyed one before it took none.
        self.assertEqual(
            creates,
            [(activationId, "thread-1/task-a", 0), (activationId, None, 0), (activationId, "thread-1/task-b", 0)],
        )
        self.assertEqual(self._sidecar.requests[2].create.task_spec, self._squareSpec(2))
        self.assertEqual([future.rootId for future in keyedFutures], ["root-1", "root-2", "root-3"])

    async def test_makePromiseInheritsActivationDeadline(self):
        self._answers = [lambda request: _okResponse(root_id=f"root-{len(self._sidecar.requests)}")] * 4

        async def handle(*, input_port: str, message: Message):
            del input_port, message
            await self._operator.async_makePromise(self._operator.square(duration_pb2.Duration(seconds=1)))
            await self._operator.async_makePromise(key="thread-1/task-a")
            return Result(ok=True)

        self._operator.handle = handle  # type: ignore[method-assign]
        deadline = 1_900_000_000_123_456
        withDeadline = operator_pb2.DeliverRequest(
            port="process",
            message_id="40000000-0000-4000-8000-00000000000b",
            delivery_attempt=1,
        )
        withDeadline.payload.Pack(timestamp_pb2.Timestamp(seconds=0))
        withDeadline.message_context.deadline_ts = deadline
        withoutDeadline = operator_pb2.DeliverRequest(
            port="process",
            message_id="40000000-0000-4000-8000-00000000000c",
            delivery_attempt=1,
        )
        withoutDeadline.payload.Pack(timestamp_pb2.Timestamp(seconds=0))

        self.assertTrue((await self._operator._async_processDeliverRequest(withDeadline)).ok)
        self.assertTrue((await self._operator._async_processDeliverRequest(withoutDeadline)).ok)

        creates = [request.create for request in self._sidecar.requests]
        self.assertEqual(len(creates), 4)
        # Unkeyed then keyed inside the delivery with a deadline: both carry it.
        self.assertFalse(creates[0].HasField("explicit_key"))
        self.assertEqual(creates[1].explicit_key, "thread-1/task-a")
        self.assertEqual([create.deadline_unix_micros for create in creates[:2]], [deadline, deadline])
        self.assertTrue(all(create.HasField("deadline_unix_micros") for create in creates[:2]))
        # The delivery without a deadline sends none.
        self.assertEqual([create.HasField("deadline_unix_micros") for create in creates[2:]], [False, False])

    async def test_makePromiseOutsideADeliveryIsRejected(self):
        with self.assertRaises(RuntimeError):
            await self._operator.async_makePromise()
        self.assertEqual(self._sidecar.requests, [])

    async def test_taskOfATerminalNodeRunsNoUserCodeAndAcks(self):
        for state in (
            multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE,
            multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED,
        ):
            self._answers = [lambda request, state=state: _okResponse(node_state=state, delivery_epoch=1)]
            result = await self._operator._async_processDeliverRequest(
                _taskDelivery(rootId="root-1", index=2, attempt=1, spec=self._squareSpec(4))
            )
            self.assertTrue(result.ok)
        for answer in (
            lambda request: _okResponse(
                node_state=multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING,
                delivery_epoch=1,
                cancelled=True,
            ),
            lambda request: _okResponse(obsolete=True),
            lambda request: _okResponse(
                node_state=multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING,
                delivery_epoch=2,
            ),
        ):
            self._answers = [answer]
            result = await self._operator._async_processDeliverRequest(
                _taskDelivery(rootId="root-1", index=2, attempt=1, spec=self._squareSpec(4))
            )
            self.assertTrue(result.ok)

        self.assertEqual(self._operator.taskRuns, [])
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["resolve"] * 5)
        self.assertEqual(
            (self._sidecar.requests[0].resolve.root_id, self._sidecar.requests[0].resolve.index,
             self._sidecar.requests[0].resolve.epoch),
            ("root-1", 2, 1),
        )

    async def test_taskReturnValueFulfillsItsPromiseAtTheDeliveryEpoch(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=2),
            lambda request: _okResponse(accepted=True),
        ]

        result = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=1, attempt=2, spec=self._squareSpec(4))
        )

        self.assertTrue(result.ok)
        self.assertEqual(self._operator.taskRuns, [(Promise(rootId="root-1", index=1, epoch=2), 4)])
        fulfill = self._sidecar.requests[1].fulfill
        self.assertEqual((fulfill.root_id, fulfill.index, fulfill.epoch), ("root-1", 1, 2))
        packed = any_pb2.Any()
        packed.ParseFromString(fulfill.value.inline_bytes)
        value = duration_pb2.Duration()
        self.assertTrue(packed.Unpack(value))
        self.assertEqual(value.seconds, 16)

    async def test_taskErrorFailsItsPromise(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
        self._operator.taskError = ValueError("bad input")
        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            lambda request: _okResponse(accepted=True),
        ]

        result = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=self._squareSpec(4))
        )

        self.assertTrue(result.ok)
        self.assertEqual(self._sidecar.requests[1].WhichOneof("op"), "fail")
        self.assertEqual(self._sidecar.requests[1].fail.error.inline_bytes, b"ValueError: bad input")

    async def test_staleEpochAcksAndQuotaNacks(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            lambda request: _errorResponse(9, "epoch 1 is older than delivery epoch 2"),
        ]
        stale = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=self._squareSpec(2))
        )
        self.assertTrue(stale.ok)

        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            lambda request: _errorResponse(8, "too many nodes"),
        ]
        quota = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=self._squareSpec(2))
        )
        self.assertFalse(quota.ok)

    async def test_commandErrorsMapToPromiseErrors(self):
        self._answers = [
            lambda request: _errorResponse(8, "too many roots"),
            lambda request: _errorResponse(9, "stale"),
            lambda request: _errorResponse(5, "no such root"),
        ]
        with self.assertRaises(PromiseQuotaError):
            await self._operator.async_retireFuture(Future(rootId="root-1"))
        with self.assertRaises(StalePromiseError):
            await self._operator.async_fulfillPromise(Promise(rootId="root-1", index=0, epoch=1), None)
        with self.assertRaises(PromiseError) as raised:
            await self._operator.async_cancelFuture(Future(rootId="root-1"))
        self.assertNotIsInstance(raised.exception, StalePromiseError)

    async def test_obsoleteCommandReturnsWithoutRaising(self):
        self._answers = [lambda request: _okResponse(obsolete=True)]
        result = await self._operator.async_failPromise(Promise(rootId="root-1", index=0, epoch=1), "late")
        self.assertTrue(result.obsolete)

    async def test_awaitFutureRepeatsOneSecondReadsUntilReady(self):
        self._answers = [lambda request: _okResponse(ready=False)] * 2 + [
            lambda request: _okResponse(
                ready=True,
                node_state=multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE,
                outcome=promise_api.encodeValue(duration_pb2.Duration(seconds=9)),
            )
        ]

        value = await self._operator.async_awaitFuture(Future(rootId="root-1"), timeout=30.0)

        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["await_future"] * 3)
        for request in self._sidecar.requests:
            self.assertEqual(request.await_future.root_id, "root-1")
            self.assertLessEqual(request.await_future.timeout_millis, 1000)
            self.assertGreater(request.await_future.timeout_millis, 0)
        self.assertEqual(value, duration_pb2.Duration(seconds=9))

    async def test_awaitFutureOfAReadyRootThatIsNotTerminalRaises(self):
        # A root is one node, so only a terminal root is ever ready; any other
        # state is a substrate bug, not a value or an empty result.
        self._answers = [
            lambda request: _okResponse(
                ready=True,
                root_id="root-1",
                node_state=multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING,
            )
        ]

        with self.assertRaises(PromiseError) as raised:
            await self._operator.async_awaitFuture(Future(rootId="root-1"), timeout=30.0)

        self.assertIn("root_id=root-1", str(raised.exception))
        self.assertIn("non-terminal", str(raised.exception))

    async def test_awaitFutureRaisesTheFailureOfATerminalRoot(self):
        self._answers = [
            lambda request: _okResponse(
                ready=True,
                node_state=multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR,
                outcome=multi_queue_common_pb2.MultiQueuePromiseOutcome(
                    error_kind=multi_queue_common_pb2.DROPPED
                ),
            )
        ]
        with self.assertRaises(PromiseFailedError) as raised:
            await self._operator.async_awaitFuture(Future(rootId="root-1"))
        self.assertTrue(raised.exception.dropped)

    async def test_awaitFutureTimesOutAtTheCallerDeadline(self):
        async def _async_notReadyAfterTheSlice(request):
            # The real sidecar waits out the read's timeout before answering.
            await asyncio.sleep(request.await_future.timeout_millis / 1000)
            return _okResponse(ready=False)

        self._answers = [_async_notReadyAfterTheSlice] * 10

        with self.assertRaises(TimeoutError):
            await self._operator.async_awaitFuture(Future(rootId="root-1"), timeout=0.3)

        self.assertGreaterEqual(len(self._sidecar.requests), 1)
        for request in self._sidecar.requests:
            self.assertLessEqual(request.await_future.timeout_millis, 300)

    async def test_failedFulfillInsideATaskNacksTheDelivery(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
        # The sidecar answers UNAVAILABLE to the task's fulfill, and would accept a fail.
        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            lambda request: _errorResponse(14, "leader required"),
            lambda request: _okResponse(accepted=True),
        ]
        spec = self._operator.fulfillSelf(duration_pb2.Duration(seconds=5)).spec()

        result = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=spec)
        )

        self.assertFalse(result.ok)
        # The Promise is not failed, so the redelivery runs the task again.
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["resolve", "fulfill"])

    async def test_transportErrorOnFulfillInsideATaskNacksWithoutFailingThePromise(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING

        async def _async_unavailable(request):
            raise GRPCError(GrpcStatus.UNAVAILABLE, "sidecar restarting")

        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            _async_unavailable,
            lambda request: _okResponse(accepted=True),
        ]
        spec = self._operator.fulfillSelf(duration_pb2.Duration(seconds=5)).spec()

        result = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=spec)
        )

        self.assertFalse(result.ok)
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["resolve", "fulfill"])

    async def test_droppedStreamOnFulfillInsideATaskNacksWithoutFailingThePromise(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
        # The sidecar resets the fulfill stream before answering, and would accept a fail.
        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            lambda request: None,
            lambda request: _okResponse(accepted=True),
        ]
        spec = self._operator.fulfillSelf(duration_pb2.Duration(seconds=5)).spec()

        result = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=spec)
        )

        self.assertFalse(result.ok)
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["resolve", "fulfill"])
        self.assertEqual(len(self._answers), 1)

    async def test_staleFulfillOfItsOwnPromiseInsideATaskAcks(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            lambda request: _errorResponse(9, "epoch 1 is older than delivery epoch 2"),
        ]
        spec = self._operator.fulfillSelf(duration_pb2.Duration(seconds=5)).spec()

        result = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=spec)
        )

        self.assertTrue(result.ok)
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["resolve", "fulfill"])

    async def test_unparseableTaskPayloadNacks(self):
        request = operator_pb2.DeliverRequest(
            port=Operator.PROMISE_TASK_PORT,
            message_id="50000000-0000-4000-8000-000000000002",
            delivery_attempt=1,
        )
        request.payload.Pack(duration_pb2.Duration(seconds=1))

        result = await self._operator._async_processDeliverRequest(request)

        self.assertFalse(result.ok)
        self.assertEqual(self._sidecar.requests, [])

    async def test_taskMayNotMakeFulfillOrFailAnotherOrAwait(self):
        pending = multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_PENDING
        self._answers = [
            lambda request: _okResponse(node_state=pending, delivery_epoch=1),
            lambda request: _okResponse(accepted=True),
        ]
        spec = self._operator.misuse(duration_pb2.Duration(seconds=2)).spec()

        result = await self._operator._async_processDeliverRequest(
            _taskDelivery(rootId="root-1", index=0, attempt=1, spec=spec)
        )

        self.assertTrue(result.ok)
        self.assertEqual(
            [str(error) for error in self._operator.misuseErrors],
            ["a task may only fulfill or fail its own Promise"] * 4,
        )
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["resolve", "fulfill"])

    async def test_awaitFutureReadsAgainAfterUnavailableAndASliceDeadline(self):
        async def _async_pastTheSliceDeadline(request):
            raise GRPCError(GrpcStatus.DEADLINE_EXCEEDED, "slice deadline")

        self._answers = [
            lambda request: _errorResponse(14, "leader required"),
            lambda request: _errorResponse(14, "leader required"),
            _async_pastTheSliceDeadline,
            lambda request: _okResponse(
                ready=True,
                node_state=multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE,
                outcome=promise_api.encodeValue(duration_pb2.Duration(seconds=7)),
            ),
        ]

        value = await self._operator.async_awaitFuture(Future(rootId="root-1"), timeout=30.0)

        self.assertEqual(value, duration_pb2.Duration(seconds=7))
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["await_future"] * 4)

    async def test_awaitFutureRaisesAtOnceOnNotFound(self):
        self._answers = [lambda request: _errorResponse(5, "root does not exist")]

        with self.assertRaises(PromiseError) as raised:
            await self._operator.async_awaitFuture(Future(rootId="root-1"), timeout=30.0)

        self.assertEqual(raised.exception.code, 5)
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["await_future"])

    async def test_awaitFutureRaisesAtOnceOnFailedPrecondition(self):
        self._answers = [lambda request: _errorResponse(9, "runtime state missing")]

        with self.assertRaises(PromiseError) as raised:
            await self._operator.async_awaitFuture(Future(rootId="root-1"), timeout=30.0)

        self.assertEqual(raised.exception.code, 9)
        self.assertEqual([request.WhichOneof("op") for request in self._sidecar.requests], ["await_future"])

    async def test_awaitFutureReturnsTheValueOfACancelledRootThatFinished(self):
        self._answers = [
            lambda request: _okResponse(
                ready=True,
                cancelled=True,
                node_state=multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE,
                outcome=promise_api.encodeValue(duration_pb2.Duration(seconds=3)),
            )
        ]

        value = await self._operator.async_awaitFuture(Future(rootId="root-1"), timeout=30.0)

        self.assertEqual(value, duration_pb2.Duration(seconds=3))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
