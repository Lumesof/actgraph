import asyncio
import queue
import threading
import unittest
from typing import Any, Optional
from unittest.mock import MagicMock, patch

from google.protobuf import duration_pb2
from google.protobuf import timestamp_pb2
from google.protobuf.message import Message

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import MessageContext, Result


_TEST_IDEMPOTENCY_ROOT = "3f2504e0-4f89-41d3-9a0c-0305e82c3302"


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
    async def sendMessage(self, request: Any):
        await super().sendMessage(request)
        if not isinstance(request, operator_pb2.DeliverRequest):
            return
        self._incoming.put(
            operator_pb2.PublishResponse(
                port=request.port,
                message_id=request.message_id,
            )
        )

    send_message = sendMessage


class _StubWithStream:
    def __init__(self, publish_stream: _DummyStream, ack_stream: _DummyStream) -> None:
        self.publish_stream = publish_stream
        self.ack_stream = ack_stream

    def Publish(self):
        return self.publish_stream

    def Ack(self):
        return self.ack_stream


def _protoPort(*, name: str, typeUrl: str) -> dict[str, Any]:
    return {
        "name": name,
        "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
        "type_url": typeUrl,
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


class OperatorScatterGatherConformanceTests(unittest.IsolatedAsyncioTestCase):
    async def test_scatterToGatherHappyPath(self):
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
        class ScatterGatherOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.receivedBySubport: dict[str, Message] = {}
                self.receivedTraceId: Optional[str] = None

            @Operator.on_gather("aggregate")
            async def handleGather(self, *, input_port: str, message: Message):
                del input_port
                self.receivedBySubport = dict(message)
                context = self.currentMessageContext()
                self.receivedTraceId = context.trace_id if context is not None else None
                return Result(ok=True)

        op = ScatterGatherOperator()
        channel_instance = MagicMock(name="channel")
        publish_stream = _AutoPublishResponseStream()
        ack_stream = _DummyStream()
        stub_instance = _StubWithStream(publish_stream, ack_stream)

        with patch("lumecode.actgraph.runtime.v1.operator.operator.Channel", return_value=channel_instance), \
            patch("lumecode.actgraph.runtime.v1.operator.operator.OperatorSidecarStubType", return_value=stub_instance):
            await op.async_connect("tcp://example.com:50051")

        try:
            # This scatter is published directly rather than from a handler, so it
            # must supply its own idempotency root for slot derivation.
            with op.outputIdempotencyScope(root=_TEST_IDEMPOTENCY_ROOT):
                await op.async_scatter(
                    output_port="fanout",
                    master_context=MessageContext(trace_id="trace-master"),
                    timeout_ms=1500,
                    messages={
                        "left": (None, timestamp_pb2.Timestamp(seconds=5)),
                        "right": (None, duration_pb2.Duration(seconds=7)),
                    },
                )
            await asyncio.wait_for(publish_stream.sent_event.wait(), timeout=0.1)
            self.assertEqual(len(publish_stream.sent), 1)
            scatter_request = publish_stream.sent[0]
            self.assertEqual(scatter_request.WhichOneof("payload_envelope"), "scatter_payload")
            self.assertEqual(scatter_request.port, "fanout")
            self.assertEqual(scatter_request.message_context.trace_id, "trace-master")
            self.assertEqual(scatter_request.scatter_payload.timeout_millis_override, 1500)
            self.assertEqual(
                [payload.subport_name for payload in scatter_request.scatter_payload.subport_payloads],
                ["left", "right"],
            )

            gather_request = operator_pb2.DeliverRequest(
                port="aggregate",
                message_id="gather-1",
            )
            gather_request.gather_payload.master_message_context.trace_id = "trace-master"
            gather_request.gather_payload.subport_payloads["left"].Pack(timestamp_pb2.Timestamp(seconds=5))
            gather_request.gather_payload.subport_payloads["right"].Pack(duration_pb2.Duration(seconds=7))

            result = await op._async_processDeliverRequest(gather_request)

            self.assertTrue(result.ok)
            self.assertEqual(op.receivedTraceId, "trace-master")
            self.assertIn("left", op.receivedBySubport)
            self.assertIn("right", op.receivedBySubport)
            self.assertEqual(op.receivedBySubport["left"].seconds, 5)
            self.assertEqual(op.receivedBySubport["right"].seconds, 7)
        finally:
            publish_stream.close()
            ack_stream.close()
            await op._async_shutdownStream()

    async def test_gatherNonOkResultNacksMessage(self):
        @operator_ports(
            {
                "ingress": [],
                "egress": [],
                "gather": [
                    _protoGatherPort(
                        name="aggregate",
                        ingressSubports=[
                            ("left", timestamp_pb2.Timestamp.DESCRIPTOR.full_name),
                        ],
                    )
                ],
            }
        )
        class NonOkGatherOperator(Operator):
            @Operator.on_gather("aggregate")
            def handleGather(self, *, input_port: str, message: Message):
                del input_port, message
                return Result(ok=False, message="declined")

        op = NonOkGatherOperator()
        gather_request = operator_pb2.DeliverRequest(
            port="aggregate",
            message_id="gather-2",
        )
        gather_request.gather_payload.master_message_context.trace_id = "trace-master"
        gather_request.gather_payload.subport_payloads["left"].Pack(timestamp_pb2.Timestamp(seconds=11))

        result = await op._async_processDeliverRequest(gather_request)

        self.assertFalse(result.ok)
        self.assertEqual(result.message, "declined")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
