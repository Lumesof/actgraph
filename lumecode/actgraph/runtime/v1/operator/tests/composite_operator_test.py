import unittest
from unittest.mock import patch

from google.protobuf import empty_pb2

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.operator.operator import CompositeOperator, Operator, operator_ports
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result


@operator_ports(
    {
        "ingress": [
            {
                "name": "a",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
            },
        ],
        "egress": [],
    }
)
class _OpA(Operator):
    @Operator.on_ingress("a")
    def handle_a(self, *, input_port: str, message: empty_pb2.Empty):
        return "a-handled"


@operator_ports(
    {
        "ingress": [
            {
                "name": "b",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
            },
        ],
        "egress": [],
    }
)
class _OpB(Operator):
    @Operator.on_ingress("b")
    def handle_b(self, *, input_port: str, message: empty_pb2.Empty):
        return Result(ok=True, message="b-ok")


@operator_ports(
    {
        "ingress": [
            {
                "name": "fail",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
            },
        ],
        "egress": [],
    }
)
class _OpFail(Operator):
    @Operator.on_ingress("fail")
    def handle_fail(self, *, input_port: str, message: empty_pb2.Empty):
        return Result(ok=False, message="fail")


@operator_ports(
    {
        "ingress": [],
        "egress": [],
    }
)
class _NoHandlers(Operator):
    pass

class CompositeOperatorTests(unittest.TestCase):
    def test_dispatch_first_match(self):
        comp = CompositeOperator([_OpA(), _OpB()])
        msg = empty_pb2.Empty()

        result_a = comp.dispatch(input_port="a", message=msg)
        self.assertEqual(result_a, "a-handled")

        result_b = comp.dispatch(input_port="b", message=msg)
        self.assertIsInstance(result_b, Result)
        self.assertTrue(result_b.ok)
        self.assertEqual(result_b.message, "b-ok")

    def test_dispatch_not_found(self):
        comp = CompositeOperator([_OpFail()])
        msg = empty_pb2.Empty()
        result = comp.dispatch(input_port="missing", message=msg)
        self.assertIsInstance(result, Result)
        self.assertFalse(result.ok)
        self.assertIn("not found", result.message)

    def test_dispatch_returns_last_result_if_all_fail(self):
        comp = CompositeOperator([_OpFail()])
        msg = empty_pb2.Empty()
        result = comp.dispatch(input_port="fail", message=msg)
        self.assertIsInstance(result, Result)
        self.assertFalse(result.ok)
        self.assertIn("fail", result.message)

    def test_dispatchSkipsNoHandlerLogWhenLaterOperatorHandles(self):
        comp = CompositeOperator([_NoHandlers(), _OpB()])
        msg = empty_pb2.Empty()

        with patch("lumecode.actgraph.runtime.v1.operator.operator.LOG.warning") as warning_mock:
            result = comp.dispatch(input_port="b", message=msg)

        self.assertIsInstance(result, Result)
        self.assertTrue(result.ok)
        warning_mock.assert_not_called()

    def test_dispatchLogsNoHandlerOnceWhenNoneMatch(self):
        comp = CompositeOperator([_NoHandlers(), _OpB(), _OpFail()])
        msg = empty_pb2.Empty()

        with patch("lumecode.actgraph.runtime.v1.operator.operator.LOG.warning") as warning_mock:
            result = comp.dispatch(input_port="missing", message=msg)

        self.assertIsInstance(result, Result)
        self.assertFalse(result.ok)
        warning_mock.assert_called_once()
        self.assertIn("No handler registered for input_port", warning_mock.call_args.args[0])


class CompositeOperatorMessageContextTests(unittest.IsolatedAsyncioTestCase):
    async def test_asyncProcessDeliverRequestPropagatesMessageContextToSubOperator(self):
        @operator_ports(
            {
                "ingress": [
                    {
                        "name": "ctx",
                        "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                        "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
                    },
                ],
                "egress": [],
            }
        )
        class _ContextAwareSubOperator(Operator):
            def __init__(self) -> None:
                super().__init__()
                self.trace_id = ""

            @Operator.on_ingress("ctx")
            def handle_ctx(self, *, input_port: str, message: empty_pb2.Empty):
                del input_port, message
                context = self.currentMessageContext()
                self.trace_id = context.trace_id if context is not None else ""
                return Result(ok=True)

        @operator_ports(
            {
                "ingress": [
                    {
                        "name": "ctx",
                        "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                        "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
                    },
                ],
                "egress": [],
            }
        )
        class _ContextComposite(CompositeOperator):
            @Operator.on_ingress("ctx")
            def handle_ctx(self, *, input_port: str, message: empty_pb2.Empty):
                return self.dispatch(input_port=input_port, message=message)

        sub_operator = _ContextAwareSubOperator()
        composite = _ContextComposite([sub_operator])
        request = operator_pb2.DeliverRequest(port="ctx")
        request.payload.Pack(empty_pb2.Empty())
        request.message_context.trace_id = "trace-composite"

        result = await composite._async_processDeliverRequest(request)

        self.assertTrue(result.ok)
        self.assertEqual(sub_operator.trace_id, "trace-composite")
        self.assertIsNone(composite.currentMessageContext())


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
