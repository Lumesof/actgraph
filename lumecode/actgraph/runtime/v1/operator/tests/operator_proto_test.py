"""Fixed wire numbers of the call contract on the operator wire.

Sidecar design §13.2-§13.4; dataflow model §7.3; the cross-operator calls
plan's wire-number table. Later changes must not renumber these.
"""

import logging
import unittest

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import multi_queue_common_pb2


class OperatorCallContractNumberTest(unittest.TestCase):
    def test_promiseRequestCarriesCreateCallAndItsPorts(self) -> None:
        fields = operator_pb2.PromiseRequest.DESCRIPTOR.fields_by_name
        self.assertEqual(fields["create_call"].number, 15)
        self.assertEqual(fields["create_call"].containing_oneof.name, "op")
        self.assertEqual(
            fields["create_call"].message_type.full_name,
            "lumecode.lumeflow.runtime.v1.opnet.braft_opnet.state_machine.MultiQueueCreateCallCommand",
        )
        self.assertEqual(fields["awaiting_port"].number, 16)
        self.assertIsNone(fields["awaiting_port"].containing_oneof)
        self.assertEqual(fields["call_port"].number, 17)
        self.assertIsNone(fields["call_port"].containing_oneof)

    def test_deliverRequestCarriesServicePayload(self) -> None:
        field = operator_pb2.DeliverRequest.DESCRIPTOR.fields_by_name["service_payload"]
        self.assertEqual(field.number, 8)
        self.assertEqual(field.containing_oneof.name, "payload_envelope")
        self.assertEqual(field.message_type, operator_pb2.ServiceDeliveryPayload.DESCRIPTOR)
        self.assertEqual(operator_pb2.ServiceDeliveryPayload.DESCRIPTOR.fields_by_name["request"].number, 1)

    def test_ackRequestCarriesServiceResult(self) -> None:
        field = operator_pb2.AckRequest.DESCRIPTOR.fields_by_name["service_result"]
        self.assertEqual(field.number, 5)
        self.assertEqual(field.message_type, operator_pb2.ServiceResult.DESCRIPTOR)
        resultFields = operator_pb2.ServiceResult.DESCRIPTOR.fields_by_name
        self.assertEqual(resultFields["response"].number, 1)
        self.assertEqual(resultFields["error"].number, 2)
        self.assertEqual(resultFields["response"].containing_oneof.name, "result")
        self.assertEqual(resultFields["error"].containing_oneof.name, "result")
        errorFields = operator_pb2.ServiceError.DESCRIPTOR.fields_by_name
        self.assertEqual(errorFields["type"].number, 1)
        self.assertEqual(errorFields["message"].number, 2)
        self.assertEqual(errorFields["kind"].number, 3)
        self.assertEqual(errorFields["kind"].enum_type, multi_queue_common_pb2.MultiQueuePromiseErrorKind.DESCRIPTOR)

    def test_serviceResultErrorRoundTripsItsKind(self) -> None:
        ack = operator_pb2.AckRequest(port="svc", message_id="m-1")
        ack.service_result.error.type = "ValueError"
        ack.service_result.error.message = "bad input"
        ack.service_result.error.kind = multi_queue_common_pb2.DEADLOCK

        parsed = operator_pb2.AckRequest()
        parsed.ParseFromString(ack.SerializeToString())

        self.assertEqual(parsed.service_result.WhichOneof("result"), "error")
        self.assertEqual(parsed.service_result.error.type, "ValueError")
        self.assertEqual(parsed.service_result.error.kind, multi_queue_common_pb2.DEADLOCK)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
