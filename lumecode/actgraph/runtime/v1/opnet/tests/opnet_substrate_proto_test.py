"""Fixed wire numbers of the substrate's call and node-bind-token contract.

Substrate design §8, §15.1, §16; the cross-operator calls plan's wire-number
table. Later changes must not renumber these.
"""

import logging
import unittest

from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import opnet_substrate_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import multi_queue_command_pb2


class OpNetSubstrateCallContractNumberTest(unittest.TestCase):
    def test_permissionDeniedResultCode(self) -> None:
        self.assertEqual(
            opnet_substrate_pb2.OpNetSubstrateResultCode.Value("OPNET_SUBSTRATE_RESULT_CODE_PERMISSION_DENIED"),
            10,
        )

    def test_everyBindRequestCarriesNodeBindToken(self) -> None:
        expected = {
            opnet_substrate_pb2.OpNetSubstrateAddProducerRequest: 6,
            opnet_substrate_pb2.OpNetSubstrateAddConsumerRequest: 7,
            opnet_substrate_pb2.OpNetSubstrateAddScattererRequest: 6,
            opnet_substrate_pb2.OpNetSubstrateAddGathererRequest: 7,
        }
        for messageClass, number in expected.items():
            with self.subTest(message=messageClass.DESCRIPTOR.name):
                field = messageClass.DESCRIPTOR.fields_by_name["node_bind_token"]
                self.assertEqual(field.number, number)
                self.assertEqual(field.type, field.TYPE_STRING)

    def test_createCallIsDataPlaneOperation26(self) -> None:
        field = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest.DESCRIPTOR.fields_by_name["create_call"]
        self.assertEqual(field.number, 26)
        self.assertEqual(field.containing_oneof.name, "operation")
        self.assertEqual(field.message_type, opnet_substrate_pb2.OpNetSubstrateCreateCallRequest.DESCRIPTOR)
        requestFields = opnet_substrate_pb2.OpNetSubstrateCreateCallRequest.DESCRIPTOR.fields_by_name
        self.assertEqual(
            {name: requestFields[name].number for name in requestFields},
            {
                "connection_id": 1,
                "activation_id": 2,
                "ordinal": 3,
                "request": 4,
                "deadline_unix_micros": 5,
            },
        )

    def test_awaitFutureCarriesTheAwaitingDelivery(self) -> None:
        for messageClass in (
            opnet_substrate_pb2.OpNetSubstrateAwaitFutureRequest,
            multi_queue_command_pb2.MultiQueueAwaitFutureRequest,
        ):
            with self.subTest(message=messageClass.DESCRIPTOR.name):
                fields = messageClass.DESCRIPTOR.fields_by_name
                self.assertEqual(fields["awaiting_connection_id"].number, 4)
                self.assertEqual(fields["awaiting_message_id"].number, 5)

    def test_managerServesRegisterCallLinkAndGetNodeBindToken(self) -> None:
        service = opnet_substrate_pb2.DESCRIPTOR.services_by_name["OpNetSubstrateManagerService"]
        registerCallLink = service.methods_by_name["RegisterCallLink"]
        self.assertEqual(
            registerCallLink.input_type, opnet_substrate_pb2.OpNetSubstrateRegisterCallLinkRequest.DESCRIPTOR
        )
        self.assertEqual(
            registerCallLink.output_type, opnet_substrate_pb2.OpNetSubstrateRegisterCallLinkResponse.DESCRIPTOR
        )
        getNodeBindToken = service.methods_by_name["GetNodeBindToken"]
        self.assertEqual(
            getNodeBindToken.input_type, opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenRequest.DESCRIPTOR
        )
        self.assertEqual(
            getNodeBindToken.output_type, opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse.DESCRIPTOR
        )
        tokenRequestFields = opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenRequest.DESCRIPTOR.fields_by_name
        self.assertEqual(tokenRequestFields["job_id"].number, 1)
        self.assertEqual(tokenRequestFields["node_id"].number, 2)
        self.assertEqual(
            opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse.DESCRIPTOR.fields_by_name[
                "node_bind_token"
            ].number,
            2,
        )
        registerFields = opnet_substrate_pb2.OpNetSubstrateRegisterCallLinkRequest.DESCRIPTOR.fields_by_name
        commandFields = multi_queue_command_pb2.MultiQueueRegisterCallLinkCommand.DESCRIPTOR.fields_by_name
        for name, commandField in commandFields.items():
            with self.subTest(field=name):
                self.assertEqual(registerFields[name].number, commandField.number)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
