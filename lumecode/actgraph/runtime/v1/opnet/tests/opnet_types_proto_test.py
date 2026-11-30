import unittest

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2


class OpNetTypesProtoTest(unittest.TestCase):
    def test_messageContextRoundTrip(self) -> None:
        message = opnet_types_pb2.OpNetMessage(
            payload=b"payload",
            message_context=opnet_types_pb2.MessageContext(
                trace_id="f7fd31d5-2f4b-4413-b7b3-9f60df5ea2a9",
                bridge_link_refs=["link-a", "link-b"],
            ),
        )

        cloned = opnet_types_pb2.OpNetMessage()
        cloned.ParseFromString(message.SerializeToString())

        self.assertEqual(cloned.message_context.trace_id, message.message_context.trace_id)
        self.assertEqual(list(cloned.message_context.bridge_link_refs), ["link-a", "link-b"])

    def test_portTypeIncludesBridgeKinds(self) -> None:
        ingress_bridge = opnet_types_pb2.OpNetPort.PortType.INGRESS_BRIDGE
        egress_bridge = opnet_types_pb2.OpNetPort.PortType.EGRESS_BRIDGE

        self.assertNotEqual(ingress_bridge, opnet_types_pb2.OpNetPort.PortType.INGRESS)
        self.assertNotEqual(egress_bridge, opnet_types_pb2.OpNetPort.PortType.EGRESS)
        self.assertEqual(opnet_types_pb2.OpNetPort.PortType.Name(ingress_bridge), "INGRESS_BRIDGE")
        self.assertEqual(opnet_types_pb2.OpNetPort.PortType.Name(egress_bridge), "EGRESS_BRIDGE")

    def test_portTypeIncludesScatterGatherKinds(self) -> None:
        scatter_port = opnet_types_pb2.OpNetPort.PortType.SCATTER
        gather_port = opnet_types_pb2.OpNetPort.PortType.GATHER

        self.assertEqual(opnet_types_pb2.OpNetPort.PortType.Name(scatter_port), "SCATTER")
        self.assertEqual(opnet_types_pb2.OpNetPort.PortType.Name(gather_port), "GATHER")
        self.assertNotEqual(scatter_port, opnet_types_pb2.OpNetPort.PortType.EGRESS)
        self.assertNotEqual(gather_port, opnet_types_pb2.OpNetPort.PortType.INGRESS)


    def test_portTypeIncludesCallKinds(self) -> None:
        # Dataflow model §7.1: a CALL port's producer binding and a SERVICE
        # port's consumer binding on a call queue.
        self.assertEqual(opnet_types_pb2.OpNetPort.PortType.Value("CALL"), 6)
        self.assertEqual(opnet_types_pb2.OpNetPort.PortType.Value("SERVICE"), 7)

if __name__ == "__main__":
    unittest.main()
