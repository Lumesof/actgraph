import logging
import unittest

from google.protobuf import descriptor_pb2

from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2


def _protoPayloadType(typeUrl: str) -> opnet_types_pb2.OpNetPayloadType:
    payloadType = opnet_types_pb2.OpNetPayloadType()
    payloadType.serialization_format = opnet_types_pb2.OpNetPayloadType.PROTO
    payloadType.type_url = typeUrl
    return payloadType


class DagProtoScatterGatherSchemaTests(unittest.TestCase):
    def test_serializationRoundTripPreservesScatterGatherFields(self):
        dag = dag_pb2.Dag(name="scatter-gather-dag")
        dag.graph_type = dag_pb2.GraphType.ASYNC

        operator = dag.operators.add()
        operator.name = "scatterer"
        operator.image_url = "gcr.io/example/scatterer@sha256:abc123"

        scatterPort = operator.scatter_ports.add()
        scatterPort.name = "fanout"
        scatterLeftSubport = scatterPort.egress_subports.add()
        scatterLeftSubport.name = "left"
        scatterLeftSubport.payload_type.CopyFrom(
            _protoPayloadType("type.googleapis.com/example.LeftPayload")
        )
        scatterRightSubport = scatterPort.egress_subports.add()
        scatterRightSubport.name = "right"
        scatterRightSubport.payload_type.CopyFrom(
            _protoPayloadType("type.googleapis.com/example.RightPayload")
        )

        gatherPort = operator.gather_ports.add()
        gatherPort.name = "aggregate"
        gatherLeftSubport = gatherPort.ingress_subports.add()
        gatherLeftSubport.name = "left"
        gatherLeftSubport.payload_type.CopyFrom(
            _protoPayloadType("type.googleapis.com/example.LeftPayload")
        )
        gatherRightSubport = gatherPort.ingress_subports.add()
        gatherRightSubport.name = "right"
        gatherRightSubport.payload_type.CopyFrom(
            _protoPayloadType("type.googleapis.com/example.RightPayload")
        )

        binding = dag.scatter_gather_bindings.add()
        binding.scatter_port.operator = "scatterer"
        binding.scatter_port.port = "fanout"
        binding.gather_port.operator = "scatterer"
        binding.gather_port.port = "aggregate"

        scatterLink = dag.links.add()
        scatterLink.name = "scatter-left"
        scatterLink.link_type = dag_pb2.Link.REGULAR
        scatterLink.ingress_operator = "scatterer"
        scatterLink.ingress_port = "aggregate/left"
        scatterLink.egress_endpoints.add(
            subport={"operator": "scatterer", "port": "fanout", "subport": "left"}
        )
        scatterLink.ingress_endpoint.subport.operator = "scatterer"
        scatterLink.ingress_endpoint.subport.port = "aggregate"
        scatterLink.ingress_endpoint.subport.subport = "left"
        scatterLink.link_group = "scatterer-group"
        scatterLink.group_subport = "left"
        scatterLink.payload_type.CopyFrom(_protoPayloadType("type.googleapis.com/example.LeftPayload"))

        gatherLink = dag.links.add()
        gatherLink.name = "gatherer-root/left"
        gatherLink.link_type = dag_pb2.Link.GATHERER_SUBLINK
        gatherLink.parent_link = "gatherer-root"
        gatherLink.egress_endpoints.add(port={"operator": "scatterer", "port": "bridge-left"})
        gatherLink.ingress_operator = "scatterer"
        gatherLink.ingress_port = "aggregate/left"
        gatherLink.link_group = "gatherer-group"
        gatherLink.group_subport = "left"
        gatherLink.payload_type.CopyFrom(_protoPayloadType("type.googleapis.com/example.LeftPayload"))

        scattererGroup = dag.link_groups.add()
        scattererGroup.name = "scatterer-group"
        scattererGroup.group_type = dag_pb2.LinkGroup.SCATTERER
        scattererGroup.anchor_port.operator = "scatterer"
        scattererGroup.anchor_port.port = "fanout"
        scattererGroupLeftSublink = scattererGroup.sublinks.add()
        scattererGroupLeftSublink.subport = "left"
        scattererGroupLeftSublink.link_name = "scatter-left"

        gathererGroup = dag.link_groups.add()
        gathererGroup.name = "gatherer-group"
        gathererGroup.group_type = dag_pb2.LinkGroup.GATHERER
        gathererGroup.anchor_port.operator = "scatterer"
        gathererGroup.anchor_port.port = "aggregate"
        gathererGroup.root_link = "gatherer-root"
        gathererGroupLeftSublink = gathererGroup.sublinks.add()
        gathererGroupLeftSublink.subport = "left"
        gathererGroupLeftSublink.link_name = "gatherer-root/left"

        groupBinding = dag.scatter_gather_group_bindings.add()
        groupBinding.scatterer_group = "scatterer-group"
        groupBinding.gatherer_group = "gatherer-group"

        serialized = dag.SerializeToString()
        parsedDag = dag_pb2.Dag()
        parsedDag.ParseFromString(serialized)

        self.assertEqual(parsedDag.name, "scatter-gather-dag")
        self.assertEqual(parsedDag.graph_type, dag_pb2.GraphType.ASYNC)
        self.assertEqual(len(parsedDag.operators), 1)
        self.assertEqual(len(parsedDag.operators[0].scatter_ports), 1)
        self.assertEqual(len(parsedDag.operators[0].gather_ports), 1)
        self.assertEqual(
            [subport.name for subport in parsedDag.operators[0].scatter_ports[0].egress_subports],
            ["left", "right"],
        )
        self.assertEqual(
            [subport.name for subport in parsedDag.operators[0].gather_ports[0].ingress_subports],
            ["left", "right"],
        )
        self.assertEqual(len(parsedDag.scatter_gather_bindings), 1)
        self.assertEqual(parsedDag.scatter_gather_bindings[0].scatter_port.operator, "scatterer")
        self.assertEqual(parsedDag.scatter_gather_bindings[0].scatter_port.port, "fanout")
        self.assertEqual(parsedDag.scatter_gather_bindings[0].gather_port.operator, "scatterer")
        self.assertEqual(parsedDag.scatter_gather_bindings[0].gather_port.port, "aggregate")
        self.assertEqual(len(parsedDag.link_groups), 2)
        self.assertEqual(len(parsedDag.scatter_gather_group_bindings), 1)
        self.assertEqual(parsedDag.scatter_gather_group_bindings[0].scatterer_group, "scatterer-group")
        self.assertEqual(parsedDag.scatter_gather_group_bindings[0].gatherer_group, "gatherer-group")
        self.assertEqual(parsedDag.links[1].link_type, dag_pb2.Link.GATHERER_SUBLINK)
        self.assertEqual(parsedDag.links[1].parent_link, "gatherer-root")

    def test_deserializationLegacyDagKeepsScatterGatherCollectionsEmpty(self):
        legacyDag = dag_pb2.Dag(name="legacy-dag")
        legacyDag.graph_type = dag_pb2.GraphType.SYNC

        legacyOperator = legacyDag.operators.add()
        legacyOperator.name = "legacy-operator"
        legacyOperator.image_url = "gcr.io/example/legacy@sha256:def456"

        ingressPort = legacyOperator.ports.add()
        ingressPort.name = "in"
        ingressPort.direction = dag_pb2.Port.INGRESS
        ingressPort.payload_type.CopyFrom(
            _protoPayloadType("type.googleapis.com/example.LegacyPayload")
        )

        egressPort = legacyOperator.ports.add()
        egressPort.name = "out"
        egressPort.direction = dag_pb2.Port.EGRESS
        egressPort.payload_type.CopyFrom(
            _protoPayloadType("type.googleapis.com/example.LegacyPayload")
        )

        parsedLegacyDag = dag_pb2.Dag()
        parsedLegacyDag.ParseFromString(legacyDag.SerializeToString())

        self.assertEqual(len(parsedLegacyDag.operators), 1)
        self.assertEqual(len(parsedLegacyDag.operators[0].ports), 2)
        self.assertEqual(len(parsedLegacyDag.operators[0].scatter_ports), 0)
        self.assertEqual(len(parsedLegacyDag.operators[0].gather_ports), 0)
        self.assertEqual(len(parsedLegacyDag.scatter_gather_bindings), 0)
        self.assertEqual(len(parsedLegacyDag.link_groups), 0)
        self.assertEqual(len(parsedLegacyDag.scatter_gather_group_bindings), 0)



def _reservedNumbers(messageClass) -> set[int]:
    messageProto = descriptor_pb2.DescriptorProto()
    messageClass.DESCRIPTOR.CopyToProto(messageProto)
    return {number for reservedRange in messageProto.reserved_range for number in range(reservedRange.start, reservedRange.end)}


def _reservedNames(messageClass) -> set[str]:
    messageProto = descriptor_pb2.DescriptorProto()
    messageClass.DESCRIPTOR.CopyToProto(messageProto)
    return set(messageProto.reserved_name)


class DagProtoCallContractNumberTests(unittest.TestCase):
    """Dataflow model §2 and §7.1; the cross-operator calls plan's wire-number table."""

    def test_portDirectionHasCallAndService(self):
        direction = dag_pb2.Port.Direction
        self.assertEqual(direction.Value("CALL"), 5)
        self.assertEqual(direction.Value("SERVICE"), 6)
        self.assertEqual(dag_pb2.Port.CALL, 5)
        self.assertEqual(dag_pb2.Port.SERVICE, 6)

    def test_portCarriesResponsePayloadType(self):
        field = dag_pb2.Port.DESCRIPTOR.fields_by_name["response_payload_type"]
        self.assertEqual(field.number, 4)
        self.assertEqual(field.message_type.full_name, "lumecode.lumeflow.runtime.v1.OpNetPayloadType")

    def test_linkTypeHasCall(self):
        self.assertEqual(dag_pb2.Link.LinkType.Value("CALL"), 6)

    def test_linkCarriesRepeatedEgressEndpoints(self):
        field = dag_pb2.Link.DESCRIPTOR.fields_by_name["egress_endpoints"]
        self.assertEqual(field.number, 13)
        self.assertEqual(field.label, field.LABEL_REPEATED)
        self.assertEqual(field.message_type.full_name, "lumecode.lumeflow.runtime.v1.EndpointRef")

    def test_linkReservesTheSingularEgressFields(self):
        fields = dag_pb2.Link.DESCRIPTOR.fields_by_name
        for name in ("egress_operator", "egress_port", "egress_endpoint"):
            self.assertNotIn(name, fields)
        for number in (2, 3, 8):
            self.assertNotIn(number, dag_pb2.Link.DESCRIPTOR.fields_by_number)
        self.assertLessEqual({2, 3, 8}, _reservedNumbers(dag_pb2.Link))
        self.assertLessEqual({"egress_operator", "egress_port", "egress_endpoint"}, _reservedNames(dag_pb2.Link))

    def test_linkWithSeveralProducersRoundTrips(self):
        link = dag_pb2.Link(name="call-edge", link_type=dag_pb2.Link.CALL)
        link.egress_endpoints.add(port={"operator": "agent-a", "port": "tool"})
        link.egress_endpoints.add(port={"operator": "agent-b", "port": "tool"})
        link.ingress_endpoint.port.operator = "tool"
        link.ingress_endpoint.port.port = "svc"

        parsed = dag_pb2.Link()
        parsed.ParseFromString(link.SerializeToString())

        self.assertEqual(
            [(endpoint.port.operator, endpoint.port.port) for endpoint in parsed.egress_endpoints],
            [("agent-a", "tool"), ("agent-b", "tool")],
        )
        self.assertEqual(parsed.link_type, dag_pb2.Link.CALL)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
