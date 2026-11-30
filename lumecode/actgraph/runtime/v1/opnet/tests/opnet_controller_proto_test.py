import logging
import unittest

from lumecode.actgraph.runtime.v1.opnet import opnet_controller_pb2


class OpNetControllerProtoTest(unittest.TestCase):
    def test_createLinksRoundTripWithLinkGroupMetadata(self) -> None:
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id="cluster-a",
            usecase="OPERATORS",
            links=[
                opnet_controller_pb2.OpNetLinkCreateSpec(
                    controller_id="controller-a",
                    link_name="",
                    payload_type=b"payload-a",
                    queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
                    link_class=opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK,
                    parent_link_name="gather-root",
                    link_group="gatherer-group-a",
                    group_subport="left",
                    derive_link_name=True,
                )
            ],
            link_groups=[
                opnet_controller_pb2.OpNetLinkGroupSpec(
                    group_name="gatherer-group-a",
                    root_link_name="gather-root",
                    anchor_port_name="gather",
                    sublinks=[
                        opnet_controller_pb2.OpNetLinkGroupSublinkSpec(
                            subport="left",
                            link_name="gather-root/left",
                        )
                    ],
                )
            ],
            scatter_gather_group_bindings=[
                opnet_controller_pb2.OpNetScatterGatherLinkGroupBindingSpec(
                    scatterer_group="scatterer-group-a",
                    gatherer_group="gatherer-group-a",
                )
            ],
        )

        cloned = opnet_controller_pb2.OpNetCreateLinksRequest()
        cloned.ParseFromString(request.SerializeToString())

        self.assertEqual(cloned.links[0].link_class, opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK)
        self.assertEqual(cloned.links[0].parent_link_name, "gather-root")
        self.assertEqual(cloned.links[0].group_subport, "left")
        self.assertTrue(cloned.links[0].derive_link_name)
        self.assertEqual(cloned.link_groups[0].group_name, "gatherer-group-a")
        self.assertEqual(cloned.link_groups[0].sublinks[0].link_name, "gather-root/left")
        self.assertEqual(cloned.scatter_gather_group_bindings[0].scatterer_group, "scatterer-group-a")

    def test_connectionResponseRoundTripWithScatterGatherMetadata(self) -> None:
        response = opnet_controller_pb2.OpNetConnectionResponse(
            connections=[],
            link_groups=[
                opnet_controller_pb2.OpNetLinkGroupSpec(
                    group_name="scatterer-group-a",
                    root_link_name="scatter-root",
                    anchor_port_name="scatter",
                )
            ],
            scatter_gather_group_bindings=[
                opnet_controller_pb2.OpNetScatterGatherLinkGroupBindingSpec(
                    scatterer_group="scatterer-group-a",
                    gatherer_group="gatherer-group-a",
                )
            ],
            gatherer_subport_disallow_explicit_link_name=True,
        )

        cloned = opnet_controller_pb2.OpNetConnectionResponse()
        cloned.ParseFromString(response.SerializeToString())

        self.assertEqual(cloned.link_groups[0].group_name, "scatterer-group-a")
        self.assertEqual(cloned.scatter_gather_group_bindings[0].gatherer_group, "gatherer-group-a")
        self.assertTrue(cloned.gatherer_subport_disallow_explicit_link_name)

    def test_legacyCreateLinksRequestRemainsCompatible(self) -> None:
        legacy = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id="cluster-legacy",
            usecase="OPERATORS",
            links=[
                opnet_controller_pb2.OpNetLinkCreateSpec(
                    controller_id="controller-legacy",
                    link_name="legacy-link",
                    payload_type=b"payload-legacy",
                    queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
                )
            ],
        )

        cloned = opnet_controller_pb2.OpNetCreateLinksRequest()
        cloned.ParseFromString(legacy.SerializeToString())

        self.assertEqual(cloned.links[0].link_name, "legacy-link")
        self.assertEqual(cloned.links[0].link_class, opnet_controller_pb2.OPNET_LINK_CLASS_UNSPECIFIED)
        self.assertEqual(len(cloned.link_groups), 0)
        self.assertEqual(len(cloned.scatter_gather_group_bindings), 0)



class OpNetControllerNodeBindTokenNumberTest(unittest.TestCase):
    """Substrate design §16; the cross-operator calls plan's wire-number table."""

    def test_connectionRequestCarriesNodeBindToken(self) -> None:
        field = opnet_controller_pb2.OpNetConnectionRequest.DESCRIPTOR.fields_by_name["node_bind_token"]
        self.assertEqual(field.number, 5)
        self.assertEqual(field.type, field.TYPE_STRING)

    def test_everyNodeNamingControllerRequestCarriesNodeBindToken(self) -> None:
        # Substrate design §16: every controller RPC that names a node checks
        # its token; numbers fixed once released.
        for message in (
            opnet_controller_pb2.OpNetDeactivatePortRequest,
            opnet_controller_pb2.OpNetDeactivateAllRequest,
            opnet_controller_pb2.OpNetSendHeatbeatRequest,
        ):
            with self.subTest(message=message.DESCRIPTOR.name):
                field = message.DESCRIPTOR.fields_by_name["node_bind_token"]
                self.assertEqual(field.number, 3)
                self.assertEqual(field.type, field.TYPE_STRING)

    def test_createNodesResponseCarriesNodeBindTokens(self) -> None:
        field = opnet_controller_pb2.OpNetCreateNodesResponse.DESCRIPTOR.fields_by_name["node_bind_tokens"]
        self.assertEqual(field.number, 2)
        self.assertEqual(field.label, field.LABEL_REPEATED)
        self.assertEqual(field.message_type, opnet_controller_pb2.OpNetNodeBindToken.DESCRIPTOR)
        tokenFields = opnet_controller_pb2.OpNetNodeBindToken.DESCRIPTOR.fields_by_name
        self.assertEqual(tokenFields["node_id"].number, 1)
        self.assertEqual(tokenFields["node_bind_token"].number, 2)

    def test_managerServesGetNodeBindToken(self) -> None:
        service = opnet_controller_pb2.DESCRIPTOR.services_by_name["OpNetManagerService"]
        method = service.methods_by_name["GetNodeBindToken"]
        self.assertEqual(method.input_type, opnet_controller_pb2.OpNetGetNodeBindTokenRequest.DESCRIPTOR)
        self.assertEqual(method.output_type, opnet_controller_pb2.OpNetGetNodeBindTokenResponse.DESCRIPTOR)
        requestFields = opnet_controller_pb2.OpNetGetNodeBindTokenRequest.DESCRIPTOR.fields_by_name
        self.assertEqual(
            [(name, requestFields[name].number) for name in ("cluster_id", "usecase", "node_id")],
            [("cluster_id", 1), ("usecase", 2), ("node_id", 3)],
        )
        self.assertEqual(
            opnet_controller_pb2.OpNetGetNodeBindTokenResponse.DESCRIPTOR.fields_by_name["node_bind_token"].number,
            1,
        )



class OpNetControllerCallLinkNumberTest(unittest.TestCase):
    """Substrate design §15.1: the call link class and RegisterCallLinks."""

    def test_linkClassIncludesCall(self) -> None:
        self.assertEqual(opnet_controller_pb2.OpNetLinkClass.Value("OPNET_LINK_CLASS_CALL"), 3)

    def test_managerServesRegisterCallLinks(self) -> None:
        service = opnet_controller_pb2.DESCRIPTOR.services_by_name["OpNetManagerService"]
        method = service.methods_by_name["RegisterCallLinks"]
        self.assertEqual(method.input_type, opnet_controller_pb2.OpNetRegisterCallLinksRequest.DESCRIPTOR)
        self.assertEqual(method.output_type, opnet_controller_pb2.OpNetRegisterCallLinksResponse.DESCRIPTOR)
        requestFields = opnet_controller_pb2.OpNetRegisterCallLinksRequest.DESCRIPTOR.fields_by_name
        self.assertEqual(
            {name: field.number for name, field in requestFields.items()},
            {"cluster_id": 1, "usecase": 2, "controller_id": 3, "call_links": 4},
        )
        self.assertEqual(requestFields["call_links"].label, requestFields["call_links"].LABEL_REPEATED)
        self.assertEqual(
            requestFields["call_links"].message_type, opnet_controller_pb2.OpNetCallLinkRegistration.DESCRIPTOR
        )
        registrationFields = opnet_controller_pb2.OpNetCallLinkRegistration.DESCRIPTOR.fields_by_name
        self.assertEqual(
            {name: field.number for name, field in registrationFields.items()},
            {"link_name": 1, "callee_operator": 2, "service_port": 3, "caller_operators": 4},
        )
        self.assertEqual(registrationFields["caller_operators"].label, registrationFields["caller_operators"].LABEL_REPEATED)
        self.assertEqual(len(opnet_controller_pb2.OpNetRegisterCallLinksResponse.DESCRIPTOR.fields), 0)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
