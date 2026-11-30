import unittest

from lumecode.actgraph.runtime.v1.graph.internal_graph import _InternalFlowGraph
from lumecode.actgraph.runtime.v1.flow_server.identity_resolution import (
    InvalidWorkloadIdentityAnnotation,
)
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
    OperatorPortDescriptor,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2


class FlowGraphTests(unittest.TestCase):
    _CANONICAL_ANY_TYPE_PREFIX = "type.googleapis.com/"

    def test_singleOperatorNoLinks(self):
        g = _InternalFlowGraph()
        g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        self.assertFalse(g.validate())

    def test_entrypointCannotBeConsumer(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/example.Msg")
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L").addProducer(b, port="out", payload_type=pt).addConsumer(a, port="in", payload_type=pt)
        with self.assertRaises(ValueError):
            g.validate()

    def test_entrypointCanBeConsumerWhenAllowLoop(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/example.Msg")
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L1").addProducer(a, port="out", payload_type=pt).addConsumer(b, port="in", payload_type=pt)
        g.getLink(name="L2").addProducer(b, port="out", payload_type=pt).addConsumer(a, port="in", payload_type=pt)
        self.assertTrue(g.validate(allowLoop=True))

    def test_syncInjectorAllowsEntrypointAsConsumer(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        l = g.getLink(name="L").setLinkType(linkType="SYNC_INJECTOR")
        pt = g.protoPayload("google.apis/M")
        l.addConsumer(a, port="in", payload_type=pt)
        self.assertFalse(g.validate())

    def test_asyncInjectorAllowsEntrypointAsConsumer(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        l = g.getLink(name="L").setLinkType(linkType="ASYNC_INJECTOR")
        pt = g.protoPayload("google.apis/M")
        l.addConsumer(a, port="in", payload_type=pt)
        self.assertFalse(g.validate())

    def test_syncInjectorRejectsProducerAttachment(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        l = g.getLink(name="L").setLinkType(linkType="SYNC_INJECTOR")
        pt = g.protoPayload("google.apis/M")
        l.addProducer(a, port="out", payload_type=pt)
        l.addConsumer(a, port="in", payload_type=pt)
        with self.assertRaises(ValueError):
            g.validate()

    def test_asyncInjectorRejectsProducerAttachment(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        l = g.getLink(name="L").setLinkType(linkType="ASYNC_INJECTOR")
        pt = g.protoPayload("google.apis/M")
        l.addProducer(a, port="out", payload_type=pt)
        l.addConsumer(a, port="in", payload_type=pt)
        with self.assertRaises(ValueError):
            g.validate()

    def test_syncRetrieverAllowsProducerOnly(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/M")
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="in", payload_type=pt)
        g.getLink(name="L1").addProducer(a, port="out", payload_type=pt).addConsumer(b, port="in", payload_type=pt)
        g.getLink(name="L2").setLinkType(linkType="SYNC_RETRIEVER").addProducer(b, port="eg", payload_type=pt)
        self.assertFalse(g.validate())

    def test_syncRetrieverRejectsConsumerAttachment(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        l = g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR")
        pt = g.protoPayload("google.apis/M")
        l.addConsumer(a, port="in", payload_type=pt)
        dead = g.getLink(name="dead").setLinkType(linkType="SYNC_RETRIEVER")
        dead.addProducer(a, port="out", payload_type=pt)
        dead.addConsumer(a, port="dead-in", payload_type=pt)
        with self.assertRaises(ValueError):
            g.validate()

    def test_legacyLinkTypeStringsRejected(self):
        for stale in ("INJECTOR", "DEADEND"):
            with self.subTest(linkType=stale):
                g = _InternalFlowGraph()
                with self.assertRaises(ValueError):
                    g.getLink(name="L").setLinkType(linkType=stale)

    def test_linkRequiresAProducerAndExactlyOneConsumer(self):
        pt_url = "google.apis/M"
        # Only producer — need injector to make entrypoint derivable
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
            a, port="inject-in", payload_type=g.protoPayload(pt_url)
        )
        g.getLink(name="L1").addProducer(a, port="out", payload_type=g.protoPayload(pt_url))
        with self.assertRaises(ValueError):
            g.validate()

        # Only consumer
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
            a, port="inject-in", payload_type=g.protoPayload(pt_url)
        )
        g.getLink(name="L2").addConsumer(a, port="in", payload_type=g.protoPayload(pt_url))
        with self.assertRaises(ValueError):
            g.validate()

        # Multiple producers are allowed on a REGULAR link (dataflow model §2)
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = g.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        pt = g.protoPayload(pt_url)
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L-AB").addProducer(a, port="to-b", payload_type=pt).addConsumer(b, port="i", payload_type=pt)
        g.getLink(name="L3").addProducer(a, port="o", payload_type=pt).addProducer(b, port="o", payload_type=pt)
        g.getLink(name="L3").addConsumer(c, port="i", payload_type=pt)
        self.assertFalse(g.validate())

        # Multiple consumers
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = g.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        pt = g.protoPayload(pt_url)
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L4").addProducer(a, port="o", payload_type=pt)
        g.getLink(name="L4").addConsumer(b, port="i", payload_type=pt).addConsumer(c, port="i", payload_type=pt)
        with self.assertRaises(ValueError):
            g.validate()

    def test_mixedPayloadSchemasDisallowedEvenPointToPoint(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/M")
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L").addProducer(a, port="out", payload_type=g.protoPayload("google.apis/A"))
        g.getLink(name="L").addConsumer(b, port="in", payload_type=g.protoPayload("google.apis/B"))
        with self.assertRaises(ValueError):
            g.validate()

    def test_everyProducerPayloadMustEqualTheConsumers(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = g.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        pt = g.protoPayload("google.apis/M")
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L-AB").addProducer(a, port="to-b", payload_type=pt).addConsumer(b, port="i", payload_type=pt)
        g.getLink(name="L").addProducer(a, port="o", payload_type=g.protoPayload("google.apis/M"))
        g.getLink(name="L").addProducer(b, port="o", payload_type=g.protoPayload("google.apis/Other"))
        g.getLink(name="L").addConsumer(c, port="i", payload_type=g.protoPayload("google.apis/M"))
        with self.assertRaisesRegex(ValueError, 'producer "B.o" carries "type.googleapis.com/google.apis/Other"'):
            g.validate()

    def test_callPortsNeverAppearOnTopologyLinks(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/M")
        g.defineCallPort(operatorName="A", portName="ask", requestPayloadType=pt, responsePayloadType=pt)
        g.defineServicePort(operatorName="B", portName="serve", requestPayloadType=pt, responsePayloadType=pt)
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="call").setLinkType(linkType="CALL").addProducer(a, port="ask", payload_type=pt).addConsumer(
            b, port="serve", payload_type=pt
        )
        self.assertFalse(g.validate())

        g.getLink(name="L").addProducer(a, port="out", payload_type=pt).addConsumer(b, port="serve", payload_type=pt)
        with self.assertRaisesRegex(ValueError, 'attaches call port "B.serve"; CALL and SERVICE ports appear only on CALL links'):
            g.validate()

    def _callEdgeGraph(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/M")
        g.defineCallPort(operatorName="A", portName="ask", requestPayloadType=pt, responsePayloadType=pt)
        g.defineServicePort(operatorName="B", portName="serve", requestPayloadType=pt, responsePayloadType=pt)
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        return g, a, b, pt

    def test_servicePortWithNoCallEdgeIsRejected(self):
        g, a, b, pt = self._callEdgeGraph()
        g.defineServicePort(operatorName="A", portName="unused", requestPayloadType=pt, responsePayloadType=pt)
        g.getLink(name="call").setLinkType(linkType="CALL").addProducer(a, port="ask", payload_type=pt).addConsumer(
            b, port="serve", payload_type=pt
        )
        with self.assertRaisesRegex(ValueError, 'SERVICE port "A.unused" has no call edge'):
            g.validate()

    def test_servicePortConsumingItsCallEdgeIsAccepted(self):
        g, a, b, pt = self._callEdgeGraph()
        g.getLink(name="call").setLinkType(linkType="CALL").addProducer(a, port="ask", payload_type=pt).addConsumer(
            b, port="serve", payload_type=pt
        )
        self.assertFalse(g.validate())

    def test_callLinkInALinkGroupIsRejected(self):
        g, a, b, pt = self._callEdgeGraph()
        g.getLink(name="call").setLinkType(linkType="CALL").setLinkGroupName(linkGroupName="group-a").addProducer(
            a, port="ask", payload_type=pt
        ).addConsumer(b, port="serve", payload_type=pt)
        with self.assertRaisesRegex(ValueError, 'Link "call" with link_type CALL must not set parent_link, link_group'):
            g.validate()

    def test_callLinkWithNoProducerIsRejected(self):
        g, _, b, pt = self._callEdgeGraph()
        g.getLink(name="call").setLinkType(linkType="CALL").addConsumer(b, port="serve", payload_type=pt)
        with self.assertRaisesRegex(ValueError, "link_type CALL must have at least one CALL port producer"):
            g.validate()

    def test_callLinkConsumerPayloadMustBeTheServiceRequest(self):
        g, a, b, pt = self._callEdgeGraph()
        g.getLink(name="call").setLinkType(linkType="CALL").addProducer(a, port="ask", payload_type=pt).addConsumer(
            b, port="serve", payload_type=g.protoPayload("google.apis/Other")
        )
        with self.assertRaisesRegex(
            ValueError,
            'its consumer, SERVICE port "B.serve", is attached with "type.googleapis.com/google.apis/Other" '
            'but the port takes request "type.googleapis.com/google.apis/M"',
        ):
            g.validate()

    def test_callPortNameCannotBeReusedByAnotherKindOfPort(self):
        g = _InternalFlowGraph()
        g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        pt = g.protoPayload("google.apis/M")
        g.defineScatterPort(operatorName="A", portName="fanout", egressSubports={"left": pt})
        g.defineCallPort(operatorName="A", portName="ask", requestPayloadType=pt, responsePayloadType=pt)
        cases = (
            (
                lambda: g.defineCallPort(operatorName="A", portName="fanout", requestPayloadType=pt, responsePayloadType=pt),
                'CALL port "A.fanout" is already declared as a scatter port',
            ),
            (
                lambda: g.defineGatherPort(operatorName="A", portName="ask", ingressSubports={"left": pt}),
                'gather port "A.ask" is already declared as a call port',
            ),
            (
                lambda: g.defineServicePort(operatorName="A", portName="ask", requestPayloadType=pt, responsePayloadType=pt),
                'SERVICE port "A.ask" is already declared as a CALL port',
            ),
        )
        for define, message in cases:
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, message):
                    define()

    def test_validateCanonicalizesEquivalentProtoTypeUrls(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/M")
        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        producer_payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        consumer_payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="type.googleapis.com/lumecode.test.Message",
        )
        g.getLink(name="L").addProducer(a, port="out", payload_type=producer_payload)
        g.getLink(name="L").addConsumer(b, port="in", payload_type=consumer_payload)
        self.assertFalse(g.validate())

    def test_protoPayloadCanonicalizesSlashTypeUrl(self):
        g = _InternalFlowGraph()
        payload = g.protoPayload("custom.domain/lumecode.test.Message")
        self.assertEqual(
            payload.type_url,
            f"{self._CANONICAL_ANY_TYPE_PREFIX}custom.domain/lumecode.test.Message",
        )

    def test_unreachableOperator(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = g.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        d = g.createOperator(name="D", info={"url": "gcr.io/p/r/i:d"})
        pt = g.protoPayload("google.apis/M")

        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        # A -> B
        g.getLink(name="L1").addProducer(a, port="out", payload_type=pt).addConsumer(b, port="in", payload_type=pt)
        # D -> C (disconnected from A)
        g.getLink(name="L2").addProducer(d, port="out", payload_type=pt).addConsumer(c, port="in", payload_type=pt)

        with self.assertRaises(ValueError):
            g.validate()

    def test_cycleDisallowed(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = g.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        pt = g.protoPayload("google.apis/M")

        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L1").addProducer(a, port="o", payload_type=pt).addConsumer(b, port="i", payload_type=pt)
        g.getLink(name="L2").addProducer(b, port="o", payload_type=pt).addConsumer(c, port="i", payload_type=pt)
        g.getLink(name="L3").addProducer(c, port="o", payload_type=pt).addConsumer(a, port="i", payload_type=pt)

        with self.assertRaises(ValueError):
            g.validate()

    def test_cycleAllowedWhenFlagSet(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = g.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        pt = g.protoPayload("google.apis/M")

        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L1").addProducer(a, port="o", payload_type=pt).addConsumer(b, port="i1", payload_type=pt)
        g.getLink(name="L2").addProducer(b, port="o", payload_type=pt).addConsumer(c, port="i", payload_type=pt)
        g.getLink(name="L3").addProducer(c, port="o", payload_type=pt).addConsumer(b, port="i2", payload_type=pt)

        self.assertTrue(g.validate(allowLoop=True))

    def test_validMultiLinkDagPointToPoint(self):
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = g.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        d = g.createOperator(name="D", info={"url": "gcr.io/p/r/i:d"})
        pt = g.protoPayload("google.apis/M")

        g.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="inject-in", payload_type=pt)
        g.getLink(name="L1").addProducer(a, port="o1", payload_type=pt).addConsumer(b, port="i1", payload_type=pt)
        g.getLink(name="L2").addProducer(a, port="o2", payload_type=pt).addConsumer(c, port="i1", payload_type=pt)
        g.getLink(name="L3").addProducer(b, port="o1", payload_type=pt).addConsumer(d, port="i1", payload_type=pt)

        g.validate()

    def test_payloadHelpers(self):
        g = _InternalFlowGraph()
        ptp = g.protoPayload("google.apis/X")
        ptj = g.jsonPayload('{"type":"object"}')

        self.assertEqual(ptp.serialization_format, ptp.PROTO)
        self.assertEqual(ptp.type_url, f"{self._CANONICAL_ANY_TYPE_PREFIX}google.apis/X")

        self.assertEqual(ptj.serialization_format, ptj.JSON)
        self.assertEqual(ptj.type_url, '{"type":"object"}')

    def test_getOperatorIdempotentAndConsistency(self):
        g = _InternalFlowGraph()
        a1 = g.getOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        a2 = g.getOperator(name="A")  # fetch without info
        self.assertIs(a1, a2)

        # Supplying a conflicting url should error
        with self.assertRaises(ValueError):
            g.getOperator(name="A", info={"url": "gcr.io/DIFFERENT/url"})

    def test_createOperatorDuplicate(self):
        g = _InternalFlowGraph()
        g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        with self.assertRaises(ValueError):
            g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a-again"})

    def test_validateRequiresSingleInjectorLink(self):
        # No INJECTOR link → error
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        pt = g.protoPayload("google.apis/M")
        g.getLink(name="L").addProducer(a, port="o", payload_type=pt).addConsumer(a, port="i", payload_type=pt)
        with self.assertRaises(ValueError):
            g.validate()

        # Two INJECTOR links → error
        g = _InternalFlowGraph()
        a = g.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"})
        b = g.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        pt = g.protoPayload("google.apis/M")
        g.getLink(name="L1").setLinkType(linkType="SYNC_INJECTOR").addConsumer(a, port="in", payload_type=pt)
        g.getLink(name="L2").setLinkType(linkType="SYNC_INJECTOR").addConsumer(b, port="in", payload_type=pt)
        with self.assertRaises(ValueError):
            g.validate()

    def _buildScatterGatherGraph(
        self,
        *,
        scatterSubports: tuple[str, ...] = ("left", "right"),
        gatherSubports: tuple[str, ...] = ("left", "right"),
        bind: bool = True,
    ) -> tuple[_InternalFlowGraph, object, object, opnet_types_pb2.OpNetPayloadType]:
        g = _InternalFlowGraph()
        scatterer = g.createOperator(name="Scatterer", info={"url": "gcr.io/p/r/i:scatterer"})
        gatherer = g.createOperator(name="Gatherer", info={"url": "gcr.io/p/r/i:gatherer"})
        payload = g.protoPayload("lumecode.test.ScatterGatherMessage")
        g.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            scatterer,
            port="in",
            payload_type=payload,
        )
        g.defineScatterPort(
            operatorName="Scatterer",
            portName="fanout",
            egressSubports={name: payload for name in scatterSubports},
        )
        g.defineGatherPort(
            operatorName="Gatherer",
            portName="fanin",
            ingressSubports={name: payload for name in gatherSubports},
        )
        if bind:
            g.defineScatterGatherBinding(
                scatterOperatorName="Scatterer",
                scatterPortName="fanout",
                gatherOperatorName="Gatherer",
                gatherPortName="fanin",
            )
        return g, scatterer, gatherer, payload

    def test_scatterGatherVerifierAcceptsValidGraph(self):
        g, scatterer, gatherer, payload = self._buildScatterGatherGraph()
        g.getLink(name="left").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        g.getLink(name="right").addProducer(
            scatterer,
            port="fanout/right",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/right",
            payload_type=payload,
        )
        self.assertFalse(g.validate())

    def test_scatterGatherVerifierRejectsUnpairedScatterPort(self):
        g, scatterer, gatherer, payload = self._buildScatterGatherGraph(bind=False)
        g.getLink(name="left").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        g.getLink(name="right").addProducer(
            scatterer,
            port="fanout/right",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/right",
            payload_type=payload,
        )
        with self.assertRaises(ValueError) as context:
            g.validate()
        self.assertIn("Unpaired scatter port", str(context.exception))

    def test_scatterGatherVerifierRejectsUnpairedGatherPort(self):
        g = _InternalFlowGraph()
        scatterer = g.createOperator(name="Scatterer", info={"url": "gcr.io/p/r/i:scatterer"})
        gatherer = g.createOperator(name="Gatherer", info={"url": "gcr.io/p/r/i:gatherer"})
        payload = g.protoPayload("lumecode.test.ScatterGatherMessage")
        g.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            scatterer,
            port="in",
            payload_type=payload,
        )
        g.defineGatherPort(
            operatorName="Gatherer",
            portName="fanin",
            ingressSubports={
                "left": payload,
            },
        )
        with self.assertRaises(ValueError) as context:
            g.validate()
        self.assertIn("Unpaired gather port", str(context.exception))

    def test_scatterGatherVerifierRejectsCardinalityMismatch(self):
        g, scatterer, gatherer, payload = self._buildScatterGatherGraph(
            scatterSubports=("left", "right"),
            gatherSubports=("left",),
        )
        g.getLink(name="left").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        with self.assertRaises(ValueError) as context:
            g.validate()
        self.assertIn("cardinality mismatch", str(context.exception))

    def test_scatterGatherVerifierRejectsSubportNameMismatch(self):
        g, scatterer, gatherer, payload = self._buildScatterGatherGraph(
            scatterSubports=("left", "right"),
            gatherSubports=("left", "other"),
        )
        g.getLink(name="left").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        with self.assertRaises(ValueError) as context:
            g.validate()
        self.assertIn("subport name mismatch", str(context.exception))

    def test_scatterGatherVerifierRejectsMissingSubportReachability(self):
        g, scatterer, gatherer, payload = self._buildScatterGatherGraph()
        g.getLink(name="left").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        with self.assertRaises(ValueError) as context:
            g.validate()
        self.assertIn("must be reachable from exactly one", str(context.exception))

    def test_scatterGatherVerifierRejectsDuplicateSubportReachability(self):
        g, scatterer, gatherer, payload = self._buildScatterGatherGraph()
        g.getLink(name="left-1").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        g.getLink(name="left-2").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        g.getLink(name="right").addProducer(
            scatterer,
            port="fanout/right",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/right",
            payload_type=payload,
        )
        with self.assertRaises(ValueError) as context:
            g.validate()
        self.assertIn("found 2 links", str(context.exception))


class LumeFlowDagSerializationTests(unittest.TestCase):
    def test_serializationOutputsDag(self):
        flow = FlowGraph(name="demo")
        a = flow.createOperator(
            name="A", info={"url": "gcr.io/p/r/i:a", "label": "producer"}, is_entrypoint=True
        )
        b = flow.createOperator(name="B", info={"url": "gcr.io/p/r/i:b", "label": "consumer"})
        pt = flow.protoPayload("google.apis/M")
        flow.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
            a, port="inject-in", payload_type=pt
        )
        flow.addProducer(link_name="L1", operator=a, port="out", payload_type=pt)
        flow.addConsumer(link_name="L1", operator=b, port="in", payload_type=pt)

        dag = flow.createDag()
        self.assertEqual(dag.name, "demo")
        self.assertEqual(len(dag.operators), 2)
        op_by_name = {op.name: op for op in dag.operators}
        self.assertEqual(op_by_name["A"].image_url, "gcr.io/p/r/i:a")
        self.assertEqual(len(dag.links), 2)
        link_by_name = {link.name: link for link in dag.links}
        self.assertEqual(link_by_name["L1"].link_type, dag_pb2.Link.REGULAR)
        self.assertEqual(link_by_name["L1"].egress_endpoints[0].port.operator, "A")
        self.assertEqual(link_by_name["L1"].ingress_operator, "B")
        self.assertEqual(link_by_name["L1"].payload_type.serialization_format, opnet_types_pb2.OpNetPayloadType.PROTO)
        self.assertEqual(link_by_name["L1"].payload_type.type_url, "type.googleapis.com/google.apis/M")
        # Ports should be nested under operators
        port_keys = {(op.name, p.name, p.direction) for op in dag.operators for p in op.ports}
        self.assertIn(("A", "out", dag_pb2.Port.EGRESS), port_keys)
        self.assertIn(("B", "in", dag_pb2.Port.INGRESS), port_keys)
        # INJECTOR link consumer port should be INGRESS (not INGRESS_BRIDGE on the proto)
        self.assertIn(("A", "inject-in", dag_pb2.Port.INGRESS), port_keys)
        # dag_ingress set from INJECTOR link
        self.assertEqual(dag.dag_ingress.operator, "A")
        self.assertEqual(dag.dag_ingress.port, "inject-in")

    def test_deserializationConstructsGraph(self):
        dag = dag_pb2.Dag()
        dag.name = "from-proto"
        dag.graph_type = dag_pb2.GraphType.SYNC
        pt = opnet_types_pb2.OpNetPayloadType()
        pt.serialization_format = opnet_types_pb2.OpNetPayloadType.JSON
        pt.type_url = '{"type":"object"}'

        op_a = dag.operators.add()
        op_a.name = "A"
        op_a.image_url = "gcr.io/p/r/i:a"
        port_a_inject = op_a.ports.add()
        port_a_inject.name = "inject-in"
        port_a_inject.direction = dag_pb2.Port.INGRESS
        port_a_inject.payload_type.CopyFrom(pt)
        port_a_out = op_a.ports.add()
        port_a_out.name = "out"
        port_a_out.direction = dag_pb2.Port.EGRESS
        port_a_out.payload_type.CopyFrom(pt)

        op_b = dag.operators.add()
        op_b.name = "B"
        op_b.image_url = "gcr.io/p/r/i:b"
        port_b_in = op_b.ports.add()
        port_b_in.name = "in"
        port_b_in.direction = dag_pb2.Port.INGRESS
        port_b_in.payload_type.CopyFrom(pt)
        port_b_out = op_b.ports.add()
        port_b_out.name = "dead-out"
        port_b_out.direction = dag_pb2.Port.EGRESS
        port_b_out.payload_type.CopyFrom(pt)

        inj_link = dag.links.add()
        inj_link.name = "inj"
        inj_link.link_type = dag_pb2.Link.SYNC_INJECTOR
        inj_link.ingress_operator = "A"
        inj_link.ingress_port = "inject-in"
        inj_link.payload_type.CopyFrom(pt)

        reg_link = dag.links.add()
        reg_link.name = "L1"
        reg_link.egress_endpoints.add(port={"operator": "A", "port": "out"})
        reg_link.ingress_operator = "B"
        reg_link.ingress_port = "in"
        reg_link.payload_type.CopyFrom(pt)

        dead_link = dag.links.add()
        dead_link.name = "dead"
        dead_link.link_type = dag_pb2.Link.SYNC_RETRIEVER
        dead_link.egress_endpoints.add(port={"operator": "B", "port": "dead-out"})
        dead_link.payload_type.CopyFrom(pt)

        dag.dag_ingress.operator = "A"
        dag.dag_ingress.port = "inject-in"
        dag.dag_egress.operator = "B"
        dag.dag_egress.port = "dead-out"

        flow = FlowGraph(dag=dag)
        recreated = flow.createDag()
        self.assertEqual(recreated.name, "from-proto")
        op_by_name = {op.name: op for op in recreated.operators}
        self.assertEqual(op_by_name["A"].image_url, "gcr.io/p/r/i:a")
        self.assertEqual(recreated.dag_ingress.operator, "A")
        self.assertEqual(recreated.dag_ingress.port, "inject-in")
        self.assertEqual(recreated.dag_egress.operator, "B")
        self.assertEqual(recreated.dag_egress.port, "dead-out")

    @staticmethod
    def _buildProducerCountDag() -> dag_pb2.Dag:
        """A from-proto SYNC DAG: inject -> A, A.out -> B.in on L1, B.dead-out retrieved."""

        dag = dag_pb2.Dag(name="producer-count", graph_type=dag_pb2.GraphType.SYNC)
        pt = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO, type_url="google.apis/M"
        )
        dag.operators.add(
            name="A",
            image_url="gcr.io/p/r/i:a",
            ports=[
                dag_pb2.Port(name="inject-in", direction=dag_pb2.Port.INGRESS, payload_type=pt),
                dag_pb2.Port(name="out", direction=dag_pb2.Port.EGRESS, payload_type=pt),
            ],
        )
        dag.operators.add(
            name="B",
            image_url="gcr.io/p/r/i:b",
            ports=[
                dag_pb2.Port(name="in", direction=dag_pb2.Port.INGRESS, payload_type=pt),
                dag_pb2.Port(name="dead-out", direction=dag_pb2.Port.EGRESS, payload_type=pt),
            ],
        )
        dag.links.add(
            name="inj",
            link_type=dag_pb2.Link.SYNC_INJECTOR,
            ingress_operator="A",
            ingress_port="inject-in",
            payload_type=pt,
        )
        regular = dag.links.add(
            name="L1", link_type=dag_pb2.Link.REGULAR, ingress_operator="B", ingress_port="in", payload_type=pt
        )
        regular.egress_endpoints.add(port={"operator": "A", "port": "out"})
        retriever = dag.links.add(name="dead", link_type=dag_pb2.Link.SYNC_RETRIEVER, payload_type=pt)
        retriever.egress_endpoints.add(port={"operator": "B", "port": "dead-out"})
        dag.dag_ingress.operator = "A"
        dag.dag_ingress.port = "inject-in"
        dag.dag_egress.operator = "B"
        dag.dag_egress.port = "dead-out"
        return dag

    def test_deserializationAcceptsTheProducerCountDag(self):
        recreated = FlowGraph(dag=self._buildProducerCountDag()).createDag()

        self.assertEqual({link.name for link in recreated.links}, {"inj", "L1", "dead"})

    def test_deserializationKeepsEveryProducerOfALink(self):
        dag = self._buildProducerCountDag()
        (regular,) = [link for link in dag.links if link.name == "L1"]
        regular.egress_endpoints.add(port={"operator": "B", "port": "dead-out"})

        loaded = FlowGraph(dag=dag)
        specs = {spec.name: spec for spec in loaded.iterLinkSpecs()}
        self.assertEqual(specs["L1"].egressEndpoints, (("A", "out"), ("B", "dead-out")))

    def test_deserializationRejectsAnInjectorWithAProducerEntry(self):
        for producerEntry in ({"port": {"operator": "B", "port": "dead-out"}}, {}):
            with self.subTest(producerEntry=producerEntry):
                dag = self._buildProducerCountDag()
                (injector,) = [link for link in dag.links if link.name == "inj"]
                injector.egress_endpoints.add(**producerEntry)

                with self.assertRaisesRegex(ValueError, r'Link "inj" with link_type SYNC_INJECTOR must not have a producer\.'):
                    FlowGraph(dag=dag)

    def test_deserializationDefaultsUnspecifiedLinkTypeToRegular(self):
        dag = dag_pb2.Dag()
        dag.name = "from-unspecified"
        dag.graph_type = dag_pb2.GraphType.SYNC
        pt = opnet_types_pb2.OpNetPayloadType()
        pt.serialization_format = opnet_types_pb2.OpNetPayloadType.PROTO
        pt.type_url = "google.apis/M"

        op_a = dag.operators.add()
        op_a.name = "A"
        op_a.image_url = "gcr.io/p/r/i:a"
        port_a_inject = op_a.ports.add()
        port_a_inject.name = "inject-in"
        port_a_inject.direction = dag_pb2.Port.INGRESS
        port_a_inject.payload_type.CopyFrom(pt)
        port_a_out = op_a.ports.add()
        port_a_out.name = "out"
        port_a_out.direction = dag_pb2.Port.EGRESS
        port_a_out.payload_type.CopyFrom(pt)

        op_b = dag.operators.add()
        op_b.name = "B"
        op_b.image_url = "gcr.io/p/r/i:b"
        port_b_in = op_b.ports.add()
        port_b_in.name = "in"
        port_b_in.direction = dag_pb2.Port.INGRESS
        port_b_in.payload_type.CopyFrom(pt)
        port_b_out = op_b.ports.add()
        port_b_out.name = "dead-out"
        port_b_out.direction = dag_pb2.Port.EGRESS
        port_b_out.payload_type.CopyFrom(pt)

        inj = dag.links.add()
        inj.name = "inject"
        inj.link_type = dag_pb2.Link.SYNC_INJECTOR
        inj.ingress_operator = "A"
        inj.ingress_port = "inject-in"
        inj.payload_type.CopyFrom(pt)

        link = dag.links.add()
        link.name = "L1"
        link.egress_endpoints.add(port={"operator": "A", "port": "out"})
        link.ingress_operator = "B"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(pt)
        self.assertEqual(link.link_type, dag_pb2.Link.LINK_TYPE_UNSPECIFIED)

        dead = dag.links.add()
        dead.name = "dead"
        dead.link_type = dag_pb2.Link.SYNC_RETRIEVER
        dead.egress_endpoints.add(port={"operator": "B", "port": "dead-out"})
        dead.payload_type.CopyFrom(pt)

        dag.dag_ingress.operator = "A"
        dag.dag_ingress.port = "inject-in"
        dag.dag_egress.operator = "B"
        dag.dag_egress.port = "dead-out"

        recreated = FlowGraph(dag=dag).createDag()
        by_name = {lnk.name: lnk for lnk in recreated.links}
        self.assertEqual(by_name["L1"].link_type, dag_pb2.Link.REGULAR)

    def test_roundtripWithSyncInjectorAndSyncRetriever(self):
        flow = FlowGraph(name="roundtrip-special-links")
        entry = flow.createOperator(name="Entry", info={"url": "gcr.io/p/r/i:entry"}, is_entrypoint=True)
        middle = flow.createOperator(name="Middle", info={"url": "gcr.io/p/r/i:middle"})
        pt = flow.protoPayload("google.apis/M")

        flow.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
            entry, port="inject-in", payload_type=pt
        )
        flow.getLink(name="regular").setLinkType(linkType="REGULAR").addProducer(
            entry, port="out", payload_type=pt
        ).addConsumer(middle, port="in", payload_type=pt)
        flow.getLink(name="dead").setLinkType(linkType="SYNC_RETRIEVER").addProducer(
            middle, port="dead-out", payload_type=pt
        )

        dag = flow.createDag()
        by_name = {link.name: link for link in dag.links}
        self.assertEqual(by_name["inject"].link_type, dag_pb2.Link.SYNC_INJECTOR)
        self.assertFalse(by_name["inject"].egress_endpoints)
        self.assertEqual(by_name["dead"].link_type, dag_pb2.Link.SYNC_RETRIEVER)
        self.assertFalse(by_name["dead"].ingress_operator)
        self.assertEqual(dag.dag_ingress.operator, "Entry")
        self.assertEqual(dag.dag_ingress.port, "inject-in")
        self.assertEqual(dag.dag_egress.operator, "Middle")
        self.assertEqual(dag.dag_egress.port, "dead-out")

        rebuilt = FlowGraph(dag=dag)
        dag_roundtrip = rebuilt.createDag()
        self.assertEqual(dag, dag_roundtrip)

    def test_roundtripWithAsyncInjector(self):
        flow = FlowGraph(name="roundtrip-async-inject")
        entry = flow.createOperator(name="Entry", info={"url": "gcr.io/p/r/i:entry"}, is_entrypoint=True)
        middle = flow.createOperator(name="Middle", info={"url": "gcr.io/p/r/i:middle"})
        pt = flow.protoPayload("google.apis/M")

        flow.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            entry, port="inject-in", payload_type=pt
        )
        flow.getLink(name="regular").setLinkType(linkType="REGULAR").addProducer(
            entry, port="out", payload_type=pt
        ).addConsumer(middle, port="in", payload_type=pt)

        dag = flow.createDag()
        by_name = {link.name: link for link in dag.links}
        self.assertEqual(by_name["inject"].link_type, dag_pb2.Link.ASYNC_INJECTOR)
        self.assertFalse(by_name["inject"].egress_endpoints)
        self.assertEqual(dag.dag_ingress.operator, "Entry")
        self.assertEqual(dag.dag_ingress.port, "inject-in")

        rebuilt = FlowGraph(dag=dag)
        dag_roundtrip = rebuilt.createDag()
        self.assertEqual(dag, dag_roundtrip)

    def test_roundtrip(self):
        flow = FlowGraph(name="roundtrip")
        a = flow.createOperator(name="A", info={"url": "gcr.io/p/r/i:a"}, is_entrypoint=True)
        b = flow.createOperator(name="B", info={"url": "gcr.io/p/r/i:b"})
        c = flow.createOperator(name="C", info={"url": "gcr.io/p/r/i:c"})
        pt = flow.protoPayload("google.apis/M")
        # Use ASYNC_INJECTOR so no SYNC_RETRIEVER is required for a valid roundtrip.
        flow.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            a, port="inject-in", payload_type=pt
        )
        flow.addProducer(link_name="L1", operator=a, port="o1", payload_type=pt)
        flow.addConsumer(link_name="L1", operator=b, port="i1", payload_type=pt)
        flow.addProducer(link_name="L2", operator=b, port="o2", payload_type=pt)
        flow.addConsumer(link_name="L2", operator=c, port="i2", payload_type=pt)

        dag = flow.createDag()
        rebuilt = FlowGraph(dag=dag)
        dag_roundtrip = rebuilt.createDag()
        self.assertEqual(dag, dag_roundtrip)

    def test_roundtripPreservesInstancePolicy(self):
        pt = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="type.googleapis.com/example.Msg",
        )
        dag = dag_pb2.Dag()
        dag.name = "policy-roundtrip"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        op = dag.operators.add()
        op.name = "entry"
        op.image_url = "image://entry"
        op.instance_policy.num_min_instances = 3
        op.instance_policy.num_max_instances = 3
        port = op.ports.add()
        port.name = "in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(pt)
        link = dag.links.add()
        link.name = "inject"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(pt)
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"

        recreated = FlowGraph(dag=dag).createDag()
        op_by_name = {op.name: op for op in recreated.operators}
        self.assertEqual(op_by_name["entry"].instance_policy.num_min_instances, 3)
        self.assertEqual(op_by_name["entry"].instance_policy.num_max_instances, 3)

    def test_deserializationDefaultsMissingPolicyToOne(self):
        pt = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="type.googleapis.com/example.Msg",
        )
        dag = dag_pb2.Dag()
        dag.name = "policy-default"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        op = dag.operators.add()
        op.name = "entry"
        op.image_url = "image://entry"
        port = op.ports.add()
        port.name = "in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(pt)
        link = dag.links.add()
        link.name = "inject"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(pt)
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"

        recreated = FlowGraph(dag=dag).createDag()
        op_by_name = {op.name: op for op in recreated.operators}
        self.assertEqual(op_by_name["entry"].instance_policy.num_min_instances, 1)
        self.assertEqual(op_by_name["entry"].instance_policy.num_max_instances, 1)

    def test_deserializationRejectsMismatchedInstancePolicy(self):
        dag = dag_pb2.Dag()
        dag.name = "policy-mismatch"
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        operator.instance_policy.num_min_instances = 1
        operator.instance_policy.num_max_instances = 2

        with self.assertRaises(ValueError):
            FlowGraph(dag=dag)


class FlowGraphNewApiTests(unittest.TestCase):
    """Tests for the new _InternalFlowGraph / FlowGraph API methods added in the FlowGraph API PR."""

    def _buildSyncFlow(self) -> FlowGraph:
        """Return a valid SYNC flow: A -[SYNC_INJECTOR]-> B -[REGULAR]-> C -[SYNC_RETRIEVER]."""
        flow = FlowGraph(name="sync-flow")
        a = flow.createOperator(name="A", info={"url": "gcr.io/p/r:a"})
        b = flow.createOperator(name="B", info={"url": "gcr.io/p/r:b"})
        c = flow.createOperator(name="C", info={"url": "gcr.io/p/r:c"})
        pt = flow.protoPayload("example.Msg")
        flow.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
            a, port="in", payload_type=pt
        )
        flow.getLink(name="L1").addProducer(a, port="out", payload_type=pt).addConsumer(
            b, port="in", payload_type=pt
        )
        flow.getLink(name="L2").addProducer(b, port="out", payload_type=pt).addConsumer(
            c, port="in", payload_type=pt
        )
        flow.getLink(name="egress").setLinkType(linkType="SYNC_RETRIEVER").addProducer(
            c, port="out", payload_type=pt
        )
        return flow

    def _buildAsyncFlow(self) -> FlowGraph:
        """Return a valid ASYNC flow: A -[ASYNC_INJECTOR]-> B -[REGULAR]-> C."""
        flow = FlowGraph(name="async-flow")
        a = flow.createOperator(name="A", info={"url": "gcr.io/p/r:a"})
        b = flow.createOperator(name="B", info={"url": "gcr.io/p/r:b"})
        c = flow.createOperator(name="C", info={"url": "gcr.io/p/r:c"})
        pt = flow.protoPayload("example.Msg")
        flow.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            a, port="in", payload_type=pt
        )
        flow.getLink(name="L1").addProducer(a, port="out", payload_type=pt).addConsumer(
            b, port="in", payload_type=pt
        )
        flow.getLink(name="L2").addProducer(b, port="out", payload_type=pt).addConsumer(
            c, port="in", payload_type=pt
        )
        return flow

    def test_getGraphTypeSyncFlow(self):
        flow = self._buildSyncFlow()
        self.assertEqual(flow.getGraphType(), "SYNC")

    def test_getGraphTypeAsyncFlow(self):
        flow = self._buildAsyncFlow()
        self.assertEqual(flow.getGraphType(), "ASYNC")

    def test_getGraphTypeUnknownWhenNoInjector(self):
        flow = FlowGraph(name="no-injector")
        a = flow.createOperator(name="A", info={"url": "gcr.io/p/r:a"})
        b = flow.createOperator(name="B", info={"url": "gcr.io/p/r:b"})
        pt = flow.protoPayload("example.Msg")
        flow.getLink(name="L").addProducer(a, port="out", payload_type=pt).addConsumer(
            b, port="in", payload_type=pt
        )
        self.assertEqual(flow.getGraphType(), "UNKNOWN")

    def test_getDagIngressDerivedFromInjectorLink(self):
        flow = self._buildSyncFlow()
        ingress = flow.getDagIngress()
        self.assertEqual(ingress, ("A", "in"))

    def test_getDagIngressNoneWhenNoInjector(self):
        flow = FlowGraph(name="no-injector")
        self.assertIsNone(flow.getDagIngress())

    def test_getDagEgressDerivedFromRetrieverLink(self):
        flow = self._buildSyncFlow()
        egress = flow.getDagEgress()
        self.assertEqual(egress, ("C", "out"))

    def test_getDagEgressNoneWhenNoRetriever(self):
        flow = self._buildAsyncFlow()
        self.assertIsNone(flow.getDagEgress())

    def test_setAndGetAllowLoops(self):
        flow = FlowGraph(name="flow")
        self.assertFalse(flow.getAllowLoops())
        flow.setAllowLoops(True)
        self.assertTrue(flow.getAllowLoops())
        flow.setAllowLoops(False)
        self.assertFalse(flow.getAllowLoops())

    def test_createDagWritesGraphTypeAndAllowLoops(self):
        flow = self._buildSyncFlow()
        flow.setAllowLoops(False)
        dag = flow.createDag()
        self.assertEqual(dag.graph_type, dag_pb2.GraphType.SYNC)
        self.assertFalse(dag.allow_loops)

    def test_createDagWritesAsyncGraphType(self):
        flow = self._buildAsyncFlow()
        dag = flow.createDag()
        self.assertEqual(dag.graph_type, dag_pb2.GraphType.ASYNC)

    def test_createDagWritesAllowLoopsTrue(self):
        flow = FlowGraph(name="loop-flow")
        a = flow.createOperator(name="A", info={"url": "gcr.io/p/r:a"})
        b = flow.createOperator(name="B", info={"url": "gcr.io/p/r:b"})
        pt = flow.protoPayload("example.Msg")
        flow.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
            a, port="in", payload_type=pt
        )
        flow.getLink(name="L1").addProducer(a, port="out", payload_type=pt).addConsumer(
            b, port="in", payload_type=pt
        )
        flow.getLink(name="back").addProducer(b, port="out", payload_type=pt).addConsumer(
            a, port="back-in", payload_type=pt
        )
        flow.getLink(name="egress").setLinkType(linkType="SYNC_RETRIEVER").addProducer(
            b, port="egress-out", payload_type=pt
        )
        flow.setAllowLoops(True)
        dag = flow.createDag()
        self.assertTrue(dag.allow_loops)

    def test_iterOperatorSpecs(self):
        flow = self._buildAsyncFlow()
        specs = {s.name: s for s in flow.iterOperatorSpecs()}
        self.assertIn("A", specs)
        self.assertEqual(specs["A"].imageUrl, "gcr.io/p/r:a")
        self.assertEqual(specs["A"].instancePolicyMin, 1)
        self.assertEqual(specs["A"].instancePolicyMax, 1)

    def test_createOperatorFromImageDescriptor(self):
        flow = FlowGraph(name="from-image-descriptor")
        descriptor = OperatorImageDescriptor(
            imageUrl="gcr.io/lumesof/operator@sha256:1234567890abcdef",
            ports=(
                OperatorPortDescriptor(
                    name="ingress",
                    direction="ingress",
                    serializationFormat="PROTO",
                    typeUrl="type.googleapis.com/lumecode.test.Message",
                ),
            ),
        )
        operator = flow.createOperatorFromImageDescriptor(name="A", descriptor=descriptor)
        self.assertEqual(operator.info["url"], "gcr.io/lumesof/operator@sha256:1234567890abcdef")

    def test_createOperatorFromImageDescriptorRejectsInvalidType(self):
        flow = FlowGraph(name="from-image-descriptor-invalid")
        with self.assertRaises(TypeError):
            flow.createOperatorFromImageDescriptor(name="A", descriptor="bad")  # type: ignore[arg-type]

    def test_iterLinkSpecs(self):
        flow = self._buildAsyncFlow()
        specs = {s.name: s for s in flow.iterLinkSpecs()}
        self.assertIn("inject", specs)
        self.assertEqual(specs["inject"].linkType, "ASYNC_INJECTOR")
        self.assertEqual(specs["inject"].egressEndpoints, ())
        self.assertEqual(specs["inject"].ingressOperator, "A")
        self.assertIn("L1", specs)
        self.assertEqual(specs["L1"].linkType, "REGULAR")
        self.assertEqual(specs["L1"].egressEndpoints, (("A", "out"),))
        self.assertEqual(specs["L1"].ingressOperator, "B")

    def test_buildBfsLevels(self):
        flow = self._buildAsyncFlow()
        levels = flow.buildBfsLevels()
        # A is entrypoint (level 0), B at level 1, C at level 2
        self.assertEqual(levels[0], ["A"])
        self.assertEqual(levels[1], ["B"])
        self.assertEqual(levels[2], ["C"])

    def test_buildBfsLevelsRaisesWithNoInjector(self):
        flow = FlowGraph(name="no-injector")
        flow.createOperator(name="A", info={"url": "gcr.io/p/r:a"})
        with self.assertRaises(ValueError):
            flow.buildBfsLevels()

    def test_loadDagRejectsUnspecifiedGraphType(self):
        dag = dag_pb2.Dag()
        dag.name = "bad"
        op = dag.operators.add()
        op.name = "A"
        op.image_url = "gcr.io/p/r:a"
        # graph_type defaults to GRAPH_TYPE_UNSPECIFIED
        with self.assertRaises(ValueError) as ctx:
            FlowGraph(dag=dag)
        self.assertIn("graph_type", str(ctx.exception))

    def test_loadDagRejectsInconsistentGraphTypeSyncWithAsyncInjector(self):
        pt = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="type.googleapis.com/example.Msg",
        )
        dag = dag_pb2.Dag()
        dag.name = "mismatch"
        dag.graph_type = dag_pb2.GraphType.SYNC  # says SYNC
        op = dag.operators.add()
        op.name = "A"
        op.image_url = "gcr.io/p/r:a"
        port = op.ports.add()
        port.name = "in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(pt)
        link = dag.links.add()
        link.name = "inject"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR  # but uses ASYNC_INJECTOR
        link.ingress_operator = "A"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(pt)
        dag.dag_ingress.operator = "A"
        dag.dag_ingress.port = "in"
        with self.assertRaises(ValueError) as ctx:
            FlowGraph(dag=dag)
        self.assertIn("ASYNC", str(ctx.exception))

    def test_allowLoopsStoredInDagAndLoadedBack(self):
        flow = self._buildSyncFlow()
        flow.setAllowLoops(True)
        dag = flow.createDag()
        self.assertTrue(dag.allow_loops)
        # Loading back should restore allow_loops
        rebuilt = FlowGraph(dag=dag)
        self.assertTrue(rebuilt.getAllowLoops())

    def test_initArgsRoundTripsThroughLoadDag(self):
        flow = FlowGraph()
        pt = flow.protoPayload("type://example")
        entrypoint = flow.createOperator(
            name="entrypoint",
            info={"url": "gcr.io/p/r/i:entry"},
            init_args={"threshold": "5"},
        )
        sink = flow.createOperator(name="sink", info={"url": "gcr.io/p/r/i:sink"})
        flow.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            entrypoint, port="in", payload_type=pt
        )
        flow.getLink(name="link").addProducer(entrypoint, port="out", payload_type=pt).addConsumer(
            sink, port="in", payload_type=pt
        )
        dag = flow.createDag()
        entry_op = next(op for op in dag.operators if op.name == "entrypoint")
        self.assertEqual(dict(entry_op.init_args), {"threshold": "5"})

        reloaded = FlowGraph(dag=dag)
        reloaded_dag = reloaded.createDag()
        entry_op_reloaded = next(op for op in reloaded_dag.operators if op.name == "entrypoint")
        self.assertEqual(dict(entry_op_reloaded.init_args), {"threshold": "5"})
        sink_op_reloaded = next(op for op in reloaded_dag.operators if op.name == "sink")
        self.assertEqual(dict(sink_op_reloaded.init_args), {})

    def test_declaredKvStoresReachTheDagAndRoundTrip(self):
        # Dataflow model §6.1: an image's declared KV stores become the DAG
        # operator's kv_stores, which survive FlowGraph(dag=...).
        flow = FlowGraph()
        pt = flow.protoPayload("type://example")
        entrypoint = flow.createOperatorFromImageDescriptor(
            name="entrypoint",
            descriptor=OperatorImageDescriptor(
                imageUrl="gcr.io/lumesof/operator@sha256:1234567890abcdef",
                kvStores=("threads", "checkpoints"),
            ),
        )
        sink = flow.createOperator(name="sink", info={"url": "gcr.io/p/r/i:sink"})
        flow.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            entrypoint, port="in", payload_type=pt
        )
        flow.getLink(name="link").addProducer(entrypoint, port="out", payload_type=pt).addConsumer(
            sink, port="in", payload_type=pt
        )

        dag = flow.createDag()
        operatorsByName = {op.name: op for op in dag.operators}
        self.assertEqual(list(operatorsByName["entrypoint"].kv_stores), ["checkpoints", "threads"])
        self.assertEqual(list(operatorsByName["sink"].kv_stores), [])

        reloadedByName = {op.name: op for op in FlowGraph(dag=dag).createDag().operators}
        self.assertEqual(list(reloadedByName["entrypoint"].kv_stores), ["checkpoints", "threads"])
        self.assertEqual(list(reloadedByName["sink"].kv_stores), [])

    def test_getOperatorAcceptsInitArgsOnCreate(self):
        flow = FlowGraph()
        flow.getOperator(
            name="sorter",
            info={"url": "gcr.io/p/r/i:sorter"},
            init_args={"threshold": "5"},
        )
        self.assertEqual(flow._graph.getOperatorInitArgs("sorter"), {"threshold": "5"})

    def test_getOperatorAppliesInitArgsToExistingOperator(self):
        flow = FlowGraph()
        flow.createOperator(name="sorter", info={"url": "gcr.io/p/r/i:sorter"})
        self.assertIsNone(flow._graph.getOperatorInitArgs("sorter"))
        flow.getOperator(name="sorter", init_args={"threshold": "5"})
        self.assertEqual(flow._graph.getOperatorInitArgs("sorter"), {"threshold": "5"})

    def test_getOperatorInitArgsReachDagProto(self):
        flow = FlowGraph()
        pt = flow.protoPayload("type://example")
        entrypoint = flow.getOperator(
            name="entrypoint",
            info={"url": "gcr.io/p/r/i:entry"},
            init_args={"threshold": "5"},
        )
        sink = flow.createOperator(name="sink", info={"url": "gcr.io/p/r/i:sink"})
        flow.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            entrypoint, port="in", payload_type=pt
        )
        flow.getLink(name="link").addProducer(entrypoint, port="out", payload_type=pt).addConsumer(
            sink, port="in", payload_type=pt
        )
        dag = flow.createDag()
        entry_op = next(op for op in dag.operators if op.name == "entrypoint")
        self.assertEqual(dict(entry_op.init_args), {"threshold": "5"})

    def test_createOperatorRejectsNonStringInitArgValue(self):
        flow = FlowGraph()
        with self.assertRaises(ValueError) as ctx:
            flow.createOperator(
                name="sorter",
                info={"url": "gcr.io/p/r/i:sorter"},
                init_args={"threshold": 5},
            )
        message = str(ctx.exception)
        self.assertIn("sorter", message)
        self.assertIn("threshold", message)

    def test_createOperatorRejectsReservedInitArgKey(self):
        flow = FlowGraph()
        with self.assertRaises(ValueError) as ctx:
            flow.createOperator(
                name="sorter",
                info={"url": "gcr.io/p/r/i:sorter"},
                init_args={"sidecar-uri": "unix:///tmp/evil.sock"},
            )
        self.assertIn("reserved", str(ctx.exception))

    def test_getOperatorRejectsReservedInitArgKey(self):
        flow = FlowGraph()
        with self.assertRaises(ValueError):
            flow.getOperator(
                name="sorter",
                info={"url": "gcr.io/p/r/i:sorter"},
                init_args={"help": ""},
            )

    def test_createOperatorFromImageDescriptorRejectsReservedInitArgKey(self):
        flow = FlowGraph()
        with self.assertRaises(ValueError):
            flow.createOperatorFromImageDescriptor(
                name="sorter",
                descriptor=OperatorImageDescriptor(imageUrl="gcr.io/p/r/i@sha256:abc"),
                init_args={"--sidecar-uri": "unix:///tmp/evil.sock"},
            )


class FlowGraphScatterGatherTests(unittest.TestCase):
    def test_defineScatterGatherAndConnectSubportLinksSerializesDag(self):
        flow = FlowGraph(name="scatter-gather")
        scatterer = flow.createOperator(name="Scatterer", info={"url": "gcr.io/p/r:scatterer"})
        leftBridge = flow.createOperator(name="LeftBridge", info={"url": "gcr.io/p/r:router-left"})
        rightBridge = flow.createOperator(name="RightBridge", info={"url": "gcr.io/p/r:router-right"})
        gatherer = flow.createOperator(name="Gatherer", info={"url": "gcr.io/p/r:gatherer"})
        payload = flow.protoPayload("example.ScatterGatherMessage")

        flow.getLink(name="inject").setLinkType(linkType="ASYNC_INJECTOR").addConsumer(
            scatterer,
            port="in",
            payload_type=payload,
        )
        flow.defineScatterGather(
            scatterOperatorName="Scatterer",
            scatterPortName="fanout",
            scatterEgressSubports={
                "left": payload,
                "right": payload,
            },
            gatherOperatorName="Gatherer",
            gatherPortName="fanin",
            gatherIngressSubports={
                "left": payload,
                "right": payload,
            },
            scattererGroupName="scatterer-group",
            gathererGroupName="gatherer-group",
            gathererRootLinkName="gatherer-root",
        )
        flow.getLink(name="scatter-left").addProducer(
            scatterer,
            port="fanout/left",
            payload_type=payload,
        ).addConsumer(
            leftBridge,
            port="left_in",
            payload_type=payload,
        )
        flow.annotateLinkGroupMembership(
            linkName="scatter-left",
            linkGroupName="scatterer-group",
            groupSubportName="left",
        )
        flow.getLink(name="scatter-right").addProducer(
            scatterer,
            port="fanout/right",
            payload_type=payload,
        ).addConsumer(
            rightBridge,
            port="right_in",
            payload_type=payload,
        )
        flow.annotateLinkGroupMembership(
            linkName="scatter-right",
            linkGroupName="scatterer-group",
            groupSubportName="right",
        )
        flow.getLink(name="gatherer-root/left").addProducer(
            leftBridge,
            port="left_out",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/left",
            payload_type=payload,
        )
        flow.annotateLinkGroupMembership(
            linkName="gatherer-root/left",
            linkGroupName="gatherer-group",
            groupSubportName="left",
            parentLinkName="gatherer-root",
            linkType="GATHERER_SUBLINK",
        )
        flow.getLink(name="gatherer-root/right").addProducer(
            rightBridge,
            port="right_out",
            payload_type=payload,
        ).addConsumer(
            gatherer,
            port="fanin/right",
            payload_type=payload,
        )
        flow.annotateLinkGroupMembership(
            linkName="gatherer-root/right",
            linkGroupName="gatherer-group",
            groupSubportName="right",
            parentLinkName="gatherer-root",
            linkType="GATHERER_SUBLINK",
        )

        dag = flow.createDag()
        operators = {operator.name: operator for operator in dag.operators}
        self.assertEqual(operators["Scatterer"].scatter_ports[0].name, "fanout")
        self.assertEqual(
            [subport.name for subport in operators["Scatterer"].scatter_ports[0].egress_subports],
            ["left", "right"],
        )
        self.assertEqual(operators["Gatherer"].gather_ports[0].name, "fanin")
        self.assertEqual(
            [subport.name for subport in operators["Gatherer"].gather_ports[0].ingress_subports],
            ["left", "right"],
        )

        self.assertEqual(len(dag.scatter_gather_bindings), 1)
        self.assertEqual(dag.scatter_gather_bindings[0].scatter_port.operator, "Scatterer")
        self.assertEqual(dag.scatter_gather_bindings[0].scatter_port.port, "fanout")
        self.assertEqual(dag.scatter_gather_bindings[0].gather_port.operator, "Gatherer")
        self.assertEqual(dag.scatter_gather_bindings[0].gather_port.port, "fanin")
        self.assertEqual(len(dag.link_groups), 2)
        self.assertEqual(len(dag.scatter_gather_group_bindings), 1)
        self.assertEqual(dag.scatter_gather_group_bindings[0].scatterer_group, "scatterer-group")
        self.assertEqual(dag.scatter_gather_group_bindings[0].gatherer_group, "gatherer-group")

        links = {link.name: link for link in dag.links}
        self.assertEqual(
            "/".join(
                (links["scatter-left"].egress_endpoints[0].subport.port, links["scatter-left"].egress_endpoints[0].subport.subport)
            ),
            "fanout/left",
        )
        self.assertEqual(links["scatter-left"].ingress_port, "left_in")
        self.assertEqual(
            "/".join(
                (links["scatter-right"].egress_endpoints[0].subport.port, links["scatter-right"].egress_endpoints[0].subport.subport)
            ),
            "fanout/right",
        )
        self.assertEqual(links["scatter-right"].ingress_port, "right_in")
        self.assertEqual(links["gatherer-root/left"].link_type, dag_pb2.Link.GATHERER_SUBLINK)
        self.assertEqual(links["gatherer-root/right"].link_type, dag_pb2.Link.GATHERER_SUBLINK)

    def test_loadDagWithScatterGatherLinkGroupsRoundTrips(self):
        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="type.googleapis.com/example.ScatterGatherMessage",
        )
        dag = dag_pb2.Dag()
        dag.name = "scatter-gather-roundtrip"
        dag.graph_type = dag_pb2.GraphType.ASYNC

        scatterer = dag.operators.add()
        scatterer.name = "Scatterer"
        scatterer.image_url = "gcr.io/p/r:scatterer"
        scatterer_ingress = scatterer.ports.add()
        scatterer_ingress.name = "in"
        scatterer_ingress.direction = dag_pb2.Port.INGRESS
        scatterer_ingress.payload_type.CopyFrom(payload)
        scatter_port = scatterer.scatter_ports.add()
        scatter_port.name = "fanout"
        scatter_left = scatter_port.egress_subports.add()
        scatter_left.name = "left"
        scatter_left.payload_type.CopyFrom(payload)
        scatter_right = scatter_port.egress_subports.add()
        scatter_right.name = "right"
        scatter_right.payload_type.CopyFrom(payload)

        left_bridge = dag.operators.add()
        left_bridge.name = "LeftBridge"
        left_bridge.image_url = "gcr.io/p/r:router-left"
        left_bridge_in = left_bridge.ports.add()
        left_bridge_in.name = "left_in"
        left_bridge_in.direction = dag_pb2.Port.INGRESS
        left_bridge_in.payload_type.CopyFrom(payload)
        left_bridge_out = left_bridge.ports.add()
        left_bridge_out.name = "left_out"
        left_bridge_out.direction = dag_pb2.Port.EGRESS
        left_bridge_out.payload_type.CopyFrom(payload)

        right_bridge = dag.operators.add()
        right_bridge.name = "RightBridge"
        right_bridge.image_url = "gcr.io/p/r:router-right"
        right_bridge_in = right_bridge.ports.add()
        right_bridge_in.name = "right_in"
        right_bridge_in.direction = dag_pb2.Port.INGRESS
        right_bridge_in.payload_type.CopyFrom(payload)
        right_bridge_out = right_bridge.ports.add()
        right_bridge_out.name = "right_out"
        right_bridge_out.direction = dag_pb2.Port.EGRESS
        right_bridge_out.payload_type.CopyFrom(payload)

        gatherer = dag.operators.add()
        gatherer.name = "Gatherer"
        gatherer.image_url = "gcr.io/p/r:gatherer"
        gather_port = gatherer.gather_ports.add()
        gather_port.name = "fanin"
        gather_left = gather_port.ingress_subports.add()
        gather_left.name = "left"
        gather_left.payload_type.CopyFrom(payload)
        gather_right = gather_port.ingress_subports.add()
        gather_right.name = "right"
        gather_right.payload_type.CopyFrom(payload)

        inject = dag.links.add()
        inject.name = "inject"
        inject.link_type = dag_pb2.Link.ASYNC_INJECTOR
        inject.ingress_operator = "Scatterer"
        inject.ingress_port = "in"
        inject.payload_type.CopyFrom(payload)

        left_link = dag.links.add()
        left_link.name = "scatter-left"
        left_link.link_type = dag_pb2.Link.REGULAR
        left_link.egress_endpoints.add(port={"operator": "Scatterer", "port": "fanout/left"})
        left_link.ingress_operator = "LeftBridge"
        left_link.ingress_port = "left_in"
        left_link.link_group = "scatterer-group"
        left_link.group_subport = "left"
        left_link.payload_type.CopyFrom(payload)

        right_link = dag.links.add()
        right_link.name = "scatter-right"
        right_link.link_type = dag_pb2.Link.REGULAR
        right_link.egress_endpoints.add(port={"operator": "Scatterer", "port": "fanout/right"})
        right_link.ingress_operator = "RightBridge"
        right_link.ingress_port = "right_in"
        right_link.link_group = "scatterer-group"
        right_link.group_subport = "right"
        right_link.payload_type.CopyFrom(payload)

        gather_left_link = dag.links.add()
        gather_left_link.name = "gatherer-root/left"
        gather_left_link.link_type = dag_pb2.Link.GATHERER_SUBLINK
        gather_left_link.parent_link = "gatherer-root"
        gather_left_link.link_group = "gatherer-group"
        gather_left_link.group_subport = "left"
        gather_left_link.egress_endpoints.add(port={"operator": "LeftBridge", "port": "left_out"})
        gather_left_link.ingress_operator = "Gatherer"
        gather_left_link.ingress_port = "fanin/left"
        gather_left_link.payload_type.CopyFrom(payload)

        gather_right_link = dag.links.add()
        gather_right_link.name = "gatherer-root/right"
        gather_right_link.link_type = dag_pb2.Link.GATHERER_SUBLINK
        gather_right_link.parent_link = "gatherer-root"
        gather_right_link.link_group = "gatherer-group"
        gather_right_link.group_subport = "right"
        gather_right_link.egress_endpoints.add(port={"operator": "RightBridge", "port": "right_out"})
        gather_right_link.ingress_operator = "Gatherer"
        gather_right_link.ingress_port = "fanin/right"
        gather_right_link.payload_type.CopyFrom(payload)

        binding = dag.scatter_gather_bindings.add()
        binding.scatter_port.operator = "Scatterer"
        binding.scatter_port.port = "fanout"
        binding.gather_port.operator = "Gatherer"
        binding.gather_port.port = "fanin"

        scatterer_group = dag.link_groups.add()
        scatterer_group.name = "scatterer-group"
        scatterer_group.group_type = dag_pb2.LinkGroup.SCATTERER
        scatterer_group.anchor_port.operator = "Scatterer"
        scatterer_group.anchor_port.port = "fanout"
        scatterer_group.sublinks.add(subport="left", link_name="scatter-left")
        scatterer_group.sublinks.add(subport="right", link_name="scatter-right")

        gatherer_group = dag.link_groups.add()
        gatherer_group.name = "gatherer-group"
        gatherer_group.group_type = dag_pb2.LinkGroup.GATHERER
        gatherer_group.anchor_port.operator = "Gatherer"
        gatherer_group.anchor_port.port = "fanin"
        gatherer_group.root_link = "gatherer-root"
        gatherer_group.sublinks.add(subport="left", link_name="gatherer-root/left")
        gatherer_group.sublinks.add(subport="right", link_name="gatherer-root/right")

        group_binding = dag.scatter_gather_group_bindings.add()
        group_binding.scatterer_group = "scatterer-group"
        group_binding.gatherer_group = "gatherer-group"

        dag.dag_ingress.operator = "Scatterer"
        dag.dag_ingress.port = "in"

        recreated = FlowGraph(dag=dag).createDag()
        self.assertEqual(recreated.scatter_gather_bindings[0].scatter_port.operator, "Scatterer")
        self.assertEqual(recreated.scatter_gather_bindings[0].gather_port.operator, "Gatherer")
        self.assertEqual(
            sorted(link.name for link in recreated.links if link.link_type == dag_pb2.Link.GATHERER_SUBLINK),
            ["gatherer-root/left", "gatherer-root/right"],
        )


class FlowGraphWorkloadIdentityTests(unittest.TestCase):
    """Graph and operator `workload_identity` annotations (identity design §8).

    These drive the real `FlowGraph` against real `dag_pb2.Dag` messages and
    the real principal parser -- the same path `SubmitJob` takes when it builds
    a `FlowGraph` from `request.job_dag`, so a rejection here is a rejection
    there.
    """

    _ORG_DOMAIN = "3f2504e0-4f89-11d3-9a0c-0305e82c3301-workloads.lumesof.dev"
    _GRAPH_IDENTITY = f"service:graph-wide@{_ORG_DOMAIN}"
    _OPERATOR_IDENTITY = f"service:operator-specific@{_ORG_DOMAIN}"
    _MALFORMED = "not-a-service-principal"

    def _buildDag(self, *, graphIdentity: str = "", operatorIdentity: str = "") -> dag_pb2.Dag:
        """A minimal valid SYNC dag of two operators, optionally annotated."""
        dag = dag_pb2.Dag()
        dag.name = "identity-dag"
        dag.graph_type = dag_pb2.GraphType.SYNC
        if graphIdentity:
            dag.default_workload_identity = graphIdentity
        pt = opnet_types_pb2.OpNetPayloadType()
        pt.serialization_format = opnet_types_pb2.OpNetPayloadType.PROTO
        pt.type_url = "google.apis/M"

        op_a = dag.operators.add()
        op_a.name = "A"
        op_a.image_url = "gcr.io/p/r/i:a"
        if operatorIdentity:
            op_a.workload_identity = operatorIdentity
        port_a_inject = op_a.ports.add()
        port_a_inject.name = "inject-in"
        port_a_inject.direction = dag_pb2.Port.INGRESS
        port_a_inject.payload_type.CopyFrom(pt)
        port_a_out = op_a.ports.add()
        port_a_out.name = "out"
        port_a_out.direction = dag_pb2.Port.EGRESS
        port_a_out.payload_type.CopyFrom(pt)

        op_b = dag.operators.add()
        op_b.name = "B"
        op_b.image_url = "gcr.io/p/r/i:b"
        port_b_in = op_b.ports.add()
        port_b_in.name = "in"
        port_b_in.direction = dag_pb2.Port.INGRESS
        port_b_in.payload_type.CopyFrom(pt)
        port_b_out = op_b.ports.add()
        port_b_out.name = "dead-out"
        port_b_out.direction = dag_pb2.Port.EGRESS
        port_b_out.payload_type.CopyFrom(pt)

        inj_link = dag.links.add()
        inj_link.name = "inj"
        inj_link.link_type = dag_pb2.Link.SYNC_INJECTOR
        inj_link.ingress_operator = "A"
        inj_link.ingress_port = "inject-in"
        inj_link.payload_type.CopyFrom(pt)

        reg_link = dag.links.add()
        reg_link.name = "L1"
        reg_link.egress_endpoints.add(port={"operator": "A", "port": "out"})
        reg_link.ingress_operator = "B"
        reg_link.ingress_port = "in"
        reg_link.payload_type.CopyFrom(pt)

        dead_link = dag.links.add()
        dead_link.name = "dead"
        dead_link.link_type = dag_pb2.Link.SYNC_RETRIEVER
        dead_link.egress_endpoints.add(port={"operator": "B", "port": "dead-out"})
        dead_link.payload_type.CopyFrom(pt)

        dag.dag_ingress.operator = "A"
        dag.dag_ingress.port = "inject-in"
        dag.dag_egress.operator = "B"
        dag.dag_egress.port = "dead-out"
        return dag

    def test_unannotatedDagLoadsAndRoundTripsUnchanged(self):
        dag = self._buildDag()

        recreated = FlowGraph(dag=dag).createDag()

        self.assertEqual(recreated.default_workload_identity, "")
        self.assertEqual(
            [op.workload_identity for op in recreated.operators], ["", ""]
        )

    def test_wellFormedAnnotationsLoadAndRoundTrip(self):
        dag = self._buildDag(
            graphIdentity=self._GRAPH_IDENTITY,
            operatorIdentity=self._OPERATOR_IDENTITY,
        )

        flow = FlowGraph(dag=dag)
        recreated = flow.createDag()

        self.assertEqual(flow.getWorkloadIdentity(), self._GRAPH_IDENTITY)
        self.assertEqual(flow.getOperatorWorkloadIdentity("A"), self._OPERATOR_IDENTITY)
        self.assertIsNone(flow.getOperatorWorkloadIdentity("B"))
        self.assertEqual(recreated.default_workload_identity, self._GRAPH_IDENTITY)
        op_by_name = {op.name: op for op in recreated.operators}
        self.assertEqual(op_by_name["A"].workload_identity, self._OPERATOR_IDENTITY)
        self.assertEqual(op_by_name["B"].workload_identity, "")

    def test_malformedGraphAnnotationRejectedAtLoad(self):
        dag = self._buildDag(graphIdentity=self._MALFORMED)

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            FlowGraph(dag=dag)

        self.assertIn("graph", str(caught.exception))
        self.assertIn(self._MALFORMED, str(caught.exception))

    def test_malformedOperatorAnnotationRejectedAtLoadNamingTheOperator(self):
        dag = self._buildDag(operatorIdentity=self._MALFORMED)

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            FlowGraph(dag=dag)

        self.assertIn("A", str(caught.exception))
        self.assertIn(self._MALFORMED, str(caught.exception))

    def test_malformedAnnotationIsAValueErrorForSubmitJob(self):
        # `FlowServer.async_submitJob` catches `ValueError` out of
        # `FlowGraph(dag=...)` and answers INVALID_ARGUMENT before it writes
        # any job row; the annotation error must travel that same path.
        dag = self._buildDag(operatorIdentity=self._MALFORMED)

        with self.assertRaises(ValueError):
            FlowGraph(dag=dag)

    def test_setWorkloadIdentityRejectsMalformedValue(self):
        flow = FlowGraph()

        with self.assertRaises(InvalidWorkloadIdentityAnnotation):
            flow.setWorkloadIdentity(self._MALFORMED)

        self.assertIsNone(flow.getWorkloadIdentity())

    def test_setWorkloadIdentityAcceptsAndClears(self):
        flow = FlowGraph()

        flow.setWorkloadIdentity(self._GRAPH_IDENTITY)
        self.assertEqual(flow.getWorkloadIdentity(), self._GRAPH_IDENTITY)

        flow.setWorkloadIdentity(None)
        self.assertIsNone(flow.getWorkloadIdentity())

    def test_createOperatorCarriesWorkloadIdentity(self):
        flow = FlowGraph()

        flow.createOperator(
            name="A",
            info={"url": "gcr.io/p/r/i:a"},
            workload_identity=self._OPERATOR_IDENTITY,
        )

        self.assertEqual(
            flow.getOperatorWorkloadIdentity("A"), self._OPERATOR_IDENTITY
        )

    def test_operatorLookupDoesNotClearWorkloadIdentity(self):
        # `Graph._requireOperator` calls `getOperator(name=...)` with no
        # identity every time a link is wired. A `None` that meant "clear"
        # would silently drop the annotation of every operator that is ever
        # connected, which is all of them.
        flow = FlowGraph()
        flow.createOperator(
            name="A",
            info={"url": "gcr.io/p/r/i:a"},
            workload_identity=self._OPERATOR_IDENTITY,
        )

        flow.getOperator(name="A")

        self.assertEqual(
            flow.getOperatorWorkloadIdentity("A"), self._OPERATOR_IDENTITY
        )

    def test_createOperatorRejectsMalformedWorkloadIdentity(self):
        flow = FlowGraph()

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            flow.createOperator(
                name="A",
                info={"url": "gcr.io/p/r/i:a"},
                workload_identity=self._MALFORMED,
            )

        self.assertIn("A", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
