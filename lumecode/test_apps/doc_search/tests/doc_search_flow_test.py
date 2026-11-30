"""The doc_search graph as Flow Server loads it, and the placeholders' helpers.

The cluster run is `doc_search_shape_test`; this one checks, without a cluster,
what the graph declares. The database-backed operators are `crawl_progress_test`'s.
"""

from __future__ import annotations

import logging
import unittest

from lumecode.test_apps.doc_search import doc_search_flow
from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import synthetic_site
from lumecode.test_apps.doc_search.chat_operator import toolResult
from lumecode.test_apps.doc_search.search_tool_operator import cannedHits
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumesof.actgraph import PromiseErrorKind, PromiseFailedError, dag_pb2

_IMAGES = {
    name: f"registry.example/doc-search-{name}@sha256:{index:064x}"
    for index, name in enumerate(doc_search_flow.OPERATORS, start=1)
}
_INDEX_ID = "0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0"


class DocSearchGraphTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dag = doc_search_flow.buildDag(images=_IMAGES, initArgs={doc_search_flow.FETCH: {"fetch_ms": "25"}})

    def test_flowServerAcceptsTheGraphAsASyncJobWithLoops(self) -> None:
        self.assertEqual(self.dag.graph_type, dag_pb2.GraphType.SYNC)
        self.assertTrue(self.dag.allow_loops)
        loaded = FlowGraph(dag=self.dag)
        self.assertTrue(loaded.getAllowLoops())
        self.assertTrue(loaded.validate(allowLoop=True))
        self.assertEqual(self.dag.dag_ingress.operator, doc_search_flow.CHAT)
        self.assertEqual(self.dag.dag_egress.operator, doc_search_flow.CHAT)

    def test_chatCallsEachToolOverItsOwnCallEdge(self) -> None:
        callLinks = {
            (link.egress_endpoints[0].port.operator, link.egress_endpoints[0].port.port,
             link.ingress_endpoint.port.operator, link.ingress_endpoint.port.port)
            for link in self.dag.links
            if link.link_type == dag_pb2.Link.LinkType.CALL
        }
        self.assertEqual(callLinks, set(doc_search_flow.CALL_EDGES))
        chat = next(operator for operator in self.dag.operators if operator.name == doc_search_flow.CHAT)
        callPorts = {port.name: port for port in chat.ports if port.direction == dag_pb2.Port.Direction.CALL}
        self.assertEqual(sorted(callPorts), ["index", "search", "status"])
        self.assertEqual(callPorts["index"].payload_type.type_url.rsplit("/", 1)[-1], "lumecode.apps.doc_search.IndexRequest")
        self.assertEqual(
            callPorts["index"].response_payload_type.type_url.rsplit("/", 1)[-1],
            "lumecode.apps.doc_search.IndexResponse",
        )

    def test_theCrawlLinksFormTheDesignsLoop(self) -> None:
        regular = {
            (endpoint.port.operator, endpoint.port.port, link.ingress_endpoint.port.operator, link.ingress_endpoint.port.port)
            for link in self.dag.links
            if link.link_type == dag_pb2.Link.LinkType.REGULAR
            for endpoint in link.egress_endpoints
        }
        self.assertEqual(regular, set(doc_search_flow.LINKS))

    def test_eachOperatorRunsItsDesignReplicaCount(self) -> None:
        replicas = {
            operator.name: (operator.instance_policy.num_min_instances, operator.instance_policy.num_max_instances)
            for operator in self.dag.operators
        }
        self.assertEqual(
            replicas,
            {
                "chat": (2, 2),
                "index-tool": (1, 1),
                "status-tool": (2, 2),
                "search-tool": (2, 2),
                "frontier": (1, 1),
                "fetch": (4, 4),
                "extract": (2, 2),
                "embed": (2, 2),
            },
        )

    def test_initArgsAndImagesReachTheirOperators(self) -> None:
        byName = {operator.name: operator for operator in self.dag.operators}
        self.assertEqual(dict(byName["fetch"].init_args), {"fetch_ms": "25"})
        self.assertEqual(dict(byName["embed"].init_args), {})
        for name, image in _IMAGES.items():
            self.assertEqual(byName[name].image_url, image)

    def test_aMissingImageOrAnUnknownOperatorIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "no image for operators"):
            doc_search_flow.buildDag(images={doc_search_flow.CHAT: _IMAGES[doc_search_flow.CHAT]})
        with self.assertRaisesRegex(ValueError, "unknown operators"):
            doc_search_flow.buildDag(images=_IMAGES, initArgs={"crawler": {"fetch_ms": "1"}})


class SearchToolTest(unittest.TestCase):
    def test_cannedHitsNameTheIndexAndTheQuery(self) -> None:
        hits = cannedHits(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="retries", top_k=2))
        self.assertEqual([hit.url for hit in hits], [synthetic_site.pageUrl(1), synthetic_site.pageUrl(2)])
        self.assertIn(_INDEX_ID, hits[0].text)
        self.assertIn("'retries'", hits[0].text)
        self.assertEqual(len(cannedHits(doc_search_pb2.SearchRequest(query="q"))), 3)


class ChatToolResultTest(unittest.TestCase):
    def test_anApplicationFailureBecomesAnErrorResult(self) -> None:
        result = toolResult("index", PromiseFailedError("max_depth 3 is outside 0..2", kind=PromiseErrorKind.APPLICATION))
        self.assertEqual(result.port, "index")
        self.assertIn("max_depth 3 is outside 0..2", result.error)

    def test_otherFailuresFailTheRequest(self) -> None:
        for kind in (PromiseErrorKind.DEADLOCK, PromiseErrorKind.CANCELLED, PromiseErrorKind.DROPPED):
            with self.subTest(kind=kind):
                with self.assertRaises(PromiseFailedError):
                    toolResult("status", PromiseFailedError("aborted", kind=kind))

    def test_responsesFillTheirOutcome(self) -> None:
        self.assertEqual(
            toolResult("index", doc_search_pb2.IndexResponse(index_id=_INDEX_ID)).index.index_id,
            _INDEX_ID,
        )
        self.assertEqual(toolResult("status", doc_search_pb2.StatusResponse(calls_handled=4)).status.calls_handled, 4)
        with self.assertRaises(TypeError):
            toolResult("search", doc_search_pb2.IndexResponse())


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
