"""The committed stress DAG is the one the builder renders, Flow Server's checks accept it, and
its answers are checkable."""

from __future__ import annotations

import base64
import collections
import json
import logging
import os
import tempfile
import unittest

from google.protobuf import json_format

from lumecode.test_apps.stress_graph import stress_flow
from lumecode.test_apps.stress_graph.stress_tool import main as stressToolMain
from lumecode.test_apps.stress_graph.stress_tool import renderDagJson
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.dag_kv_stores import validateDagKvStores
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2

_DAG_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "stress_25x4.dag.json")


def _loadCommittedDag() -> tuple[str, dag_pb2.Dag]:
    """The committed file, parsed as `lumectl jobs submit --dag-file` parses it."""
    with open(_DAG_PATH, encoding="utf-8") as handle:
        text = handle.read()
    dag = dag_pb2.Dag()
    json_format.Parse(text, dag)
    return text, dag


def _endpointKey(ref: dag_pb2.EndpointRef) -> tuple[str, str]:
    return ref.port.operator, ref.port.port


class StressDagTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)
        cls.text, cls.dag = _loadCommittedDag()
        cls.operators = {operator.name: operator for operator in cls.dag.operators}

    def test_committedDagIsTheBuildersOutput(self) -> None:
        sorterImage = self.operators[stress_flow.ROOT_SORTER].image_url
        verifierImage = self.operators[stress_flow.VERIFIER].image_url
        self.assertEqual(self.text, renderDagJson(sorterImage=sorterImage, verifierImage=verifierImage))

    def test_flowServerSubmitChecksAcceptTheDag(self) -> None:
        # What SubmitJob runs on a submitted DAG, in its order.
        validateDagKvStores(dag=self.dag)
        loaded = FlowGraph(dag=self.dag)
        self.assertFalse(loaded.validate(allowLoop=loaded.getAllowLoops()))
        # SubmitJob's job-type rule: a synchronous job has exactly one
        # SYNC_INJECTOR and one SYNC_RETRIEVER and no ASYNC_INJECTOR.
        linkTypes = collections.Counter(spec.linkType for spec in loaded.iterLinkSpecs())
        self.assertEqual(1, linkTypes["SYNC_INJECTOR"])
        self.assertEqual(1, linkTypes["SYNC_RETRIEVER"])
        self.assertEqual(0, linkTypes["ASYNC_INJECTOR"])
        self.assertEqual(dag_pb2.GraphType.SYNC, self.dag.graph_type)

    def test_twentyFiveOperatorsOfFourInstancesOnTheKitImages(self) -> None:
        self.assertEqual(25, len(self.dag.operators))
        self.assertEqual(25, len(self.operators))
        for operator in self.dag.operators:
            self.assertEqual(4, operator.instance_policy.num_min_instances, operator.name)
            self.assertEqual(4, operator.instance_policy.num_max_instances, operator.name)
            self.assertIn("@sha256:", operator.image_url, operator.name)
        self.assertEqual(100, sum(operator.instance_policy.num_max_instances for operator in self.dag.operators))
        images = {operator.image_url for operator in self.dag.operators}
        self.assertEqual(2, len(images))
        self.assertTrue(
            all("even_odd_sync_sorter_operator_image" in self.operators[name].image_url for name in stress_flow.sorterNames())
        )
        self.assertIn("even_odd_sync_verifier_operator_image", self.operators[stress_flow.VERIFIER].image_url)

    def test_everyPortIsOnExactlyOneLink(self) -> None:
        uses: collections.Counter[tuple[str, str]] = collections.Counter()
        for link in self.dag.links:
            for endpoint in link.egress_endpoints:
                uses[_endpointKey(endpoint)] += 1
            if link.HasField("ingress_endpoint"):
                uses[_endpointKey(link.ingress_endpoint)] += 1
                self.assertEqual(
                    (link.ingress_operator, link.ingress_port), _endpointKey(link.ingress_endpoint), link.name
                )
        declared = {(operator.name, port.name) for operator in self.dag.operators for port in operator.ports}
        self.assertEqual(declared, set(uses))
        self.assertEqual({1}, set(uses.values()))

    def test_everyNumberReachesTheVerifierOnItsParityThroughEveryOperator(self) -> None:
        """Walk each number through the links as the sorters route it."""
        consumerByProducer = {}
        for link in self.dag.links:
            for endpoint in link.egress_endpoints:
                consumerByProducer[_endpointKey(endpoint)] = (link.ingress_operator, link.ingress_port)
        (request,) = [link for link in self.dag.links if link.link_type == dag_pb2.Link.SYNC_INJECTOR]
        visited: set[str] = set()
        for number in range(1, 101):
            operatorName, port = request.ingress_operator, request.ingress_port
            path = []
            while operatorName != stress_flow.VERIFIER:
                self.assertEqual("input", port)
                path.append(operatorName)
                operatorName, port = consumerByProducer[(operatorName, "even_out" if number % 2 == 0 else "odd_out")]
            path.append(operatorName)
            visited.update(path)
            self.assertEqual("even_in" if number % 2 == 0 else "odd_in", port, number)
            self.assertEqual(14, len(path), path)
        self.assertEqual(set(self.operators), visited)


class CheckRepliesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.payloadsPath = os.path.join(self.directory.name, "payloads.jsonl")
        self.resultsPath = os.path.join(self.directory.name, "results.jsonl")
        # As the smoke kit's even_odd_1000.jsonl: payload_base64 only.
        with open(self.payloadsPath, "w", encoding="utf-8") as handle:
            for number in (1, 2, 3, 4, 5):
                payload = even_odd_operator_pb2.NumberMessage(number=number).SerializeToString()
                handle.write(json.dumps({"payload_base64": base64.b64encode(payload).decode("ascii")}) + "\n")

    def _writeResults(self, records: list[dict]) -> None:
        with open(self.resultsPath, "w", encoding="utf-8") as handle:
            for record in records:
                handle.write(json.dumps(record) + "\n")

    @staticmethod
    def _reply(line: int, number: int, verdict: str) -> dict:
        reply = even_odd_operator_pb2.VerdictMessage(number=number, verdict=verdict).SerializeToString()
        return {"latency_ms": 10, "line": line, "reply_base64": base64.b64encode(reply).decode("ascii")}

    def test_everyLineAnsweredRightPasses(self) -> None:
        self._writeResults([self._reply(line, line, "pass") for line in (3, 1, 2, 5, 4)])
        self.assertEqual(
            (5, 5, []), stress_flow.checkReplies(payloadsPath=self.payloadsPath, resultsPath=self.resultsPath)
        )
        self.assertEqual(0, stressToolMain(["check", "--payloads", self.payloadsPath, "--results", self.resultsPath]))

    def test_wrongMissingFailedAndDuplicateAnswersFail(self) -> None:
        self._writeResults(
            [
                self._reply(1, 1, "pass"),
                self._reply(2, 2, "fail"),
                self._reply(3, 4, "pass"),
                {"error": {"code": "dependency.outcome_unknown"}, "latency_ms": 60000, "line": 4},
                self._reply(1, 1, "pass"),
            ]
        )
        checked, correct, failures = stress_flow.checkReplies(
            payloadsPath=self.payloadsPath, resultsPath=self.resultsPath
        )
        self.assertEqual((5, 1), (checked, correct))
        self.assertEqual(
            [
                "line 2: expected number=2 verdict='pass', got number=2 verdict='fail'",
                "line 3: expected number=3 verdict='pass', got number=4 verdict='pass'",
                'line 4: {"code": "dependency.outcome_unknown"}',
                "line 1: answered twice",
                "line 5: no answer",
            ],
            failures,
        )
        self.assertEqual(1, stressToolMain(["check", "--payloads", self.payloadsPath, "--results", self.resultsPath]))


if __name__ == "__main__":
    unittest.main()
