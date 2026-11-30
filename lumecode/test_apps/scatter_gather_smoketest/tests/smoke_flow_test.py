from __future__ import annotations

import unittest

from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import SmokeCase
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildDeterministicCases
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildExpectedResultForCase
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import deserializeRequest
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import deserializeResponse
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import expectedProductForCase
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import serializeRequest
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import serializeResponse
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import verifyResponsePayload
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2


class SmokeFlowTests(unittest.TestCase):
    def test_buildSyncDagMaterializesScatterGatherTopology(self) -> None:
        dag = buildSyncDag(
            entrypointImage="registry/entrypoint@sha256:111",
            lcmImage="registry/lcm@sha256:222",
            gcdImage="registry/gcd@sha256:333",
            productImage="registry/product@sha256:444",
        )

        self.assertEqual(dag.graph_type, dag_pb2.SYNC)
        self.assertEqual(dag.dag_ingress.operator, "entrypoint")
        self.assertEqual(dag.dag_ingress.port, "input")
        self.assertEqual(dag.dag_egress.operator, "product-calculator")
        self.assertEqual(dag.dag_egress.port, "output")

        self.assertEqual(len(dag.scatter_gather_bindings), 1)
        binding = dag.scatter_gather_bindings[0]
        self.assertEqual(binding.scatter_port.operator, "entrypoint")
        self.assertEqual(binding.scatter_port.port, "fanout")
        self.assertEqual(binding.gather_port.operator, "product-calculator")
        self.assertEqual(binding.gather_port.port, "inputs")

        linkByName = {link.name: link for link in dag.links}
        self.assertIn("scatter-to-lcm", linkByName)
        self.assertIn("scatter-to-gcd", linkByName)
        self.assertIn("gatherer-root", linkByName)
        self.assertIn("gatherer-root/lcm", linkByName)
        self.assertIn("gatherer-root/gcd", linkByName)
        self.assertEqual(linkByName["gatherer-root"].link_type, dag_pb2.Link.REGULAR)
        self.assertEqual(linkByName["gatherer-root/lcm"].link_type, dag_pb2.Link.GATHERER_SUBLINK)
        self.assertEqual(linkByName["gatherer-root/gcd"].link_type, dag_pb2.Link.GATHERER_SUBLINK)

    def test_buildDeterministicCasesStableAcrossCalls(self) -> None:
        first = buildDeterministicCases(caseCount=6)
        second = buildDeterministicCases(caseCount=6)
        self.assertEqual(first, second)
        self.assertEqual(len(first), 6)

    def test_expectedProductForCaseUsesLcmGcdIdentity(self) -> None:
        case = SmokeCase(m=12, n=18)
        self.assertEqual(expectedProductForCase(case=case), 216)

    def test_requestSerializationRoundTrip(self) -> None:
        case = SmokeCase(m=21, n=6)
        payload = serializeRequest(case=case)
        self.assertEqual(deserializeRequest(payload=payload), case)

    def test_responseSerializationRoundTrip(self) -> None:
        response = buildExpectedResultForCase(case=SmokeCase(m=12, n=18))
        payload = serializeResponse(response=response)
        decoded = deserializeResponse(payload=payload)
        self.assertEqual(decoded, response)

    def test_verifyResponsePayloadDetectsMismatch(self) -> None:
        case = SmokeCase(m=12, n=18)
        wrong = buildExpectedResultForCase(case=SmokeCase(m=6, n=9))
        ok, reason = verifyResponsePayload(case=case, payload=serializeResponse(response=wrong))
        self.assertFalse(ok)
        self.assertIn("response mismatch", reason)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
