"""Tests for graph workload-identity precedence (identity design §8 step 1).

Everything here is real: real `dag_pb2` messages, the real principal parser
from `//lumecode/iam/service_identity_tokens:contract`, and the real resolver.
Nothing is stubbed, because the whole behaviour under test is which of three
real strings wins and whether the real grammar accepts it.
"""

import logging
import unittest

from lumecode.iam.service_identity_tokens.contract import (
    NamespaceKind,
    ServicePrincipal,
    parseServicePrincipal,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.identity_resolution import (
    InvalidWorkloadIdentityAnnotation,
    resolveOperatorIdentities,
    resolvedIdentitySet,
    validateDagWorkloadIdentities,
)

_ORG_DOMAIN = "3f2504e0-4f89-11d3-9a0c-0305e82c3301-workloads.lumesof.dev"
_DEFAULT_IDENTITY = f"service:cluster-default@{_ORG_DOMAIN}"
_GRAPH_IDENTITY = f"service:graph-wide@{_ORG_DOMAIN}"
_OPERATOR_IDENTITY = f"service:operator-specific@{_ORG_DOMAIN}"
_OTHER_OPERATOR_IDENTITY = f"service:other-operator@{_ORG_DOMAIN}"
_MALFORMED = "not-a-service-principal"


def _dag(*, graphIdentity: str = "", operators: tuple[tuple[str, str], ...]) -> dag_pb2.Dag:
    """Build a `Dag` with `operators` as (name, workload_identity) pairs."""
    dag = dag_pb2.Dag(name="identity-dag")
    dag.graph_type = dag_pb2.GraphType.ASYNC
    if graphIdentity:
        dag.default_workload_identity = graphIdentity
    for name, identity in operators:
        operator = dag.operators.add()
        operator.name = name
        operator.image_url = f"gcr.io/lumesof/{name}@sha256:abc123"
        if identity:
            operator.workload_identity = identity
    return dag


class ResolveOperatorIdentitiesTests(unittest.TestCase):
    def test_operatorAnnotationOnlyWinsOverDefault(self):
        dag = _dag(operators=(("alpha", _OPERATOR_IDENTITY),))

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        self.assertEqual(
            resolution, {"alpha": parseServicePrincipal(_OPERATOR_IDENTITY)}
        )

    def test_graphAnnotationOnlyAppliesToEveryOperator(self):
        dag = _dag(
            graphIdentity=_GRAPH_IDENTITY,
            operators=(("alpha", ""), ("beta", "")),
        )

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        graphPrincipal = parseServicePrincipal(_GRAPH_IDENTITY)
        self.assertEqual(resolution, {"alpha": graphPrincipal, "beta": graphPrincipal})

    def test_operatorAnnotationOverridesGraphAnnotation(self):
        dag = _dag(
            graphIdentity=_GRAPH_IDENTITY,
            operators=(("alpha", _OPERATOR_IDENTITY),),
        )

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        self.assertEqual(
            resolution["alpha"], parseServicePrincipal(_OPERATOR_IDENTITY)
        )
        self.assertNotEqual(
            resolution["alpha"], parseServicePrincipal(_GRAPH_IDENTITY)
        )

    def test_noAnnotationResolvesToClusterDefault(self):
        dag = _dag(operators=(("alpha", ""), ("beta", "")))

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        defaultPrincipal = parseServicePrincipal(_DEFAULT_IDENTITY)
        self.assertEqual(
            resolution, {"alpha": defaultPrincipal, "beta": defaultPrincipal}
        )

    def test_operatorAnnotationOverridesGraphOnlyForItself(self):
        dag = _dag(
            graphIdentity=_GRAPH_IDENTITY,
            operators=(("alpha", _OPERATOR_IDENTITY), ("beta", "")),
        )

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        self.assertEqual(
            resolution,
            {
                "alpha": parseServicePrincipal(_OPERATOR_IDENTITY),
                "beta": parseServicePrincipal(_GRAPH_IDENTITY),
            },
        )

    def test_twoOperatorsResolveToDifferentIdentities(self):
        dag = _dag(
            operators=(
                ("alpha", _OPERATOR_IDENTITY),
                ("beta", _OTHER_OPERATOR_IDENTITY),
            )
        )

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        self.assertEqual(
            resolution,
            {
                "alpha": parseServicePrincipal(_OPERATOR_IDENTITY),
                "beta": parseServicePrincipal(_OTHER_OPERATOR_IDENTITY),
            },
        )

    def test_resolutionReturnsParsedPrincipals(self):
        dag = _dag(operators=(("alpha", _OPERATOR_IDENTITY),))

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        principal = resolution["alpha"]
        self.assertIsInstance(principal, ServicePrincipal)
        self.assertEqual(principal.name, "operator-specific")
        self.assertEqual(principal.domain, _ORG_DOMAIN)
        self.assertEqual(str(principal), _OPERATOR_IDENTITY)

    def test_malformedOperatorAnnotationNamesTheOperator(self):
        dag = _dag(operators=(("alpha", ""), ("beta", _MALFORMED)))

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        self.assertIn("beta", str(caught.exception))
        self.assertIn(_MALFORMED, str(caught.exception))
        self.assertEqual(caught.exception.value, _MALFORMED)

    def test_malformedGraphAnnotationNamesTheGraph(self):
        dag = _dag(graphIdentity=_MALFORMED, operators=(("alpha", ""),))

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        self.assertIn("graph", str(caught.exception))
        self.assertIn(_MALFORMED, str(caught.exception))
        self.assertEqual(caught.exception.subject, "graph")

    def test_malformedClusterDefaultRaisesEvenWhenNeverUsed(self):
        # Every operator is annotated, so a resolver that only parsed the
        # default lazily would sail past a cluster configured with garbage and
        # fail later, on the first job that omits an annotation.
        dag = _dag(
            operators=(
                ("alpha", _OPERATOR_IDENTITY),
                ("beta", _OTHER_OPERATOR_IDENTITY),
            )
        )

        with self.assertRaises(ValueError) as caught:
            resolveOperatorIdentities(dag, cluster_default=_MALFORMED)

        self.assertNotIsInstance(caught.exception, InvalidWorkloadIdentityAnnotation)
        self.assertIn(_MALFORMED, str(caught.exception))
        self.assertIn("cluster default", str(caught.exception))

    def test_emptyClusterDefaultRejected(self):
        dag = _dag(operators=(("alpha", ""),))

        with self.assertRaises(ValueError) as caught:
            resolveOperatorIdentities(dag, cluster_default="")

        self.assertNotIsInstance(caught.exception, InvalidWorkloadIdentityAnnotation)
        self.assertIn("cluster default", str(caught.exception))


class ResolvedIdentitySetTests(unittest.TestCase):
    def test_collapsesOperatorsSharingAnIdentity(self):
        dag = _dag(
            operators=(
                ("alpha", _OPERATOR_IDENTITY),
                ("beta", _OPERATOR_IDENTITY),
                ("gamma", ""),
            )
        )

        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)
        identities = resolvedIdentitySet(resolution)

        self.assertEqual(
            identities,
            frozenset(
                (
                    parseServicePrincipal(_OPERATOR_IDENTITY),
                    parseServicePrincipal(_DEFAULT_IDENTITY),
                )
            ),
        )
        self.assertEqual(len(resolution), 3)
        self.assertEqual(len(identities), 2)

    def test_emptyResolutionIsEmptySet(self):
        self.assertEqual(resolvedIdentitySet({}), frozenset())


class ValidateDagWorkloadIdentitiesTests(unittest.TestCase):
    def test_unannotatedDagIsValid(self):
        validateDagWorkloadIdentities(dag=_dag(operators=(("alpha", ""),)))

    def test_wellFormedAnnotationsAreValid(self):
        validateDagWorkloadIdentities(
            dag=_dag(
                graphIdentity=_GRAPH_IDENTITY,
                operators=(("alpha", _OPERATOR_IDENTITY), ("beta", "")),
            )
        )

    def test_malformedOperatorAnnotationIsRejected(self):
        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            validateDagWorkloadIdentities(dag=_dag(operators=(("alpha", _MALFORMED),)))

        self.assertIn("alpha", str(caught.exception))

    def test_malformedGraphAnnotationIsRejected(self):
        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            validateDagWorkloadIdentities(
                dag=_dag(graphIdentity=_MALFORMED, operators=(("alpha", ""),))
            )

        self.assertIn("graph", str(caught.exception))

    def test_annotationIsAValueErrorSoSubmitJobRejectsIt(self):
        # `SubmitJob` catches `ValueError` from graph loading and answers
        # INVALID_ARGUMENT; the subclass keeps that path working unchanged.
        with self.assertRaises(ValueError):
            validateDagWorkloadIdentities(dag=_dag(operators=(("alpha", _MALFORMED),)))


class WorkloadNamespaceAnnotationTests(unittest.TestCase):
    """The annotation grammar after the services -> workloads rename.

    Real parser, real resolver: the cases are whether the canonical
    `-workloads` spelling resolves as a WORKLOAD identity, and whether a
    principal the parser refuses is reported with the grammar the error now
    states.
    """

    _ORGANIZATION_ID = "3f2504e0-4f89-11d3-9a0c-0305e82c3301"

    def test_workloadsAnnotationResolvesAsAWorkloadIdentity(self):
        annotation = f"service:billing@{self._ORGANIZATION_ID}-workloads.lumesof.dev"
        dag = _dag(operators=(("alpha", annotation), ("beta", "")))

        validateDagWorkloadIdentities(dag=dag)
        resolution = resolveOperatorIdentities(dag, cluster_default=_DEFAULT_IDENTITY)

        principal = resolution["alpha"]
        self.assertEqual(str(principal), annotation)
        self.assertIs(principal.namespaceKind, NamespaceKind.WORKLOAD)
        self.assertEqual(str(principal.namespaceId), self._ORGANIZATION_ID)
        self.assertIs(resolution["beta"].namespaceKind, NamespaceKind.WORKLOAD)

    def test_connectionAnnotationIsRefusedWithTheWorkloadGrammar(self):
        # A connection namespace holds only its `impersonator`; any other name
        # under `-connection` does not parse, and the refusal names the field
        # and the grammar by their post-rename spellings.
        annotation = f"service:billing@{self._ORGANIZATION_ID}-connection.lumesof.dev"
        dag = _dag(operators=(("alpha", annotation),))

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            validateDagWorkloadIdentities(dag=dag)

        self.assertEqual(
            str(caught.exception),
            f'Operator "alpha" workload_identity "{annotation}" is not a valid '
            f"service principal of the form "
            f"service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev",
        )

    def test_malformedClusterDefaultStatesTheWorkloadGrammar(self):
        with self.assertRaises(ValueError) as caught:
            resolveOperatorIdentities(
                _dag(operators=(("alpha", ""),)), cluster_default=_MALFORMED
            )

        self.assertEqual(
            str(caught.exception),
            f'cluster default workload identity "{_MALFORMED}" is not a valid '
            f"service principal of the form "
            f"service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev",
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
