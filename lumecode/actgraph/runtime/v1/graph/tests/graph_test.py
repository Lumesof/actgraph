import unittest

from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.identity_resolution import (
    InvalidWorkloadIdentityAnnotation,
)
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumecode.actgraph.runtime.v1.graph.graph import Graph
from lumecode.actgraph.runtime.v1.graph.graph import GraphNotCompiledError
from lumecode.actgraph.runtime.v1.graph.graph import graph_type
from lumecode.actgraph.runtime.v1.graph.graph import materialize
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
    OperatorPortDescriptor,
)


@graph_type("sync")
class _ValidSyncGraph(Graph):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        return dag_pb2.Dag(name="sync-graph")


@graph_type("async")
class _ValidAsyncGraph(Graph):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        return dag_pb2.Dag(name="async-graph")


def _descriptor(*, imageUrl: str, ingress: tuple[str, ...], egress: tuple[str, ...]) -> OperatorImageDescriptor:
    ports: list[OperatorPortDescriptor] = []
    for name in ingress:
        ports.append(
            OperatorPortDescriptor(
                name=name,
                direction="ingress",
                serializationFormat="PROTO",
                typeUrl="lumecode.test.Payload",
            )
        )
    for name in egress:
        ports.append(
            OperatorPortDescriptor(
                name=name,
                direction="egress",
                serializationFormat="PROTO",
                typeUrl="lumecode.test.Payload",
            )
        )
    return OperatorImageDescriptor(imageUrl=imageUrl, ports=tuple(ports))


def _scatterGatherDescriptor(
    *,
    imageUrl: str,
    ingress: tuple[str, ...],
    egress: tuple[str, ...],
    scatterPorts: tuple[dict[str, object], ...] = (),
    gatherPorts: tuple[dict[str, object], ...] = (),
    scatterGatherBindings: tuple[dict[str, str], ...] = (),
) -> OperatorImageDescriptor:
    ports: list[OperatorPortDescriptor] = []
    for name in ingress:
        ports.append(
            OperatorPortDescriptor(
                name=name,
                direction="ingress",
                serializationFormat="PROTO",
                typeUrl="lumecode.test.Payload",
            )
        )
    for name in egress:
        ports.append(
            OperatorPortDescriptor(
                name=name,
                direction="egress",
                serializationFormat="PROTO",
                typeUrl="lumecode.test.Payload",
            )
        )
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=tuple(ports),
        scatterPorts=scatterPorts,
        gatherPorts=gatherPorts,
        scatterGatherBindings=scatterGatherBindings,
    )


@graph_type("sync")
class _BuilderSyncGraph(Graph):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("builder-sync")
        self.createOperatorFromImageDescriptor(
            name="producer",
            descriptor=_descriptor(
                imageUrl="gcr.io/lumesof/producer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                ingress=("in",),
                egress=("out",),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name="consumer",
            descriptor=_descriptor(
                imageUrl="gcr.io/lumesof/consumer@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                ingress=("in",),
                egress=("done",),
            ),
        )
        self.setIngress(
            to={"operator_name": "producer", "port_name": "in"},
            linkName="ingress",
        )
        self.connect(
            from_={"operator_name": "producer", "port_name": "out"},
            to={"operator_name": "consumer", "port_name": "in"},
            linkName="regular",
        )
        self.setEgress(
            from_={"operator_name": "consumer", "port_name": "done"},
            linkName="egress",
        )
        return self.createDag()


@graph_type("async")
class _BuilderAsyncGraph(Graph):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        return dag_pb2.Dag(name="async")


@graph_type("sync")
class _BuilderScatterGatherGraph(Graph):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("builder-scatter-gather")
        self.createOperatorFromImageDescriptor(
            name="scatterer",
            descriptor=_scatterGatherDescriptor(
                imageUrl="gcr.io/lumesof/scatterer@sha256:cccccccccccccccccccccccccccccccc",
                ingress=("ingress",),
                egress=(),
                scatterPorts=(
                    {
                        "name": "fanout",
                        "egress": [
                            {
                                "name": "left",
                                "serialization_format": "PROTO",
                                "type_url": "lumecode.test.Payload",
                            },
                            {
                                "name": "right",
                                "serialization_format": "PROTO",
                                "type_url": "lumecode.test.Payload",
                            },
                        ],
                    },
                ),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name="gatherer",
            descriptor=_scatterGatherDescriptor(
                imageUrl="gcr.io/lumesof/gatherer@sha256:dddddddddddddddddddddddddddddddd",
                ingress=(),
                egress=("egress",),
                gatherPorts=(
                    {
                        "name": "fanin",
                        "ingress": [
                            {
                                "name": "left",
                                "serialization_format": "PROTO",
                                "type_url": "lumecode.test.Payload",
                            },
                            {
                                "name": "right",
                                "serialization_format": "PROTO",
                                "type_url": "lumecode.test.Payload",
                            },
                        ],
                    },
                ),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name="left_bridge",
            descriptor=_descriptor(
                imageUrl="gcr.io/lumesof/router@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                ingress=("left_in",),
                egress=("left_out",),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name="right_bridge",
            descriptor=_descriptor(
                imageUrl="gcr.io/lumesof/router@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                ingress=("right_in",),
                egress=("right_out",),
            ),
        )
        self.defineScatterGather(
            scatterPort={"operator_name": "scatterer", "port_name": "fanout"},
            gatherPort={"operator_name": "gatherer", "port_name": "fanin"},
            scattererGroupName="scatterer-group",
            gathererGroupName="gatherer-group",
            gathererRootLinkName="gatherer-root",
        )
        self.setIngress(
            to={"operator_name": "scatterer", "port_name": "ingress"},
            linkName="ingress",
        )
        self.connect(
            from_={
                "operator_name": "scatterer",
                "port_name": "fanout/left",
            },
            to={
                "operator_name": "left_bridge",
                "port_name": "left_in",
            },
            linkName="scatter-left",
        )
        self.connect(
            from_={
                "operator_name": "scatterer",
                "port_name": "fanout/right",
            },
            to={
                "operator_name": "right_bridge",
                "port_name": "right_in",
            },
            linkName="scatter-right",
        )
        self.connect(
            from_={
                "operator_name": "left_bridge",
                "port_name": "left_out",
            },
            to={
                "operator_name": "gatherer",
                "port_name": "fanin/left",
            },
        )
        self.connect(
            from_={
                "operator_name": "right_bridge",
                "port_name": "right_out",
            },
            to={
                "operator_name": "gatherer",
                "port_name": "fanin/right",
            },
        )
        self.setEgress(
            from_={"operator_name": "gatherer", "port_name": "egress"},
            linkName="egress",
        )
        return self.createDag()


class GraphApiTests(unittest.TestCase):
    def test_graphTypeReportsDecoratorValue(self) -> None:
        self.assertEqual(_ValidSyncGraph.graphType(), "sync")
        self.assertEqual(_ValidAsyncGraph.graphType(), "async")

    def test_materializeMethodNameReportsDecoratedMethod(self) -> None:
        self.assertEqual(_ValidSyncGraph.materializeMethodName(), "buildDag")

    def test_materializeDagReturnsDag(self) -> None:
        dag = _ValidSyncGraph().materializeDag()
        self.assertIsInstance(dag, dag_pb2.Dag)
        self.assertEqual(dag.name, "sync-graph")

    def test_materializeDagRejectsNonDag(self) -> None:
        @graph_type("sync")
        class _BadReturnGraph(Graph):
            @materialize
            def buildDag(self):  # type: ignore[no-untyped-def]
                return "not-a-dag"

        with self.assertRaises(TypeError):
            _BadReturnGraph().materializeDag()

    def test_graphTypeDecoratorRejectsUnsupportedValue(self) -> None:
        with self.assertRaises(ValueError):
            graph_type("other")

    def test_missingMaterializeFailsClassDefinition(self) -> None:
        with self.assertRaises(ValueError):
            @graph_type("sync")
            class _MissingMaterializeGraph(Graph):
                def buildDag(self) -> dag_pb2.Dag:
                    return dag_pb2.Dag()

    def test_multipleMaterializeFailsClassDefinition(self) -> None:
        with self.assertRaises(ValueError):
            @graph_type("sync")
            class _TooManyMaterializeGraph(Graph):
                @materialize
                def buildDag(self) -> dag_pb2.Dag:
                    return dag_pb2.Dag()

                @materialize
                def buildSecondDag(self) -> dag_pb2.Dag:
                    return dag_pb2.Dag()

    def test_builderFacadeMaterializesDag(self) -> None:
        dag = _BuilderSyncGraph().materializeDag()
        self.assertEqual(dag.name, "builder-sync")
        self.assertEqual(dag.graph_type, dag_pb2.GraphType.SYNC)
        self.assertEqual(len(dag.links), 3)

    def test_asyncGraphRejectsSetEgress(self) -> None:
        graph = _BuilderAsyncGraph()
        with self.assertRaises(ValueError):
            graph.setEgress(from_={"operator_name": "x", "port_name": "y"})

    def test_builderFacadeMaterializesScatterGatherDag(self) -> None:
        dag = _BuilderScatterGatherGraph().materializeDag()
        self.assertEqual(dag.name, "builder-scatter-gather")
        self.assertEqual(len(dag.scatter_gather_bindings), 1)
        self.assertEqual(dag.scatter_gather_bindings[0].scatter_port.operator, "scatterer")
        self.assertEqual(dag.scatter_gather_bindings[0].scatter_port.port, "fanout")
        self.assertEqual(dag.scatter_gather_bindings[0].gather_port.operator, "gatherer")
        self.assertEqual(dag.scatter_gather_bindings[0].gather_port.port, "fanin")

        operators = {operator.name: operator for operator in dag.operators}
        self.assertEqual(operators["scatterer"].scatter_ports[0].name, "fanout")
        self.assertEqual(
            [subport.name for subport in operators["scatterer"].scatter_ports[0].egress_subports],
            ["left", "right"],
        )
        self.assertEqual(operators["gatherer"].gather_ports[0].name, "fanin")
        self.assertEqual(
            [subport.name for subport in operators["gatherer"].gather_ports[0].ingress_subports],
            ["left", "right"],
        )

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
        self.assertEqual(links["gatherer-root/left"].ingress_port, "fanin/left")
        self.assertEqual(links["gatherer-root/right"].link_type, dag_pb2.Link.GATHERER_SUBLINK)
        self.assertEqual(links["gatherer-root/right"].ingress_port, "fanin/right")

    def test_connectRejectsDirectSubportToSubport(self) -> None:
        graph = _BuilderScatterGatherGraph()
        graph.createOperatorFromImageDescriptor(
            name="scatterer",
            descriptor=_scatterGatherDescriptor(
                imageUrl="gcr.io/lumesof/scatterer@sha256:cccccccccccccccccccccccccccccccc",
                ingress=("ingress",),
                egress=(),
            ),
        )
        graph.createOperatorFromImageDescriptor(
            name="gatherer",
            descriptor=_scatterGatherDescriptor(
                imageUrl="gcr.io/lumesof/gatherer@sha256:dddddddddddddddddddddddddddddddd",
                ingress=(),
                egress=("egress",),
            ),
        )
        with self.assertRaises(ValueError):
            graph.connect(
                from_={"operator_name": "scatterer", "port_name": "fanout/left"},
                to={"operator_name": "gatherer", "port_name": "fanin/left"},
            )


_IDENTITY_ORG_DOMAIN = "3f2504e0-4f89-11d3-9a0c-0305e82c3301-workloads.lumesof.dev"
_IDENTITY_GRAPH = f"service:graph-wide@{_IDENTITY_ORG_DOMAIN}"
_IDENTITY_OPERATOR = f"service:operator-specific@{_IDENTITY_ORG_DOMAIN}"
_IDENTITY_MALFORMED = "not-a-service-principal"


class CreateOperatorFromImageTests(unittest.TestCase):
    def test_imageMustBeAFullReference(self) -> None:
        graph = _ValidSyncGraph()
        for image in ("sorter:1.0.0", "registry.example/sorter", "registry.example/sorter@sha256:abc"):
            with self.subTest(image=image):
                with self.assertRaises(ValueError) as raised:
                    graph.createOperatorFromImage("sorter", image)
                self.assertIn(f"got {image!r}", str(raised.exception))

    def test_imageNodeOutsideCompileGraphFails(self) -> None:
        with self.assertRaises(GraphNotCompiledError) as raised:
            _ValidSyncGraph().createOperatorFromImage("sorter", "registry.example/sorter:1.0.0")
        self.assertEqual(
            str(raised.exception),
            "operator sorter names image registry.example/sorter:1.0.0; call compileGraph(graph) first",
        )

    def test_registryMustBeARegistryTarget(self) -> None:
        with self.assertRaises(TypeError):
            _ValidSyncGraph().createOperatorFromImage(
                "sorter", "registry.example/sorter:1.0.0", registry="http://registry.example"
            )


@graph_type("sync")
class _WorkloadIdentityGraph(Graph):
    """`_BuilderSyncGraph` with both kinds of identity annotation set."""

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("identity-sync")
        self.setWorkloadIdentity(_IDENTITY_GRAPH)
        self.createOperatorFromImageDescriptor(
            name="producer",
            descriptor=_descriptor(
                imageUrl="gcr.io/lumesof/producer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                ingress=("in",),
                egress=("out",),
            ),
            workload_identity=_IDENTITY_OPERATOR,
        )
        self.createOperatorFromImageDescriptor(
            name="consumer",
            descriptor=_descriptor(
                imageUrl="gcr.io/lumesof/consumer@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                ingress=("in",),
                egress=("done",),
            ),
        )
        self.setIngress(
            to={"operator_name": "producer", "port_name": "in"},
            linkName="ingress",
        )
        self.connect(
            from_={"operator_name": "producer", "port_name": "out"},
            to={"operator_name": "consumer", "port_name": "in"},
            linkName="regular",
        )
        self.setEgress(
            from_={"operator_name": "consumer", "port_name": "done"},
            linkName="egress",
        )
        return self.createDag()


class GraphWorkloadIdentityTests(unittest.TestCase):
    def test_materializedDagCarriesGraphAndOperatorAnnotations(self) -> None:
        dag = _WorkloadIdentityGraph().materializeDag()

        self.assertEqual(dag.default_workload_identity, _IDENTITY_GRAPH)
        operatorByName = {operator.name: operator for operator in dag.operators}
        self.assertEqual(
            operatorByName["producer"].workload_identity, _IDENTITY_OPERATOR
        )
        self.assertEqual(operatorByName["consumer"].workload_identity, "")

    def test_unannotatedBuilderGraphEmitsNoAnnotations(self) -> None:
        dag = _BuilderSyncGraph().materializeDag()

        self.assertEqual(dag.default_workload_identity, "")
        self.assertEqual(
            [operator.workload_identity for operator in dag.operators], ["", ""]
        )

    def test_setWorkloadIdentityRejectsMalformedValueAtBuildTime(self) -> None:
        graph = _BuilderSyncGraph()

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            graph.setWorkloadIdentity(_IDENTITY_MALFORMED)

        self.assertIn("graph", str(caught.exception))
        self.assertIsNone(graph.getWorkloadIdentity())

    def test_operatorWorkloadIdentityRejectsMalformedValueAtBuildTime(self) -> None:
        graph = _BuilderSyncGraph()

        with self.assertRaises(InvalidWorkloadIdentityAnnotation) as caught:
            graph.createOperatorFromImageDescriptor(
                name="producer",
                descriptor=_descriptor(
                    imageUrl="gcr.io/lumesof/producer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    ingress=("in",),
                    egress=("out",),
                ),
                workload_identity=_IDENTITY_MALFORMED,
            )

        self.assertIn("producer", str(caught.exception))


# ---------------------------------------------------------------------------
# Links with several producers (dataflow model §2) and call edges (§7.1).
# Each rule is driven through the Graph API, and every accepted graph is
# loaded back through the DAG loader (`FlowGraph(dag=...)`) the Flow Server
# runs, so both validators see the same graph.
# ---------------------------------------------------------------------------

_PAYLOAD = "lumecode.test.Payload"
_OTHER_PAYLOAD = "lumecode.test.OtherPayload"
_REQUEST = "lumecode.test.LookupRequest"
_RESPONSE = "lumecode.test.LookupResponse"
_OTHER_RESPONSE = "lumecode.test.OtherResponse"
_SUBPORTS = [
    {"name": "left", "serialization_format": "PROTO", "type_url": _PAYLOAD},
    {"name": "right", "serialization_format": "PROTO", "type_url": _PAYLOAD},
]


def _callEntry(name: str, request: str = _REQUEST, response: str = _RESPONSE) -> dict[str, object]:
    return {
        "name": name,
        "request": {"serialization_format": "PROTO", "type_url": request},
        "response": {"serialization_format": "PROTO", "type_url": response},
    }


def _operatorDescriptor(
    name: str,
    *,
    ingress: tuple[str, ...] = (),
    egress: tuple[str, ...] = (),
    egressTypeUrl: str = _PAYLOAD,
    call: tuple[dict[str, object], ...] = (),
    service: tuple[dict[str, object], ...] = (),
    scatterPorts: tuple[dict[str, object], ...] = (),
    gatherPorts: tuple[dict[str, object], ...] = (),
) -> OperatorImageDescriptor:
    ports = [
        OperatorPortDescriptor(name=port, direction="ingress", serializationFormat="PROTO", typeUrl=_PAYLOAD)
        for port in ingress
    ] + [
        OperatorPortDescriptor(name=port, direction="egress", serializationFormat="PROTO", typeUrl=egressTypeUrl)
        for port in egress
    ]
    return OperatorImageDescriptor(
        imageUrl=f"gcr.io/lumesof/{name}@sha256:{'f' * 32}",
        ports=tuple(ports),
        scatterPorts=scatterPorts,
        gatherPorts=gatherPorts,
        callPorts=call,
        servicePorts=service,
    )


def _endpoint(operatorName: str, portName: str) -> dict[str, str]:
    return {"operator_name": operatorName, "port_name": portName}


def _addOperator(graph: Graph, name: str, **ports: object) -> None:
    graph.createOperatorFromImageDescriptor(name=name, descriptor=_operatorDescriptor(name, **ports))


def _fanInGraph(*, secondProducerEgressTypeUrl: str = _PAYLOAD) -> Graph:
    """entry fans out to a and b; a and b are both producers of link "merge" into sink."""
    graph = _ValidSyncGraph()
    _addOperator(graph, "entry", ingress=("in",), egress=("to_a", "to_b"))
    _addOperator(graph, "a", ingress=("in",), egress=("out",))
    _addOperator(graph, "b", ingress=("in",), egress=("out",), egressTypeUrl=secondProducerEgressTypeUrl)
    _addOperator(graph, "sink", ingress=("in",), egress=("done", "back"))
    graph.setIngress(to=_endpoint("entry", "in"), linkName="ingress")
    graph.connect(from_=_endpoint("entry", "to_a"), to=_endpoint("a", "in"))
    graph.connect(from_=_endpoint("entry", "to_b"), to=_endpoint("b", "in"))
    graph.connect(from_=_endpoint("a", "out"), to=_endpoint("sink", "in"), linkName="merge")
    return graph


def _scatterGatherGraph(*, extraProducerJoins: str) -> Graph:
    """A scatter/gather graph whose operator "extra" adds a second producer to one link.

    scatterer --fanout/left--> left_bridge --left-mid--> mid --> gatherer fanin/left
              --fanout/right-> right_bridge -------------------> gatherer fanin/right
    gatherer --after--> sink; scatterer --side--> extra.

    `extraProducerJoins` names the link `extra.out` joins: "scatter-left" (a
    scatter branch link), "gatherer-root/left" (a gather branch link),
    "left-mid" (on the path from the scatter branch to its gather branch) or
    "after" (after the gather, where several producers are allowed).
    """
    graph = _ValidSyncGraph()
    _addOperator(
        graph,
        "scatterer",
        ingress=("ingress",),
        egress=("side",),
        scatterPorts=({"name": "fanout", "egress": _SUBPORTS},),
    )
    _addOperator(graph, "gatherer", egress=("egress",), gatherPorts=({"name": "fanin", "ingress": _SUBPORTS},))
    _addOperator(graph, "left_bridge", ingress=("left_in",), egress=("left_out",))
    _addOperator(graph, "right_bridge", ingress=("right_in",), egress=("right_out",))
    _addOperator(graph, "mid", ingress=("in",), egress=("out",))
    _addOperator(graph, "extra", ingress=("in",), egress=("out",))
    _addOperator(graph, "sink", ingress=("in",), egress=("done",))
    graph.defineScatterGather(
        scatterPort=_endpoint("scatterer", "fanout"),
        gatherPort=_endpoint("gatherer", "fanin"),
        gathererRootLinkName="gatherer-root",
    )
    graph.setIngress(to=_endpoint("scatterer", "ingress"), linkName="ingress")
    graph.connect(from_=_endpoint("scatterer", "side"), to=_endpoint("extra", "in"), linkName="side")
    graph.connect(from_=_endpoint("scatterer", "fanout/left"), to=_endpoint("left_bridge", "left_in"), linkName="scatter-left")
    graph.connect(
        from_=_endpoint("scatterer", "fanout/right"), to=_endpoint("right_bridge", "right_in"), linkName="scatter-right"
    )
    graph.connect(from_=_endpoint("left_bridge", "left_out"), to=_endpoint("mid", "in"), linkName="left-mid")
    graph.connect(from_=_endpoint("mid", "out"), to=_endpoint("gatherer", "fanin/left"))
    graph.connect(from_=_endpoint("right_bridge", "right_out"), to=_endpoint("gatherer", "fanin/right"))
    graph.connect(from_=_endpoint("gatherer", "egress"), to=_endpoint("sink", "in"), linkName="after")
    graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")
    joinTargets = {
        "scatter-left": ("left_bridge", "left_in", "scatter-left"),
        "gatherer-root/left": ("gatherer", "fanin/left", None),
        "left-mid": ("mid", "in", "left-mid"),
        "after": ("sink", "in", "after"),
    }
    targetOperator, targetPort, linkName = joinTargets[extraProducerJoins]
    graph.connect(from_=_endpoint("extra", "out"), to=_endpoint(targetOperator, targetPort), linkName=linkName)
    return graph


def _toolCallGraph(*, agentCall: tuple[dict[str, object], ...] = (_callEntry("lookup"),)) -> Graph:
    """agent is the whole topology (ingress to egress); tool only serves calls."""
    graph = _ValidSyncGraph()
    _addOperator(graph, "agent", ingress=("in",), egress=("out",), call=agentCall)
    _addOperator(graph, "tool", service=(_callEntry("serve"),))
    graph.setIngress(to=_endpoint("agent", "in"), linkName="ingress")
    graph.setEgress(from_=_endpoint("agent", "out"), linkName="egress")
    return graph


def _loadedBack(dag: dag_pb2.Dag) -> FlowGraph:
    """Load `dag` as Flow Server does at SubmitJob, and validate it."""
    loaded = FlowGraph(dag=dag)
    loaded.validate(allowLoop=loaded.getAllowLoops())
    return loaded


def _producers(link: dag_pb2.Link) -> list[tuple[str, str]]:
    return [(endpoint.port.operator, endpoint.port.port) for endpoint in link.egress_endpoints]

def _shallowLaterProducerGraph() -> Graph:
    """Link "merge" has producers y.out (depth 2, attached first) and entry.out (depth 0) into sink.in."""
    graph = _ValidSyncGraph()
    _addOperator(graph, "entry", ingress=("in",), egress=("to_x", "out"))
    _addOperator(graph, "x", ingress=("in",), egress=("out",))
    _addOperator(graph, "y", ingress=("in",), egress=("out",))
    _addOperator(graph, "sink", ingress=("in",), egress=("done",))
    graph.setIngress(to=_endpoint("entry", "in"), linkName="ingress")
    graph.connect(from_=_endpoint("entry", "to_x"), to=_endpoint("x", "in"))
    graph.connect(from_=_endpoint("x", "out"), to=_endpoint("y", "in"))
    graph.connect(from_=_endpoint("y", "out"), to=_endpoint("sink", "in"), linkName="merge")
    graph.connect(from_=_endpoint("entry", "out"), to=_endpoint("sink", "in"), linkName="merge")
    graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")
    return graph


class MultiProducerLinkGraphTests(unittest.TestCase):
    def test_connectWithOneLinkNameGivesTheLinkSeveralProducers(self) -> None:
        graph = _fanInGraph()
        graph.connect(from_=_endpoint("b", "out"), to=_endpoint("sink", "in"), linkName="merge")
        graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")

        dag = graph.createDag()

        links = {link.name: link for link in dag.links}
        self.assertEqual(links["merge"].link_type, dag_pb2.Link.REGULAR)
        self.assertEqual(_producers(links["merge"]), [("a", "out"), ("b", "out")])
        self.assertEqual((links["merge"].ingress_operator, links["merge"].ingress_port), ("sink", "in"))
        loaded = _loadedBack(dag)
        self.assertEqual(
            {spec.name: spec.egressEndpoints for spec in loaded.iterLinkSpecs()}["merge"],
            (("a", "out"), ("b", "out")),
        )
        # Launch levels read every producer: sink follows both a and b.
        self.assertEqual(loaded.buildBfsLevels(), [["entry"], ["a", "b"], ["sink"]])

    def test_producerWithAnotherPayloadTypeIsRejected(self) -> None:
        graph = _fanInGraph(secondProducerEgressTypeUrl=_OTHER_PAYLOAD)

        with self.assertRaisesRegex(ValueError, "type_url mismatch between 'b.out' and 'sink.in'"):
            graph.connect(from_=_endpoint("b", "out"), to=_endpoint("sink", "in"), linkName="merge")

    def test_aSecondConsumerOnOneLinkIsRejected(self) -> None:
        graph = _fanInGraph()
        _addOperator(graph, "other", ingress=("in",))

        with self.assertRaisesRegex(ValueError, "already ends at 'sink.in'"):
            graph.connect(from_=_endpoint("b", "out"), to=_endpoint("other", "in"), linkName="merge")

    def test_cycleThroughTheSecondProducerIsDetected(self) -> None:
        graph = _fanInGraph()
        graph.connect(from_=_endpoint("b", "out"), to=_endpoint("sink", "in"), linkName="merge")
        _addOperator(graph, "loop", ingress=("in",), egress=("out",))
        graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")
        graph.connect(from_=_endpoint("sink", "back"), to=_endpoint("loop", "in"))
        # loop is the third producer of "merge": sink -> loop -> sink is a cycle
        # only through a producer other than the first.
        graph.connect(from_=_endpoint("loop", "out"), to=_endpoint("sink", "in"), linkName="merge")

        with self.assertRaisesRegex(ValueError, "cycle detected"):
            graph.createDag()

        graph.setAllowLoops(True)
        self.assertTrue(_loadedBack(graph.createDag()).validate(allowLoop=True))

    def test_syncRetrieverWithTwoProducersIsRejected(self) -> None:
        graph = _fanInGraph()
        graph.connect(from_=_endpoint("b", "out"), to=_endpoint("sink", "in"), linkName="merge")
        graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")
        graph.setEgress(from_=_endpoint("a", "out"), linkName="egress")

        with self.assertRaisesRegex(ValueError, "SYNC_RETRIEVER must have exactly one producer"):
            graph.createDag()

    def test_injectorWithAProducerIsRejected(self) -> None:
        graph = _fanInGraph()
        graph.connect(from_=_endpoint("b", "out"), to=_endpoint("sink", "in"), linkName="merge")
        graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")
        _addOperator(graph, "intruder", egress=("out",))
        graph.connect(from_=_endpoint("intruder", "out"), to=_endpoint("entry", "in"), linkName="ingress")

        with self.assertRaisesRegex(ValueError, "SYNC_INJECTOR must have no producer"):
            graph.createDag()

    def test_severalProducersAfterTheGatherAreAccepted(self) -> None:
        dag = _scatterGatherGraph(extraProducerJoins="after").createDag()

        links = {link.name: link for link in dag.links}
        self.assertEqual(_producers(links["after"]), [("gatherer", "egress"), ("extra", "out")])
        _loadedBack(dag)

    def test_scatterBranchLinkWithTwoProducersIsRejected(self) -> None:
        graph = _scatterGatherGraph(extraProducerJoins="scatter-left")

        with self.assertRaisesRegex(ValueError, 'starts at scatter branch "scatterer.fanout/left"'):
            graph.createDag()

    def test_gatherBranchLinkWithTwoProducersIsRejected(self) -> None:
        graph = _scatterGatherGraph(extraProducerJoins="gatherer-root/left")

        with self.assertRaisesRegex(ValueError, "gather branch link and must have exactly one producer"):
            graph.createDag()

    def test_linkOnTheScatterToGatherPathWithTwoProducersIsRejected(self) -> None:
        graph = _scatterGatherGraph(extraProducerJoins="left-mid")

        with self.assertRaisesRegex(ValueError, 'Link "left-mid" is on a path from scatter port "scatterer.fanout"'):
            graph.createDag()

    def test_launchLevelsFollowAShallowerLaterProducer(self) -> None:
        graph = _shallowLaterProducerGraph()
        dag = graph.createDag()
        # Only the first producer (y.out) would give [[entry], [x], [y], [sink]].
        levels = [["entry"], ["sink", "x"], ["y"]]

        self.assertEqual(_producers(_links(dag)["merge"]), [("y", "out"), ("entry", "out")])
        self.assertEqual(graph._flowGraph().buildBfsLevels(), levels)
        self.assertEqual(_loadedBack(dag).buildBfsLevels(), levels)


class CallEdgeGraphTests(unittest.TestCase):
    def test_connectCallPortToServicePortMakesACallEdge(self) -> None:
        graph = _toolCallGraph()
        graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"))

        dag = graph.createDag()

        links = {link.name: link for link in dag.links}
        callLink = links["call-tool-serve"]
        self.assertEqual(callLink.link_type, dag_pb2.Link.CALL)
        self.assertEqual(_producers(callLink), [("agent", "lookup")])
        self.assertEqual((callLink.ingress_endpoint.port.operator, callLink.ingress_endpoint.port.port), ("tool", "serve"))
        self.assertEqual(callLink.payload_type.type_url, f"type.googleapis.com/{_REQUEST}")
        ports = {(operator.name, port.name): port for operator in dag.operators for port in operator.ports}
        self.assertEqual(ports[("agent", "lookup")].direction, dag_pb2.Port.CALL)
        self.assertEqual(ports[("tool", "serve")].direction, dag_pb2.Port.SERVICE)
        for key in (("agent", "lookup"), ("tool", "serve")):
            self.assertEqual(ports[key].payload_type.type_url, f"type.googleapis.com/{_REQUEST}")
            self.assertEqual(ports[key].response_payload_type.type_url, f"type.googleapis.com/{_RESPONSE}")
        self.assertFalse(ports[("agent", "in")].HasField("response_payload_type"))
        # tool is reached only through the call edge; launch levels do not order it after agent.
        self.assertEqual(_loadedBack(dag).buildBfsLevels(), [["agent", "tool"]])

    def test_everyCallerOfAServicePortJoinsOneCallEdge(self) -> None:
        graph = _toolCallGraph()
        _addOperator(graph, "helper", ingress=("in",), call=(_callEntry("ask"),))
        graph.connect(from_=_endpoint("agent", "out"), to=_endpoint("helper", "in"))
        graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"))
        graph.connect(from_=_endpoint("helper", "ask"), to=_endpoint("tool", "serve"))

        dag = graph.createDag()

        callLinks = [link for link in dag.links if link.link_type == dag_pb2.Link.CALL]
        self.assertEqual([link.name for link in callLinks], ["call-tool-serve"])
        self.assertEqual(_producers(callLinks[0]), [("agent", "lookup"), ("helper", "ask")])
        _loadedBack(dag)

    def test_callerWithAnotherRequestTypeIsRejected(self) -> None:
        graph = _toolCallGraph(agentCall=(_callEntry("lookup", request=_OTHER_PAYLOAD),))

        with self.assertRaisesRegex(ValueError, "type_url mismatch between 'agent.lookup request'"):
            graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"))

    def test_callerWithAnotherResponseTypeIsRejected(self) -> None:
        graph = _toolCallGraph(agentCall=(_callEntry("lookup", response=_OTHER_RESPONSE),))

        with self.assertRaisesRegex(ValueError, "type_url mismatch between 'agent.lookup response'"):
            graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"))

    def test_callPortWithNoEdgeIsRejected(self) -> None:
        graph = _toolCallGraph()

        with self.assertRaisesRegex(ValueError, 'CALL port "agent.lookup" has no call edge'):
            graph.createDag()

    def test_servicePortWithNoEdgeIsRejected(self) -> None:
        graph = _toolCallGraph(agentCall=())

        with self.assertRaisesRegex(ValueError, 'SERVICE port "tool.serve" has no call edge; connect a CALL port to it.'):
            graph.createDag()

    def test_servicePortWithItsCallEdgeIsAccepted(self) -> None:
        graph = _toolCallGraph()
        graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"))

        self.assertEqual(_links(graph.createDag())["call-tool-serve"].link_type, dag_pb2.Link.CALL)

    def test_callPortTargetsExactlyOneServicePort(self) -> None:
        graph = _toolCallGraph()
        _addOperator(graph, "tool2", service=(_callEntry("serve"),))
        graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"))
        graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool2", "serve"))

        with self.assertRaisesRegex(ValueError, "a CALL port targets exactly one SERVICE port"):
            graph.createDag()

    def test_callAndServicePortsNeverAppearOnTopologyLinks(self) -> None:
        graph = _toolCallGraph()
        _addOperator(graph, "listener", ingress=("in",))
        cases = (
            (_endpoint("agent", "out"), _endpoint("tool", "serve")),
            (_endpoint("agent", "lookup"), _endpoint("listener", "in")),
        )
        for fromEndpoint, toEndpoint in cases:
            with self.subTest(fromEndpoint=fromEndpoint, toEndpoint=toEndpoint):
                with self.assertRaisesRegex(ValueError, "never appear on topology-declared links"):
                    graph.connect(from_=fromEndpoint, to=toEndpoint)

    def test_callCyclesAndRecursionAreAccepted(self) -> None:
        graph = _ValidSyncGraph()
        _addOperator(graph, "a", ingress=("in",), egress=("out",), call=(_callEntry("ask_b"),), service=(_callEntry("a_svc"),))
        _addOperator(graph, "b", call=(_callEntry("ask_a"), _callEntry("ask_self")), service=(_callEntry("b_svc"),))
        graph.setIngress(to=_endpoint("a", "in"), linkName="ingress")
        graph.setEgress(from_=_endpoint("a", "out"), linkName="egress")
        graph.connect(from_=_endpoint("a", "ask_b"), to=_endpoint("b", "b_svc"))
        graph.connect(from_=_endpoint("b", "ask_a"), to=_endpoint("a", "a_svc"))
        graph.connect(from_=_endpoint("b", "ask_self"), to=_endpoint("b", "b_svc"))

        dag = graph.createDag()

        self.assertFalse(dag.allow_loops)
        loaded = _loadedBack(dag)
        self.assertFalse(loaded.validate(allowLoop=False))
        self.assertEqual(loaded.buildBfsLevels(), [["a", "b"]])

    def test_callPortDescriptionIsAnOptionalStringOnCallPortsOnly(self) -> None:
        described = {**_callEntry("lookup"), "description": "Looks it up."}
        descriptor = _operatorDescriptor("agent", call=(described, _callEntry("plain")))
        self.assertEqual(descriptor.callPorts[0]["description"], "Looks it up.")
        self.assertNotIn("description", descriptor.callPorts[1])
        with self.assertRaisesRegex(ValueError, "callPorts.description must be a string"):
            _operatorDescriptor("agent", call=({**_callEntry("lookup"), "description": 1},))
        with self.assertRaisesRegex(ValueError, "servicePorts entries must use keys"):
            _operatorDescriptor("tool", service=(described,))

    def test_callPortNamedLikeAnotherPortIsRejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "never both"):
            _operatorDescriptor("agent", ingress=("lookup",), call=(_callEntry("lookup"),))
        with self.assertRaisesRegex(ValueError, "never both"):
            _operatorDescriptor("agent", call=(_callEntry("lookup"),), service=(_callEntry("lookup"),))

    def test_connectCallPortOntoANonCallLinkIsRejected(self) -> None:
        graph = _toolCallGraph()

        with self.assertRaisesRegex(ValueError, "link 'ingress' is a SYNC_INJECTOR link; a call edge needs its own link"):
            graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"), linkName="ingress")

    def test_aServicePortConsumesOneCallEdge(self) -> None:
        graph = _toolCallGraph()
        _addOperator(graph, "helper", ingress=("in",), call=(_callEntry("ask"),))
        graph.connect(from_=_endpoint("agent", "out"), to=_endpoint("helper", "in"))
        graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"), linkName="edge-x")
        graph.connect(from_=_endpoint("helper", "ask"), to=_endpoint("tool", "serve"), linkName="edge-y")

        with self.assertRaisesRegex(ValueError, 'SERVICE port "tool.serve" is the consumer of 2 call edges'):
            graph.createDag()


def _links(dag: dag_pb2.Dag) -> dict[str, dag_pb2.Link]:
    return {link.name: link for link in dag.links}


def _ports(dag: dag_pb2.Dag) -> dict[tuple[str, str], dag_pb2.Port]:
    return {(operator.name, port.name): port for operator in dag.operators for port in operator.ports}


def _moveExtraProducer(dag: dag_pb2.Dag, *, toLink: str) -> None:
    """Move producer extra.out of link "after" to `toLink` in a DAG from `_scatterGatherGraph("after")`."""
    links = _links(dag)
    kept = [endpoint for endpoint in links["after"].egress_endpoints if endpoint.port.operator != "extra"]
    del links["after"].egress_endpoints[:]
    links["after"].egress_endpoints.extend(kept)
    links[toLink].egress_endpoints.add(port={"operator": "extra", "port": "out"})


def _fanInDag() -> dag_pb2.Dag:
    graph = _fanInGraph()
    graph.connect(from_=_endpoint("b", "out"), to=_endpoint("sink", "in"), linkName="merge")
    graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")
    return graph.createDag()


def _toolCallDag() -> dag_pb2.Dag:
    graph = _toolCallGraph()
    graph.connect(from_=_endpoint("agent", "lookup"), to=_endpoint("tool", "serve"))
    return graph.createDag()


class DagLoaderMultiProducerTests(unittest.TestCase):
    """The DAG loader Flow Server runs at SubmitJob, on DAGs it is sent rather than builds."""

    def test_loaderAcceptsSeveralProducersOnARegularLink(self) -> None:
        dag = _fanInDag()

        loaded = FlowGraph(dag=dag)

        self.assertFalse(loaded.validate(allowLoop=False))
        self.assertEqual(_producers(_links(loaded.createDag())["merge"]), [("a", "out"), ("b", "out")])

    def test_loaderRejectsAProducerWhosePortCarriesAnotherPayloadType(self) -> None:
        dag = _fanInDag()
        _ports(dag)[("b", "out")].payload_type.type_url = f"type.googleapis.com/{_OTHER_PAYLOAD}"

        with self.assertRaisesRegex(ValueError, 'payload_type does not match operator "b" port "out"'):
            FlowGraph(dag=dag)

    def test_loaderRejectsTheSameProducerTwice(self) -> None:
        dag = _fanInDag()
        _links(dag)["merge"].egress_endpoints.add(port={"operator": "a", "port": "out"})

        with self.assertRaisesRegex(ValueError, 'lists producer "a.out" more than once'):
            FlowGraph(dag=dag).validate()

    def test_loaderRejectsAnEndpointNamingNoPort(self) -> None:
        dag = _fanInDag()
        _links(dag)["merge"].egress_endpoints.add()

        with self.assertRaisesRegex(ValueError, r"egress_endpoints\[2\] must name an operator and a port"):
            FlowGraph(dag=dag)

    def test_loaderRejectsTwoProducersOnTheSyncRetriever(self) -> None:
        dag = _fanInDag()
        _links(dag)["egress"].egress_endpoints.add(port={"operator": "a", "port": "out"})

        with self.assertRaisesRegex(ValueError, "SYNC_RETRIEVER must have exactly one producer"):
            FlowGraph(dag=dag)

    def test_loaderRejectsAProducerOnAnInjector(self) -> None:
        dag = _fanInDag()
        _links(dag)["ingress"].egress_endpoints.add(port={"operator": "a", "port": "out"})

        with self.assertRaisesRegex(ValueError, "SYNC_INJECTOR must not have a producer"):
            FlowGraph(dag=dag)

    def test_loaderCycleCheckReadsEveryProducer(self) -> None:
        graph = _fanInGraph()
        graph.connect(from_=_endpoint("b", "out"), to=_endpoint("sink", "in"), linkName="merge")
        graph.setEgress(from_=_endpoint("sink", "done"), linkName="egress")
        _addOperator(graph, "loop", ingress=("in",), egress=("out",))
        graph.connect(from_=_endpoint("sink", "back"), to=_endpoint("loop", "in"))
        graph.connect(from_=_endpoint("loop", "out"), to=_endpoint("sink", "in"), linkName="merge")
        graph.setAllowLoops(True)
        dag = graph.createDag()
        dag.allow_loops = False

        loaded = FlowGraph(dag=dag)

        with self.assertRaisesRegex(ValueError, "cycle detected"):
            loaded.validate(allowLoop=False)

    def test_loaderAcceptsSeveralProducersAfterTheGather(self) -> None:
        dag = _scatterGatherGraph(extraProducerJoins="after").createDag()

        self.assertFalse(FlowGraph(dag=dag).validate(allowLoop=False))

    def test_loaderRejectsTwoProducersWhereScatterGatherRequiresOne(self) -> None:
        cases = (
            ("scatter-left", 'starts at scatter branch "scatterer.fanout/left"'),
            ("gatherer-root/left", "gather branch link and must have exactly one producer"),
            ("left-mid", 'Link "left-mid" is on a path from scatter port "scatterer.fanout"'),
        )
        for linkName, message in cases:
            with self.subTest(linkName=linkName):
                dag = _scatterGatherGraph(extraProducerJoins="after").createDag()
                _moveExtraProducer(dag, toLink=linkName)
                loaded = FlowGraph(dag=dag)

                with self.assertRaisesRegex(ValueError, message):
                    loaded.validate(allowLoop=False)


class DagLoaderCallEdgeTests(unittest.TestCase):
    def test_loaderAcceptsACallEdgeAndKeepsItsPorts(self) -> None:
        dag = _toolCallDag()

        loaded = FlowGraph(dag=dag)

        self.assertFalse(loaded.validate(allowLoop=False))
        reloaded = loaded.createDag()
        self.assertEqual(_links(reloaded)["call-tool-serve"].link_type, dag_pb2.Link.CALL)
        self.assertEqual(_ports(reloaded)[("tool", "serve")], _ports(dag)[("tool", "serve")])
        self.assertEqual(_ports(reloaded)[("agent", "lookup")], _ports(dag)[("agent", "lookup")])

    def test_loaderRejectsACallerWithAnotherRequestType(self) -> None:
        dag = _toolCallDag()
        _ports(dag)[("agent", "lookup")].payload_type.type_url = f"type.googleapis.com/{_OTHER_PAYLOAD}"
        loaded = FlowGraph(dag=dag)

        with self.assertRaisesRegex(ValueError, 'CALL port "agent.lookup" sends request'):
            loaded.validate()

    def test_loaderRejectsACallerWithAnotherResponseType(self) -> None:
        dag = _toolCallDag()
        _ports(dag)[("agent", "lookup")].response_payload_type.type_url = f"type.googleapis.com/{_OTHER_RESPONSE}"
        loaded = FlowGraph(dag=dag)

        with self.assertRaisesRegex(ValueError, 'CALL port "agent.lookup" expects response'):
            loaded.validate()

    def test_loaderRejectsACallPortWithNoEdge(self) -> None:
        dag = _toolCallDag()
        kept = [link for link in dag.links if link.link_type != dag_pb2.Link.CALL]
        del dag.links[:]
        dag.links.extend(kept)
        loaded = FlowGraph(dag=dag)

        with self.assertRaisesRegex(ValueError, 'CALL port "agent.lookup" has no call edge'):
            loaded.validate()

    def test_loaderRejectsAServicePortWithNoEdge(self) -> None:
        dag = _toolCallDag()
        kept = [link for link in dag.links if link.link_type != dag_pb2.Link.CALL]
        del dag.links[:]
        dag.links.extend(kept)
        agent = next(operator for operator in dag.operators if operator.name == "agent")
        keptPorts = [port for port in agent.ports if port.direction != dag_pb2.Port.CALL]
        del agent.ports[:]
        agent.ports.extend(keptPorts)
        loaded = FlowGraph(dag=dag)

        with self.assertRaisesRegex(ValueError, 'SERVICE port "tool.serve" has no call edge'):
            loaded.validate()

    def test_loaderRejectsACallLinkInALinkGroup(self) -> None:
        cases = (("link_group", "group-a"), ("group_subport", "left"), ("parent_link", "ingress"))
        for field, value in cases:
            with self.subTest(field=field):
                dag = _toolCallDag()
                setattr(_links(dag)["call-tool-serve"], field, value)
                loaded = FlowGraph(dag=dag)

                with self.assertRaisesRegex(
                    ValueError,
                    'Link "call-tool-serve" with link_type CALL must not set parent_link, link_group or group_subport',
                ):
                    loaded.validate()

    def test_loaderRejectsACallPortOnTwoCallEdges(self) -> None:
        dag = _toolCallDag()
        tool2 = dag.operators.add()
        tool2.CopyFrom(next(operator for operator in dag.operators if operator.name == "tool"))
        tool2.name = "tool2"
        second = dag.links.add()
        second.CopyFrom(_links(dag)["call-tool-serve"])
        second.name = "call-tool2-serve"
        second.ingress_operator = "tool2"
        second.ingress_endpoint.port.operator = "tool2"
        loaded = FlowGraph(dag=dag)

        with self.assertRaisesRegex(ValueError, "a CALL port targets exactly one SERVICE port"):
            loaded.validate()

    def test_loaderRejectsCallPortsOnTopologyLinks(self) -> None:
        dag = _toolCallDag()
        _links(dag)["call-tool-serve"].link_type = dag_pb2.Link.REGULAR

        with self.assertRaisesRegex(ValueError, 'ingress port "serve" is missing on operator "tool"'):
            FlowGraph(dag=dag)

    def test_loaderRejectsACallEdgeFromAnEgressPort(self) -> None:
        dag = _toolCallDag()
        _links(dag)["call-tool-serve"].egress_endpoints[0].port.port = "out"

        with self.assertRaisesRegex(ValueError, 'must start at CALL ports; "agent.out" is not one'):
            FlowGraph(dag=dag)

    def test_loaderRejectsACallEdgeToAnIngressPort(self) -> None:
        dag = _toolCallDag()
        callLink = _links(dag)["call-tool-serve"]
        callLink.ingress_operator = "agent"
        callLink.ingress_port = "in"

        with self.assertRaisesRegex(ValueError, 'must end at a SERVICE port; "agent.in" is not one'):
            FlowGraph(dag=dag)

    def test_loaderRequiresTheResponseTypeOnCallPortsOnly(self) -> None:
        dag = _toolCallDag()
        _ports(dag)[("tool", "serve")].ClearField("response_payload_type")
        with self.assertRaisesRegex(ValueError, 'port "serve" is a call port and must set response_payload_type'):
            FlowGraph(dag=dag)

        dag = _toolCallDag()
        _ports(dag)[("agent", "in")].response_payload_type.CopyFrom(_ports(dag)[("agent", "in")].payload_type)
        with self.assertRaisesRegex(ValueError, 'port "in" sets response_payload_type'):
            FlowGraph(dag=dag)

    def test_loaderRejectsACallPortNamedLikeAnotherPort(self) -> None:
        dag = _toolCallDag()
        agent = next(operator for operator in dag.operators if operator.name == "agent")
        agent.ports.add(name="lookup", direction=dag_pb2.Port.INGRESS, payload_type=agent.ports[0].payload_type)

        with self.assertRaisesRegex(ValueError, 'port "lookup" is declared as a call port and as another port'):
            FlowGraph(dag=dag)

    def test_loaderRejectsAServicePortOnTwoCallEdges(self) -> None:
        dag = _toolCallDag()
        agent = next(operator for operator in dag.operators if operator.name == "agent")
        lookup = next(port for port in agent.ports if port.name == "lookup")
        agent.ports.add().CopyFrom(lookup)
        agent.ports[-1].name = "lookup2"
        second = dag.links.add()
        second.CopyFrom(_links(dag)["call-tool-serve"])
        second.name = "call-tool-serve-2"
        second.egress_endpoints[0].port.port = "lookup2"
        loaded = FlowGraph(dag=dag)

        with self.assertRaisesRegex(ValueError, 'SERVICE port "tool.serve" is the consumer of 2 call edges'):
            loaded.validate()

    def test_loaderRejectsACallLinkWhosePayloadIsNotTheServiceRequest(self) -> None:
        dag = _toolCallDag()
        _links(dag)["call-tool-serve"].payload_type.type_url = f"type.googleapis.com/{_OTHER_PAYLOAD}"

        with self.assertRaisesRegex(ValueError, 'payload_type does not match the request of SERVICE port "tool.serve"'):
            FlowGraph(dag=dag)

    def test_loaderRejectsACallLinkWithNoProducer(self) -> None:
        dag = _toolCallDag()
        del _links(dag)["call-tool-serve"].egress_endpoints[:]

        with self.assertRaisesRegex(ValueError, "with link_type CALL must name at least one CALL port producer"):
            FlowGraph(dag=dag)

    def test_loaderRejectsACallPortNamedLikeAScatterGatherOrOtherCallPort(self) -> None:
        subports = [{"name": "left", "payload_type": _ports(_toolCallDag())[("agent", "in")].payload_type}]
        cases = (
            ("agent", "scatter_ports", "lookup", 'CALL port "agent.lookup" is already declared as a scatter port'),
            ("tool", "gather_ports", "serve", 'SERVICE port "tool.serve" is already declared as a gather port'),
            ("agent", "ports", "lookup", 'port "lookup" is declared as a call port and as another port'),
        )
        for operatorName, field, portName, message in cases:
            with self.subTest(field=field, operatorName=operatorName):
                dag = _toolCallDag()
                operator = next(operator for operator in dag.operators if operator.name == operatorName)
                if field == "scatter_ports":
                    operator.scatter_ports.add(name=portName, egress_subports=subports)
                elif field == "gather_ports":
                    operator.gather_ports.add(name=portName, ingress_subports=subports)
                else:
                    # The same name as a SERVICE port beside the CALL port.
                    other = operator.ports.add()
                    other.CopyFrom(_ports(dag)[("agent", "lookup")])
                    other.direction = dag_pb2.Port.SERVICE

                with self.assertRaisesRegex(ValueError, message):
                    FlowGraph(dag=dag)


if __name__ == "__main__":
    unittest.main()
