"""The doc_search graph (APP_DESIGN.md section 2.1): one sync job.

    front end --invoke--> chat --reply--> egress
    call edges (CALL -> SERVICE): chat -> index_tool, chat -> search_tool, chat -> status_tool
    regular links:
        index_tool --seed--> frontier --task--> fetch --page--> extract --chunks--> embed
        fetch --result--> frontier
        extract --links--> frontier

The crawl is a loop on regular links, so the graph allows loops. `embed` ends
the crawl: it records each embedded page in the progress database itself.

Each operator's ports come from its class's `@operator_ports`, so the graph
and the operators cannot disagree. Replicas are set on each operator's
`instance_policy` (section 2.7; see `OPERATORS`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Optional

from lumecode.test_apps.doc_search.chat_operator import ChatOperator
from lumecode.test_apps.doc_search.embed_operator import EmbedOperator
from lumecode.test_apps.doc_search.extract_operator import ExtractOperator
from lumecode.test_apps.doc_search.fetch_operator import FetchOperator
from lumecode.test_apps.doc_search.frontier_operator import FrontierOperator
from lumecode.test_apps.doc_search.index_tool_operator import IndexToolOperator
from lumecode.test_apps.doc_search.search_tool_operator import SearchToolOperator
from lumecode.test_apps.doc_search.status_tool_operator import StatusToolOperator
from lumesof.actgraph import (
    Graph,
    Operator,
    OperatorImageDescriptor,
    OperatorPortDescriptor,
    dag_pb2,
    graph_type,
    materialize,
)

CHAT = "chat"
INDEX_TOOL = "index-tool"
STATUS_TOOL = "status-tool"
SEARCH_TOOL = "search-tool"
FRONTIER = "frontier"
FETCH = "fetch"
EXTRACT = "extract"
EMBED = "embed"


@dataclass(frozen=True)
class OperatorSpec:
    operatorClass: type[Operator]
    replicas: int


#: Section 2.2's operators with their replica counts. Flow Server runs a fixed
#: number of replicas per operator: it refuses an `instance_policy` whose
#: minimum and maximum differ (`FlowGraph._validateOperatorInstancePolicy`), and
#: there is no autoscaler yet (open question 2).
OPERATORS: Mapping[str, OperatorSpec] = {
    CHAT: OperatorSpec(ChatOperator, 2),
    INDEX_TOOL: OperatorSpec(IndexToolOperator, 1),
    STATUS_TOOL: OperatorSpec(StatusToolOperator, 2),
    SEARCH_TOOL: OperatorSpec(SearchToolOperator, 2),
    FRONTIER: OperatorSpec(FrontierOperator, 1),
    FETCH: OperatorSpec(FetchOperator, 4),
    EXTRACT: OperatorSpec(ExtractOperator, 2),
    EMBED: OperatorSpec(EmbedOperator, 2),
}

#: (producer, producer port, consumer, consumer port) of every call edge and regular link.
CALL_EDGES = (
    (CHAT, "index", INDEX_TOOL, "index"),
    (CHAT, "search", SEARCH_TOOL, "search"),
    (CHAT, "status", STATUS_TOOL, "status"),
)
LINKS = (
    (INDEX_TOOL, "seed", FRONTIER, "seed"),
    (FRONTIER, "task", FETCH, "task"),
    (FETCH, "result", FRONTIER, "fetch_result"),
    (FETCH, "page", EXTRACT, "page"),
    (EXTRACT, "links", FRONTIER, "page_links"),
    (EXTRACT, "chunks", EMBED, "chunks"),
)


def operatorDescriptor(operatorClass: type[Operator], imageUrl: str) -> OperatorImageDescriptor:
    """The image descriptor of `operatorClass` at `imageUrl`, with the ports its `@operator_ports` declares."""

    ports = operatorClass.operatorPorts()
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=tuple(
            OperatorPortDescriptor(
                name=spec["name"],
                direction=direction,
                serializationFormat=spec["serialization_format_name"],
                typeUrl=spec["type_url"],
            )
            for direction, section in (("ingress", ports.ingress), ("egress", ports.egress))
            for spec in section.values()
        ),
        callPorts=tuple(_callPortEntry(spec) for spec in ports.call.values()),
        servicePorts=tuple(_callPortEntry(spec) for spec in ports.service.values()),
    )


def _callPortEntry(spec: Mapping) -> dict:
    entry: dict = {
        "name": spec["name"],
        **{
            payloadKey: {
                "serialization_format": spec[payloadKey]["serialization_format_name"],
                "type_url": spec[payloadKey]["type_url"],
            }
            for payloadKey in ("request", "response")
        },
    }
    if "description" in spec:
        entry["description"] = spec["description"]
    return entry


@graph_type("sync")
class DocSearchGraph(Graph):
    def __init__(
        self,
        *,
        images: Mapping[str, str],
        initArgs: Optional[Mapping[str, Mapping[str, str]]] = None,
    ) -> None:
        missing = sorted(set(OPERATORS) - set(images))
        if missing:
            raise ValueError(f"no image for operators {missing}")
        self._images = dict(images)
        self._initArgs = {name: dict(values) for name, values in (initArgs or {}).items()}
        unknown = sorted(set(self._initArgs) - set(OPERATORS))
        if unknown:
            raise ValueError(f"init args for unknown operators {unknown}")
        super().__init__()

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("doc-search")
        self.setAllowLoops(True)
        for name, spec in OPERATORS.items():
            self.createOperatorFromImageDescriptor(
                name=name,
                descriptor=operatorDescriptor(spec.operatorClass, self._images[name]),
                init_args=self._initArgs.get(name) or None,
            )
        self.setIngress(to={"operator_name": CHAT, "port_name": "request"}, linkName="chat-request")
        for fromName, fromPort, toName, toPort in CALL_EDGES + LINKS:
            self.connect(
                from_={"operator_name": fromName, "port_name": fromPort},
                to={"operator_name": toName, "port_name": toPort},
                linkName=f"{fromName}-{fromPort}-to-{toName}-{toPort}".replace("_", "-"),
            )
        self.setEgress(from_={"operator_name": CHAT, "port_name": "reply"}, linkName="chat-reply")
        return self.createDag()


def buildDag(
    *,
    images: Mapping[str, str],
    initArgs: Optional[Mapping[str, Mapping[str, str]]] = None,
) -> dag_pb2.Dag:
    """The sync DAG with each operator's replicas set on its `instance_policy` (APP_DESIGN.md section 2.7)."""

    dag = DocSearchGraph(images=images, initArgs=initArgs).materializeDag()
    for operator in dag.operators:
        spec = OPERATORS[operator.name]
        operator.instance_policy.num_min_instances = spec.replicas
        operator.instance_policy.num_max_instances = spec.replicas
    return dag
