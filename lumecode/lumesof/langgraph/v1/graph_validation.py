"""Checks how a DAG links the LangGraph operator's `reply` and `stream` ports.

LangGraph design §2: `reply` is `SYNC_RETRIEVER` in a sync graph and `REGULAR`
in an async graph; `reply` is on exactly one link, since every request gets
one reply; `stream` is always `REGULAR` and never on the `reply` link.
A sync caller matches one reply per call, so a stream record on the reply link
would be rejected as a second output.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.langgraph_operator import REPLY_PORT, STREAM_PORT
from lumesof.actgraph import dag_pb2


def _linkTypeName(linkType: int) -> str:
    return dag_pb2.Link.LinkType.Name(linkType)


def _firstProducerPort(link: dag_pb2.Link) -> tuple[str, str]:
    """The operator and port of the link's first producer, or ("", "") when it has none."""

    if not link.egress_endpoints:
        return ("", "")
    endpoint = link.egress_endpoints[0]
    endpointKind = endpoint.WhichOneof("endpoint")
    if endpointKind == "port":
        return (endpoint.port.operator, endpoint.port.port)
    if endpointKind == "subport":
        return (endpoint.subport.operator, f"{endpoint.subport.port}/{endpoint.subport.subport}")
    return ("", "")


def validateLangGraphLinks(dag: dag_pb2.Dag, operatorName: str) -> None:
    """Raise `ValueError` if `dag` links `operatorName`'s ports against design §2."""

    if dag.graph_type == dag_pb2.SYNC:
        replyLinkType = dag_pb2.Link.SYNC_RETRIEVER
    elif dag.graph_type == dag_pb2.ASYNC:
        replyLinkType = dag_pb2.Link.REGULAR
    else:
        raise ValueError(f"DAG '{dag.name}' has no graph type; cannot check LangGraph operator '{operatorName}'")
    if not any(operator.name == operatorName for operator in dag.operators):
        raise ValueError(f"DAG '{dag.name}' has no operator '{operatorName}'")

    replyLinks: set[str] = set()
    streamLinks: set[str] = set()
    for link in dag.links:
        egressOperator, egressPort = _firstProducerPort(link)
        if egressOperator != operatorName:
            continue
        if egressPort == REPLY_PORT:
            replyLinks.add(link.name)
            if link.link_type != replyLinkType:
                raise ValueError(
                    f"LangGraph operator '{operatorName}' port '{REPLY_PORT}' is on link '{link.name}' of type "
                    f"{_linkTypeName(link.link_type)}; {dag_pb2.GraphType.Name(dag.graph_type)} graphs need "
                    f"{_linkTypeName(replyLinkType)}"
                )
        elif egressPort == STREAM_PORT:
            streamLinks.add(link.name)
            if link.link_type != dag_pb2.Link.REGULAR:
                raise ValueError(
                    f"LangGraph operator '{operatorName}' port '{STREAM_PORT}' is on link '{link.name}' of type "
                    f"{_linkTypeName(link.link_type)}; it must be REGULAR"
                )
    if len(replyLinks) != 1:
        raise ValueError(
            f"LangGraph operator '{operatorName}' port '{REPLY_PORT}' must be on exactly one link; "
            f"it is on {sorted(replyLinks)}"
        )
    shared = sorted(replyLinks & streamLinks)
    if shared:
        raise ValueError(
            f"LangGraph operator '{operatorName}' port '{STREAM_PORT}' shares link(s) {shared} with port '{REPLY_PORT}'"
        )
