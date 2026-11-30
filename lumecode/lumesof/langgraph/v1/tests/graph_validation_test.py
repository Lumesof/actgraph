"""`validateLangGraphLinks` checks the DAG the SDK's `Graph` builds (design §2)."""

from __future__ import annotations

import logging
import unittest
from typing import Optional

from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.graph_validation import validateLangGraphLinks
from lumesof.actgraph import (
    Graph,
    OperatorImageDescriptor,
    OperatorPortDescriptor,
    dag_pb2,
    graph_type,
    materialize,
)

_AGENT = "agent"
_SINK = "sink"


def _port(name: str, direction: str, messageType) -> OperatorPortDescriptor:
    return OperatorPortDescriptor(
        name=name,
        direction=direction,
        serializationFormat="PROTO",
        typeUrl=messageType.DESCRIPTOR.full_name,
    )


class _LangGraphTopology(Graph):
    """Links the agent's `reply` and `stream` to the graph egress, to a sink, or not at all."""

    def __init__(self, *, replyTo: Optional[str], streamTo: Optional[str]) -> None:
        super().__init__()
        self._replyTo = replyTo
        self._streamTo = streamTo

    def _build(self) -> dag_pb2.Dag:
        self.setDagName("langgraph-validation")
        self.createOperatorFromImageDescriptor(
            name=_AGENT,
            descriptor=OperatorImageDescriptor(
                imageUrl=f"example.invalid/langgraph-agent@sha256:{'a' * 64}",
                ports=(
                    _port("request", "ingress", envelope.LangGraphRequest),
                    _port("reply", "egress", envelope.LangGraphReply),
                    _port("stream", "egress", envelope.LangGraphStreamRecord),
                ),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name=_SINK,
            descriptor=OperatorImageDescriptor(
                imageUrl=f"example.invalid/langgraph-sink@sha256:{'b' * 64}",
                ports=(
                    _port("reply_in", "ingress", envelope.LangGraphReply),
                    _port("stream_in", "ingress", envelope.LangGraphStreamRecord),
                    _port("out", "egress", envelope.LangGraphReply),
                ),
            ),
        )
        self.setIngress(to={"operator_name": _AGENT, "port_name": "request"})
        if self._replyTo is not None:
            self._route(port="reply", sinkPort="reply_in", where=self._replyTo)
        if self._streamTo is not None:
            self._route(port="stream", sinkPort="stream_in", where=self._streamTo)
        if self.graphType() == "sync" and self._replyTo != "egress":
            self.setEgress(from_={"operator_name": _SINK, "port_name": "out"})
        return self.createDag()

    def _route(self, *, port: str, sinkPort: str, where: str) -> None:
        if where == "egress":
            self.setEgress(from_={"operator_name": _AGENT, "port_name": port})
        else:
            self.connect(
                from_={"operator_name": _AGENT, "port_name": port},
                to={"operator_name": _SINK, "port_name": sinkPort},
            )


@graph_type("sync")
class _SyncTopology(_LangGraphTopology):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        return self._build()


@graph_type("async")
class _AsyncTopology(_LangGraphTopology):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        return self._build()


def _linkFrom(dag: dag_pb2.Dag, port: str) -> dag_pb2.Link:
    (link,) = [
        link
        for link in dag.links
        if link.egress_endpoints
        and (link.egress_endpoints[0].port.operator, link.egress_endpoints[0].port.port) == (_AGENT, port)
    ]
    return link


class GraphValidationTest(unittest.TestCase):
    def test_syncGraphWithReplyOnSyncRetrieverPasses(self) -> None:
        dag = _SyncTopology(replyTo="egress", streamTo="sink").materializeDag()
        self.assertEqual(_linkFrom(dag, "reply").link_type, dag_pb2.Link.SYNC_RETRIEVER)
        self.assertEqual(_linkFrom(dag, "stream").link_type, dag_pb2.Link.REGULAR)
        validateLangGraphLinks(dag, _AGENT)

    def test_asyncGraphWithReplyOnRegularPasses(self) -> None:
        dag = _AsyncTopology(replyTo="sink", streamTo="sink").materializeDag()
        self.assertEqual(_linkFrom(dag, "reply").link_type, dag_pb2.Link.REGULAR)
        validateLangGraphLinks(dag, _AGENT)

    def test_graphWithoutStreamPasses(self) -> None:
        validateLangGraphLinks(_SyncTopology(replyTo="egress", streamTo=None).materializeDag(), _AGENT)
        validateLangGraphLinks(_AsyncTopology(replyTo="sink", streamTo=None).materializeDag(), _AGENT)

    def test_streamOnSyncRetrieverFails(self) -> None:
        dag = _SyncTopology(replyTo="sink", streamTo="egress").materializeDag()
        # Make reply correct so only the stream link is wrong.
        _linkFrom(dag, "reply").link_type = dag_pb2.Link.SYNC_RETRIEVER
        self.assertEqual(_linkFrom(dag, "stream").link_type, dag_pb2.Link.SYNC_RETRIEVER)
        with self.assertRaisesRegex(ValueError, r"'agent' port 'stream' .* SYNC_RETRIEVER; it must be REGULAR"):
            validateLangGraphLinks(dag, _AGENT)

    def test_replyOnRegularInSyncGraphFails(self) -> None:
        dag = _SyncTopology(replyTo="sink", streamTo=None).materializeDag()
        with self.assertRaisesRegex(ValueError, r"'agent' port 'reply' .* REGULAR; SYNC graphs need SYNC_RETRIEVER"):
            validateLangGraphLinks(dag, _AGENT)

    def test_replyOnSyncRetrieverInAsyncGraphFails(self) -> None:
        # The SDK refuses `setEgress` on an async graph, so the link is edited.
        dag = _AsyncTopology(replyTo="sink", streamTo=None).materializeDag()
        _linkFrom(dag, "reply").link_type = dag_pb2.Link.SYNC_RETRIEVER
        with self.assertRaisesRegex(
            ValueError, r"'agent' port 'reply' .* SYNC_RETRIEVER; ASYNC graphs need REGULAR"
        ):
            validateLangGraphLinks(dag, _AGENT)

    def test_streamSharingTheReplyLinkFails(self) -> None:
        # Each SDK link has one producer, so a shared link only comes from a
        # DAG built by hand.
        dag = _AsyncTopology(replyTo="sink", streamTo=None).materializeDag()
        shared = dag.links.add()
        shared.CopyFrom(_linkFrom(dag, "reply"))
        shared.egress_endpoints[0].port.port = "stream"
        with self.assertRaisesRegex(ValueError, r"'agent' port 'stream' shares link"):
            validateLangGraphLinks(dag, _AGENT)

    def test_syncGraphWithReplyUnlinkedFails(self) -> None:
        dag = _SyncTopology(replyTo=None, streamTo="sink").materializeDag()
        with self.assertRaisesRegex(ValueError, r"'agent' port 'reply' must be on exactly one link; it is on \[\]"):
            validateLangGraphLinks(dag, _AGENT)

    def test_asyncGraphWithReplyUnlinkedFails(self) -> None:
        dag = _AsyncTopology(replyTo=None, streamTo="sink").materializeDag()
        with self.assertRaisesRegex(ValueError, r"'agent' port 'reply' must be on exactly one link; it is on \[\]"):
            validateLangGraphLinks(dag, _AGENT)

    def test_replyOnTwoLinksFails(self) -> None:
        # Each SDK port has one link, so a second one only comes from a DAG
        # built by hand.
        dag = _AsyncTopology(replyTo="sink", streamTo=None).materializeDag()
        second = dag.links.add()
        second.CopyFrom(_linkFrom(dag, "reply"))
        second.name = f"{second.name}-2"
        with self.assertRaisesRegex(ValueError, r"'agent' port 'reply' must be on exactly one link"):
            validateLangGraphLinks(dag, _AGENT)

    def test_unknownOperatorFails(self) -> None:
        dag = _SyncTopology(replyTo="egress", streamTo=None).materializeDag()
        with self.assertRaisesRegex(ValueError, r"no operator 'missing'"):
            validateLangGraphLinks(dag, "missing")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
