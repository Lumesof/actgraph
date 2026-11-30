"""The tool-call smoke DAG against Flow Server's DAG validator and the operators' own port
declarations, and the checks `smoke_flow` makes on replies and sink events."""

from __future__ import annotations

import json
import logging
import unittest
from typing import Any

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumecode.test_apps.tool_call_smoketest.agent_operator import AgentOperator
from lumecode.test_apps.tool_call_smoketest.cycle_a_operator import CycleAOperator
from lumecode.test_apps.tool_call_smoketest.cycle_b_operator import CycleBOperator
from lumecode.test_apps.tool_call_smoketest.echo_operator import EchoOperator
from lumecode.test_apps.tool_call_smoketest.hold_operator import HoldOperator
from lumecode.test_apps.tool_call_smoketest.sink_operator import SinkOperator
from lumecode.test_apps.tool_call_smoketest.smoke_flow import (
    EXPECTED_DEADLOCK_FRAMES,
    SinkEvent,
    async_runScenario,
    buildRequests,
    buildSyncDag,
    expectedEvents,
    hasEveryEvent,
    parseEvents,
    parseOperatorLog,
    verifyEvents,
    verifyReply,
)
from lumecode.test_apps.tool_call_smoketest.sum_operator import SumOperator
from lumecode.test_apps.tool_call_smoketest.tool_call_common import appendFrame, framesOf
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumesof.actgraph import dag_pb2

_OPERATOR_CLASSES = {
    "agent": AgentOperator,
    "echo": EchoOperator,
    "sum": SumOperator,
    "hold": HoldOperator,
    "cycle-a": CycleAOperator,
    "cycle-b": CycleBOperator,
    "sink": SinkOperator,
}
_IMAGES = {name: f"registry.local/tool-call-smoke-{name}@sha256:{'0' * 64}" for name in _OPERATOR_CLASSES}


def _correctReply(request: pb.ToolCallRequest) -> pb.ToolCallReply:
    return pb.ToolCallReply(
        request_id=request.request_id,
        echo_text=request.text,
        sum=sum(request.addends),
        cancel_kind="CANCELLED",
        cancel_error_class="PromiseFailedError",
        deadlock_kind="DEADLOCK",
        deadlock_error_class="CallDeadlockError",
        deadlock_frames=EXPECTED_DEADLOCK_FRAMES,
    )


def _sinkLines(request: pb.ToolCallRequest, *, idPrefix: str = "m") -> list[str]:
    """The sink's log lines for every expected event of `request`, as `SinkOperator` writes them."""
    return [
        f"tool call smoke event request={request.request_id} source={source} kind={kind} "
        f"detail={detail} message_id={idPrefix}-{request.request_id}-{index}"
        for index, (source, kind, detail) in enumerate(expectedEvents(request))
    ]


def _typeName(typeUrl: str) -> str:
    """The message name of a type URL: the SDK canonicalizes to `type.googleapis.com/<name>`, the DAG names it bare."""
    return typeUrl.removeprefix("type.googleapis.com/")


def _declaredPorts(operatorClass: Any) -> set[tuple[str, int, str, str]]:
    """`(port, direction, request type, response type)` for each port the class declares."""
    ports = operatorClass.operatorPorts()
    declared = set()
    for direction, section in ((dag_pb2.Port.INGRESS, ports.ingress), (dag_pb2.Port.EGRESS, ports.egress)):
        declared |= {(name, direction, _typeName(spec["type_url"]), "") for name, spec in section.items()}
    for direction, section in ((dag_pb2.Port.CALL, ports.call), (dag_pb2.Port.SERVICE, ports.service)):
        declared |= {
            (name, direction, _typeName(spec["request"]["type_url"]), _typeName(spec["response"]["type_url"]))
            for name, spec in section.items()
        }
    return declared


class SmokeDagTests(unittest.TestCase):
    def test_dagPassesFlowServersValidatorWithoutLoops(self) -> None:
        graph = FlowGraph(dag=buildSyncDag(images=_IMAGES))

        # SubmitJob runs this check; call cycles are not graph loops (dataflow model §7.1).
        self.assertFalse(graph.validate(allowLoop=False))
        # Tools reached only by calls launch at level 0, with no launch order.
        levels = graph.buildBfsLevels()
        logging.info(f"launch levels: {levels}")
        self.assertEqual(sorted(name for level in levels for name in level), sorted(_OPERATOR_CLASSES))

    def test_dagPortsAreExactlyThoseEachOperatorDeclares(self) -> None:
        dag = buildSyncDag(images=_IMAGES)

        self.assertEqual({operator.name for operator in dag.operators}, set(_OPERATOR_CLASSES))
        for operator in dag.operators:
            with self.subTest(operator=operator.name):
                dagPorts = {
                    (port.name, port.direction, port.payload_type.type_url, port.response_payload_type.type_url)
                    for port in operator.ports
                }
                self.assertEqual(dagPorts, _declaredPorts(_OPERATOR_CLASSES[operator.name]))
                self.assertEqual(
                    (operator.instance_policy.num_min_instances, operator.instance_policy.num_max_instances), (1, 1)
                )

    def test_eventsLinkHasEveryEmitterAsAProducerAndEachServicePortOneCallEdge(self) -> None:
        dag = buildSyncDag(images=_IMAGES)
        links = {link.name: link for link in dag.links}

        events = links["events"]
        self.assertEqual(events.link_type, dag_pb2.Link.REGULAR)
        self.assertEqual(
            {endpoint.port.operator for endpoint in events.egress_endpoints},
            {name for name, cls in _OPERATOR_CLASSES.items() if "events" in cls.operatorPorts().egress},
        )
        callEdges = {
            (link.ingress_operator, link.ingress_port): sorted(
                (endpoint.port.operator, endpoint.port.port) for endpoint in link.egress_endpoints
            )
            for link in dag.links
            if link.link_type == dag_pb2.Link.CALL
        }
        self.assertEqual(
            callEdges,
            {
                ("echo", "echo"): [("agent", "echo"), ("sum", "echo")],
                ("sum", "sum"): [("agent", "sum")],
                ("hold", "hold"): [("agent", "hold")],
                ("hold", "status"): [("agent", "hold_status")],
                ("cycle-a", "serve"): [("agent", "cycle"), ("cycle-b", "next")],
                ("cycle-b", "serve"): [("cycle-a", "next")],
            },
        )


class ReplyAndEventCheckTests(unittest.TestCase):
    def setUp(self) -> None:
        self.requests = buildRequests(requestPrefix="unit")

    def test_correctReplyPasses(self) -> None:
        for request in self.requests:
            self.assertEqual(verifyReply(request, _correctReply(request)), [])

    def test_eachWrongReplyFieldFails(self) -> None:
        request = self.requests[0]
        cases = {
            "echo_text": {"echo_text": "other"},
            "sum": {"sum": sum(request.addends) + 1},
            "cancel_kind": {"cancel_kind": "APPLICATION"},
            "deadlock_kind": {"deadlock_kind": "DROPPED"},
            "deadlock_error_class": {"deadlock_error_class": "PromiseFailedError"},
        }
        for label, override in cases.items():
            with self.subTest(field=label):
                reply = _correctReply(request)
                for name, value in override.items():
                    setattr(reply, name, value)
                failures = verifyReply(request, reply)
                self.assertEqual(len(failures), 1, failures)
                self.assertTrue(failures[0].startswith(f"{label}:"), failures)

    def test_aMissingDeadlockFrameAndAnAgentFailureFail(self) -> None:
        request = self.requests[0]
        reply = _correctReply(request)
        del reply.deadlock_frames[0]
        reply.failures.append("hold call answered before it was cancelled")

        self.assertEqual(
            verifyReply(request, reply),
            [
                "agent: hold call answered before it was cancelled",
                f"deadlock_frames: {EXPECTED_DEADLOCK_FRAMES[1:]!r}, expected {EXPECTED_DEADLOCK_FRAMES!r}",
            ],
        )

    def test_framesRoundTripThroughTheErrorMessage(self) -> None:
        message = appendFrame(appendFrame("call was aborted by the deadlock detector", "cycle-b"), "cycle-a")

        self.assertEqual(framesOf(message), ["cycle-b", "cycle-a"])
        self.assertEqual(framesOf("call was aborted by the deadlock detector"), [])

    def test_sinkEventsOfEveryRequestPassAndRedeliveriesCountOnce(self) -> None:
        lines = [line for request in self.requests for line in _sinkLines(request)]
        # A redelivery logs the same message id again.
        lines.append(lines[0])
        events = parseEvents(lines)

        self.assertEqual(len(events), sum(len(expectedEvents(request)) for request in self.requests) + 1)
        self.assertTrue(hasEveryEvent(self.requests, events))
        self.assertEqual(verifyEvents(self.requests, events), [])

    def test_aSecondPublishOfAnEventFails(self) -> None:
        request = self.requests[0]
        lines = _sinkLines(request) + _sinkLines(self.requests[1])
        # The same event under another message id: the call or activation ran again.
        lines.append(_sinkLines(request, idPrefix="again")[0])

        failures = verifyEvents(self.requests, parseEvents(lines))

        self.assertEqual(len(failures), 1, failures)
        self.assertTrue(failures[0].startswith(f"request {request.request_id}: events"), failures)

    def test_aMissingFrameEventFailsAndIsNotYetComplete(self) -> None:
        request = self.requests[0]
        lines = [line for line in _sinkLines(request) if "source=cycle-b" not in line]
        lines += _sinkLines(self.requests[1])
        events = parseEvents(lines)

        self.assertFalse(hasEveryEvent(self.requests, events))
        self.assertEqual(len(verifyEvents(self.requests, events)), 1)

    def test_operatorLogJsonLinesYieldTheMessageIdAndNothingAfterIt(self) -> None:
        request = self.requests[0]
        (line,) = _sinkLines(request)[:1]
        # `Operator.runMain` writes one JSON object per record; attributes follow `message`.
        logText = "\n".join(
            [
                "not json: an operator's startup banner",
                json.dumps({"severity": "INFO", "message": "sink ready", "service.name": "sink"}),
                json.dumps({"severity": "INFO", "message": line, "service.name": "sink", "attempt": 2}),
            ]
        )

        (event,) = parseOperatorLog(logText)

        self.assertEqual(event, parseEvents([line])[0])
        self.assertEqual(event.messageId, f"m-{request.request_id}-0")

    def test_eventForAnUnsentRequestFails(self) -> None:
        lines = [line for request in self.requests for line in _sinkLines(request)]
        stray = SinkEvent(requestId="stray", source="agent", kind="replied", detail="", messageId="m-stray")

        failures = verifyEvents(self.requests, [*parseEvents(lines), stray])

        self.assertEqual(failures, ["events for a request that was not sent: stray: [('agent', 'replied', '')]"])


class _FailingSyncClient:
    """A sync client whose every call times out, as a job's does when no reply comes."""

    def __init__(self) -> None:
        self.requests: list[pb.ToolCallRequest] = []

    async def async_call(self, **kwargs: Any) -> bytes:
        request = pb.ToolCallRequest()
        request.ParseFromString(kwargs["payload"])
        self.requests.append(request)
        raise TimeoutError(f"no reply after {kwargs['timeoutMs']} ms")


class ScenarioTests(unittest.IsolatedAsyncioTestCase):
    async def test_callThatRaisesFailsItsRequestsCheckAndTheNextRequestIsStillSent(self) -> None:
        syncClient = _FailingSyncClient()

        result = await async_runScenario(syncClient, requestPrefix="failing", timeoutMs=5)

        self.assertEqual([request.request_id for request in syncClient.requests], ["failing-0", "failing-1"])
        self.assertEqual(result.replies, {})
        self.assertEqual(
            [check.failures for check in result.checks],
            [["call failed: TimeoutError: no reply after 5 ms"]] * 2,
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
