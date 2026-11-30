"""The tool-call smoke DAG, the requests the smoke test sends, and the checks on what comes back.

The DAG (ActGraph dataflow model section 7):

    sync injector -> agent.request          agent.reply -> sync retriever
    call edges:  agent.echo, sum.echo        -> echo.echo   (two callers)
                 agent.sum                   -> sum.sum
                 agent.hold                  -> hold.hold
                 agent.hold_status           -> hold.status
                 agent.cycle, cycle-b.next   -> cycle-a.serve (two callers)
                 cycle-a.next                -> cycle-b.serve
    events link: agent, sum, hold, cycle-a, cycle-b .events -> sink.events (five producers)

Every operator has one replica, so each SERVICE port has one slot (the
sidecar's default consumer `maxConcurrency`) and the cycle deadlocks on its
second call into cycle-a. `async_runScenario` sends each request once and
checks its reply; `verifyEvents` checks what the sink logged.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Iterable

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumecode.test_apps.tool_call_smoketest.tool_call_common import (
    AGENT_CYCLE_CALL_PORT,
    AGENT_ECHO_CALL_PORT,
    AGENT_HOLD_CALL_PORT,
    AGENT_HOLD_STATUS_CALL_PORT,
    AGENT_OPERATOR,
    AGENT_REPLY_PORT,
    AGENT_REQUEST_PORT,
    AGENT_SUM_CALL_PORT,
    CYCLE_A_OPERATOR,
    CYCLE_B_OPERATOR,
    CYCLE_NEXT_CALL_PORT,
    CYCLE_SERVICE_PORT,
    ECHO_OPERATOR,
    ECHO_SERVICE_PORT,
    EVENT_AGENT_REPLIED,
    EVENT_HOLD_STARTED,
    EVENT_OBSERVED_PREFIX,
    EVENT_SUM_SUMMED,
    EVENTS_PORT,
    HOLD_OPERATOR,
    HOLD_SERVICE_PORT,
    HOLD_STATUS_SERVICE_PORT,
    SINK_OPERATOR,
    SUM_ECHO_CALL_PORT,
    SUM_OPERATOR,
    SUM_SERVICE_PORT,
)
from lumesof.actgraph import dag_pb2, opnet_types_pb2

_REQUEST_TYPE_URL = f"type.googleapis.com/{pb.ToolCallRequest.DESCRIPTOR.full_name}"

# The frames a deadlock passes through, innermost first: the second call into
# cycle-a is the starved one, so cycle-b's frame sees the abort first.
EXPECTED_DEADLOCK_FRAMES = [CYCLE_B_OPERATOR, CYCLE_A_OPERATOR, AGENT_OPERATOR]
# The depth each cycle frame runs at: the agent calls cycle-a at depth 0.
_CYCLE_FRAME_DEPTHS = {CYCLE_A_OPERATOR: "0", CYCLE_B_OPERATOR: "1"}

_DEADLOCK = "DEADLOCK"
_CANCELLED = "CANCELLED"

EVENT_LINE = re.compile(
    r"tool call smoke event request=(\S+) source=(\S+) kind=(\S+) detail=(\S*) message_id=(\S+)"
)


@dataclass(frozen=True)
class SinkEvent:
    requestId: str
    source: str
    kind: str
    detail: str
    messageId: str


@dataclass
class Check:
    name: str
    failures: list[str] = field(default_factory=list)


@dataclass
class ScenarioResult:
    requests: list[pb.ToolCallRequest]
    replies: dict[str, pb.ToolCallReply]
    checks: list[Check]


def buildRequests(*, requestPrefix: str) -> list[pb.ToolCallRequest]:
    """Two requests, each run through the whole agent loop."""
    return [
        pb.ToolCallRequest(request_id=f"{requestPrefix}-0", text="hello tools", addends=[3, 4, 5]),
        pb.ToolCallRequest(request_id=f"{requestPrefix}-1", text="second request", addends=[10, -2, 7, 1]),
    ]


def buildSyncDag(*, images: dict[str, str]) -> dag_pb2.Dag:
    """The DAG above; `images` maps each operator name to its image reference."""

    def payload(messageType: Any) -> opnet_types_pb2.OpNetPayloadType:
        return opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=messageType.DESCRIPTOR.full_name,
        )

    def addOperator(name: str) -> dag_pb2.Operator:
        node = dag.operators.add()
        node.name = name
        node.image_url = images[name]
        node.instance_policy.num_min_instances = 1
        node.instance_policy.num_max_instances = 1
        return node

    def addPort(node: dag_pb2.Operator, name: str, direction: int, messageType: Any, response: Any = None) -> None:
        port = node.ports.add()
        port.name = name
        port.direction = direction
        port.payload_type.CopyFrom(payload(messageType))
        if response is not None:
            port.response_payload_type.CopyFrom(payload(response))

    def addLink(
        name: str,
        linkType: int,
        messageType: Any,
        *,
        producers: Iterable[tuple[str, str]] = (),
        consumer: tuple[str, str] = ("", ""),
    ) -> None:
        link = dag.links.add()
        link.name = name
        link.link_type = linkType
        for operatorName, portName in producers:
            link.egress_endpoints.add(port={"operator": operatorName, "port": portName})
        link.ingress_operator, link.ingress_port = consumer
        link.payload_type.CopyFrom(payload(messageType))

    ingress, egress = dag_pb2.Port.INGRESS, dag_pb2.Port.EGRESS
    call, service = dag_pb2.Port.CALL, dag_pb2.Port.SERVICE
    dag = dag_pb2.Dag()
    dag.name = "tool-call-smoketest-sync"
    dag.graph_type = dag_pb2.GraphType.SYNC

    agent = addOperator(AGENT_OPERATOR)
    addPort(agent, AGENT_REQUEST_PORT, ingress, pb.ToolCallRequest)
    addPort(agent, AGENT_REPLY_PORT, egress, pb.ToolCallReply)
    addPort(agent, EVENTS_PORT, egress, pb.ToolEvent)
    addPort(agent, AGENT_ECHO_CALL_PORT, call, pb.EchoMessage, pb.EchoMessage)
    addPort(agent, AGENT_SUM_CALL_PORT, call, pb.SumRequest, pb.SumResponse)
    addPort(agent, AGENT_HOLD_CALL_PORT, call, pb.HoldRequest, pb.HoldResponse)
    addPort(agent, AGENT_HOLD_STATUS_CALL_PORT, call, pb.HoldStatusRequest, pb.HoldStatusResponse)
    addPort(agent, AGENT_CYCLE_CALL_PORT, call, pb.CycleRequest, pb.CycleResponse)

    echo = addOperator(ECHO_OPERATOR)
    addPort(echo, ECHO_SERVICE_PORT, service, pb.EchoMessage, pb.EchoMessage)

    summer = addOperator(SUM_OPERATOR)
    addPort(summer, SUM_SERVICE_PORT, service, pb.SumRequest, pb.SumResponse)
    addPort(summer, SUM_ECHO_CALL_PORT, call, pb.EchoMessage, pb.EchoMessage)
    addPort(summer, EVENTS_PORT, egress, pb.ToolEvent)

    hold = addOperator(HOLD_OPERATOR)
    addPort(hold, HOLD_SERVICE_PORT, service, pb.HoldRequest, pb.HoldResponse)
    addPort(hold, HOLD_STATUS_SERVICE_PORT, service, pb.HoldStatusRequest, pb.HoldStatusResponse)
    addPort(hold, EVENTS_PORT, egress, pb.ToolEvent)

    for cycleName in (CYCLE_A_OPERATOR, CYCLE_B_OPERATOR):
        cycle = addOperator(cycleName)
        addPort(cycle, CYCLE_SERVICE_PORT, service, pb.CycleRequest, pb.CycleResponse)
        addPort(cycle, CYCLE_NEXT_CALL_PORT, call, pb.CycleRequest, pb.CycleResponse)
        addPort(cycle, EVENTS_PORT, egress, pb.ToolEvent)

    sink = addOperator(SINK_OPERATOR)
    addPort(sink, EVENTS_PORT, ingress, pb.ToolEvent)

    addLink("inject-request", dag_pb2.Link.SYNC_INJECTOR, pb.ToolCallRequest, consumer=(AGENT_OPERATOR, AGENT_REQUEST_PORT))
    addLink(
        "retrieve-reply", dag_pb2.Link.SYNC_RETRIEVER, pb.ToolCallReply, producers=[(AGENT_OPERATOR, AGENT_REPLY_PORT)]
    )
    addLink(
        "events",
        dag_pb2.Link.REGULAR,
        pb.ToolEvent,
        producers=[
            (AGENT_OPERATOR, EVENTS_PORT),
            (SUM_OPERATOR, EVENTS_PORT),
            (HOLD_OPERATOR, EVENTS_PORT),
            (CYCLE_A_OPERATOR, EVENTS_PORT),
            (CYCLE_B_OPERATOR, EVENTS_PORT),
        ],
        consumer=(SINK_OPERATOR, EVENTS_PORT),
    )
    addLink(
        "call-echo",
        dag_pb2.Link.CALL,
        pb.EchoMessage,
        producers=[(AGENT_OPERATOR, AGENT_ECHO_CALL_PORT), (SUM_OPERATOR, SUM_ECHO_CALL_PORT)],
        consumer=(ECHO_OPERATOR, ECHO_SERVICE_PORT),
    )
    addLink(
        "call-sum",
        dag_pb2.Link.CALL,
        pb.SumRequest,
        producers=[(AGENT_OPERATOR, AGENT_SUM_CALL_PORT)],
        consumer=(SUM_OPERATOR, SUM_SERVICE_PORT),
    )
    addLink(
        "call-hold",
        dag_pb2.Link.CALL,
        pb.HoldRequest,
        producers=[(AGENT_OPERATOR, AGENT_HOLD_CALL_PORT)],
        consumer=(HOLD_OPERATOR, HOLD_SERVICE_PORT),
    )
    addLink(
        "call-hold-status",
        dag_pb2.Link.CALL,
        pb.HoldStatusRequest,
        producers=[(AGENT_OPERATOR, AGENT_HOLD_STATUS_CALL_PORT)],
        consumer=(HOLD_OPERATOR, HOLD_STATUS_SERVICE_PORT),
    )
    addLink(
        "call-cycle-a",
        dag_pb2.Link.CALL,
        pb.CycleRequest,
        producers=[(AGENT_OPERATOR, AGENT_CYCLE_CALL_PORT), (CYCLE_B_OPERATOR, CYCLE_NEXT_CALL_PORT)],
        consumer=(CYCLE_A_OPERATOR, CYCLE_SERVICE_PORT),
    )
    addLink(
        "call-cycle-b",
        dag_pb2.Link.CALL,
        pb.CycleRequest,
        producers=[(CYCLE_A_OPERATOR, CYCLE_NEXT_CALL_PORT)],
        consumer=(CYCLE_B_OPERATOR, CYCLE_SERVICE_PORT),
    )
    dag.dag_ingress.operator = AGENT_OPERATOR
    dag.dag_ingress.port = AGENT_REQUEST_PORT
    dag.dag_egress.operator = AGENT_OPERATOR
    dag.dag_egress.port = AGENT_REPLY_PORT
    return dag


def verifyReply(request: pb.ToolCallRequest, reply: pb.ToolCallReply) -> list[str]:
    """Every way `reply` differs from what the agent loop must answer to `request`."""

    failures = [f"agent: {failure}" for failure in reply.failures]

    def expect(label: str, actual: Any, expected: Any) -> None:
        if actual != expected:
            failures.append(f"{label}: {actual!r}, expected {expected!r}")

    expect("request_id", reply.request_id, request.request_id)
    expect("echo_text", reply.echo_text, request.text)
    expect("sum", reply.sum, sum(request.addends))
    expect("cancel_kind", reply.cancel_kind, _CANCELLED)
    expect("cancel_error_class", reply.cancel_error_class, "PromiseFailedError")
    expect("deadlock_kind", reply.deadlock_kind, _DEADLOCK)
    expect("deadlock_error_class", reply.deadlock_error_class, "CallDeadlockError")
    expect("deadlock_frames", list(reply.deadlock_frames), EXPECTED_DEADLOCK_FRAMES)
    return failures


def expectedEvents(request: pb.ToolCallRequest) -> list[tuple[str, str, str]]:
    """The `(source, kind, detail)` of every event one request makes, each exactly once."""
    deadlocked = f"{EVENT_OBSERVED_PREFIX}{_DEADLOCK}"
    return sorted(
        [
            (AGENT_OPERATOR, EVENT_AGENT_REPLIED, ""),
            (SUM_OPERATOR, EVENT_SUM_SUMMED, str(sum(request.addends))),
            (HOLD_OPERATOR, EVENT_HOLD_STARTED, ""),
            (HOLD_OPERATOR, f"{EVENT_OBSERVED_PREFIX}{_CANCELLED}", ""),
            (CYCLE_A_OPERATOR, deadlocked, _CYCLE_FRAME_DEPTHS[CYCLE_A_OPERATOR]),
            (CYCLE_B_OPERATOR, deadlocked, _CYCLE_FRAME_DEPTHS[CYCLE_B_OPERATOR]),
        ]
    )


def parseEvents(messages: Iterable[str]) -> list[SinkEvent]:
    """The sink's events among log record `messages`, in order, duplicates included."""
    events = []
    for message in messages:
        match = EVENT_LINE.fullmatch(message)
        if match is not None:
            events.append(SinkEvent(*match.groups()))
    return events


def operatorLogMessages(logText: str) -> list[str]:
    """The `message` of every record in an operator's `operator.log`.

    `Operator.runMain` writes one JSON object per record to stdout, which the
    local executor streams into `operator.log`; a line that is not such an
    object (a banner, a traceback) has no message.
    """
    messages = []
    for line in logText.splitlines():
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if isinstance(record, dict) and isinstance(record.get("message"), str):
            messages.append(record["message"])
    return messages


def parseOperatorLog(logText: str) -> list[SinkEvent]:
    """The sink's events in `operator.log` text."""
    return parseEvents(operatorLogMessages(logText))


def eventsByRequest(events: Iterable[SinkEvent]) -> dict[str, list[tuple[str, str, str]]]:
    """Each request's distinct events, sorted. Delivery is at least once, so a
    redelivered event (same message id) counts once; a second event with
    another message id is a second publish and counts twice."""
    byMessageId: dict[str, SinkEvent] = {}
    for event in events:
        byMessageId.setdefault(event.messageId, event)
    grouped: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    for event in byMessageId.values():
        grouped[event.requestId].append((event.source, event.kind, event.detail))
    return {requestId: sorted(items) for requestId, items in grouped.items()}


def verifyEvents(requests: list[pb.ToolCallRequest], events: Iterable[SinkEvent]) -> list[str]:
    """Every way the sink's events differ from exactly one of each expected event per request."""
    grouped = eventsByRequest(events)
    failures: list[str] = []
    for request in requests:
        actual = grouped.pop(request.request_id, [])
        expected = expectedEvents(request)
        if actual != expected:
            failures.append(f"request {request.request_id}: events {actual}, expected {expected}")
    for requestId, items in sorted(grouped.items()):
        failures.append(f"events for a request that was not sent: {requestId}: {items}")
    return failures


def hasEveryEvent(requests: list[pb.ToolCallRequest], events: Iterable[SinkEvent]) -> bool:
    """Whether the sink has logged at least every expected event; used to wait for it."""
    grouped = eventsByRequest(events)
    return all(set(expectedEvents(request)) <= set(grouped.get(request.request_id, [])) for request in requests)


async def async_call(syncClient: Any, request: pb.ToolCallRequest, *, timeoutMs: int) -> pb.ToolCallReply:
    """Sends one request once and returns its reply."""
    payload = await syncClient.async_call(
        payload=request.SerializeToString(),
        payloadTypeUrl=_REQUEST_TYPE_URL,
        payloadSerializationFormat=int(opnet_types_pb2.OpNetPayloadType.PROTO),
        timeoutMs=timeoutMs,
    )
    reply = pb.ToolCallReply()
    reply.ParseFromString(payload)
    return reply


async def async_runScenario(syncClient: Any, *, requestPrefix: str, timeoutMs: int) -> ScenarioResult:
    """Sends each request once, in turn, and checks its reply; a call that raises fails its check."""
    requests = buildRequests(requestPrefix=requestPrefix)
    replies: dict[str, pb.ToolCallReply] = {}
    checks: list[Check] = []
    for request in requests:
        check = Check(f"request {request.request_id}: echo, nested sum, cancel and deadlock")
        checks.append(check)
        try:
            reply = await async_call(syncClient, request, timeoutMs=timeoutMs)
        except Exception as exc:  # noqa: BLE001 - every call failure is a test failure
            check.failures.append(f"call failed: {type(exc).__name__}: {exc}")
            continue
        replies[request.request_id] = reply
        check.failures.extend(verifyReply(request, reply))
    return ScenarioResult(requests=requests, replies=replies, checks=checks)
