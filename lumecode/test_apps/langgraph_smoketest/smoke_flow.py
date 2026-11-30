"""The LangGraph smoke DAG, the requests the smoke test sends, and the checks on the replies.

The DAG is entrypoint -> LangGraph operator -> sync reply, with the operator's
`stream` port linked to a sink; the LangGraph operator declares the `threads`
KV store. `async_runScenario` sends, on one thread: an input that interrupts,
its resume, and a later input that runs from the resumed checkpoint. On a
second thread it sends two inputs at once: each is answered COMPLETED or busy
(CONFLICT), at least one COMPLETED. Ingress deliveries are serialized on a
replica, so with one replica the second queues behind the first and completes;
busy is answered only when a request reaches another replica while the thread
runs (LangGraph design §6). Each reply is checked against the
same graph run in process with `InMemorySaver`.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Any

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from lumecode.test_apps.langgraph_smoketest.smoke_graph import ASK_MODE, LEAVES, SLEEP_MODE_PREFIX, buildGraph
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.graph_validation import validateLangGraphLinks
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumesof.actgraph import dag_pb2, opnet_types_pb2

ENTRYPOINT_OPERATOR = "entrypoint"
LANGGRAPH_OPERATOR = "langgraph"
SINK_OPERATOR = "sink"
SINK_PORT = "records"
# Threads live in the operator's `threads` KV store, which every replica
# shares; one replica keeps the smoke run small.
LANGGRAPH_REPLICAS = 1

MAIN_INPUT = {"run": "main", "mode": ASK_MODE}
RESUME_VALUE = "yes"
LATER_INPUT = {"run": "later", "mode": "auto"}
# `left` sleeps this long, so the second of two requests sent at once finds the thread busy.
CONFLICT_LEAF_SECONDS = 5
CONFLICT_INPUT = {"run": "conflict", "mode": f"{SLEEP_MODE_PREFIX}{CONFLICT_LEAF_SECONDS}"}

# The reply status of each run on the main thread, in order; each run's last stream record is `terminal` with it.
MAIN_THREAD_TERMINALS = (
    "LANGGRAPH_REPLY_STATUS_INTERRUPTED",
    "LANGGRAPH_REPLY_STATUS_COMPLETED",
    "LANGGRAPH_REPLY_STATUS_COMPLETED",
)

# How many times a sequential request is sent while its thread is busy.
_BUSY_TRIES = 10

_REQUEST_TYPE_URL = f"type.googleapis.com/{envelope.LangGraphRequest.DESCRIPTOR.full_name}"
_SERDE = StrictSerializer()


def encodeValue(value: Any) -> envelope.LangGraphValue:
    valueType, data = _SERDE.dumps_typed(value)
    return envelope.LangGraphValue(type=valueType, data=data)


def decodeValue(value: envelope.LangGraphValue) -> Any:
    return _SERDE.loads_typed((value.type, value.data))


@dataclass
class Check:
    name: str
    failures: list[str] = field(default_factory=list)


@dataclass
class ScenarioResult:
    mainThreadId: str
    conflictThreadId: str
    checks: list[Check]
    # How many of the two requests at once on the conflict thread completed.
    conflictCompleted: int = 0


@dataclass(frozen=True)
class InProcessRun:
    interrupts: list[Any]
    resumed: dict[str, Any]
    later: dict[str, Any]


def runInProcess() -> InProcessRun:
    """The main thread's three requests, run in this process on `InMemorySaver`."""

    graph = buildGraph().compile(checkpointer=InMemorySaver())
    # A new thread id per call, so the leaves' run counts start at 1.
    config = {"configurable": {"thread_id": f"in-process-{uuid.uuid4().hex}"}}
    graph.invoke(MAIN_INPUT, config)
    interrupted = graph.get_state(config)
    resumed = graph.invoke(Command(resume=RESUME_VALUE), config)
    later = graph.invoke(LATER_INPUT, config)
    return InProcessRun(interrupts=[item.value for item in interrupted.interrupts], resumed=resumed, later=later)


def buildSyncDag(*, entrypointImage: str, langgraphImage: str, sinkImage: str) -> dag_pb2.Dag:
    """entrypoint -> LangGraph operator (the sync reply), whose `stream` goes to the sink."""

    def payload(messageType: Any) -> opnet_types_pb2.OpNetPayloadType:
        return opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=messageType.DESCRIPTOR.full_name,
        )

    def addOperator(name: str, image: str, ports: list[tuple[str, int, Any]]) -> dag_pb2.Operator:
        node = dag.operators.add()
        node.name = name
        node.image_url = image
        for portName, direction, messageType in ports:
            port = node.ports.add()
            port.name = portName
            port.direction = direction
            port.payload_type.CopyFrom(payload(messageType))
        return node

    def addLink(name: str, linkType: int, messageType: Any, *, egress=("", ""), ingress=("", "")) -> None:
        link = dag.links.add()
        link.name = name
        link.link_type = linkType
        if egress[0]:
            link.egress_endpoints.add(port={"operator": egress[0], "port": egress[1]})
        link.ingress_operator, link.ingress_port = ingress
        link.payload_type.CopyFrom(payload(messageType))

    ingress, egress = dag_pb2.Port.INGRESS, dag_pb2.Port.EGRESS
    dag = dag_pb2.Dag()
    dag.name = "langgraph-smoketest-sync"
    dag.graph_type = dag_pb2.GraphType.SYNC
    addOperator(
        ENTRYPOINT_OPERATOR,
        entrypointImage,
        [("input", ingress, envelope.LangGraphRequest), ("request", egress, envelope.LangGraphRequest)],
    )
    langgraph = addOperator(
        LANGGRAPH_OPERATOR,
        langgraphImage,
        [
            ("request", ingress, envelope.LangGraphRequest),
            ("reply", egress, envelope.LangGraphReply),
            ("stream", egress, envelope.LangGraphStreamRecord),
        ],
    )
    langgraph.kv_stores.append("threads")
    langgraph.instance_policy.num_min_instances = LANGGRAPH_REPLICAS
    langgraph.instance_policy.num_max_instances = LANGGRAPH_REPLICAS
    addOperator(SINK_OPERATOR, sinkImage, [(SINK_PORT, ingress, envelope.LangGraphStreamRecord)])
    addLink(
        "inject-input", dag_pb2.Link.SYNC_INJECTOR, envelope.LangGraphRequest, ingress=(ENTRYPOINT_OPERATOR, "input")
    )
    addLink(
        "entrypoint-to-langgraph",
        dag_pb2.Link.REGULAR,
        envelope.LangGraphRequest,
        egress=(ENTRYPOINT_OPERATOR, "request"),
        ingress=(LANGGRAPH_OPERATOR, "request"),
    )
    addLink("retrieve-reply", dag_pb2.Link.SYNC_RETRIEVER, envelope.LangGraphReply, egress=(LANGGRAPH_OPERATOR, "reply"))
    addLink(
        "langgraph-to-sink",
        dag_pb2.Link.REGULAR,
        envelope.LangGraphStreamRecord,
        egress=(LANGGRAPH_OPERATOR, "stream"),
        ingress=(SINK_OPERATOR, SINK_PORT),
    )
    dag.dag_ingress.operator = ENTRYPOINT_OPERATOR
    dag.dag_ingress.port = "input"
    dag.dag_egress.operator = LANGGRAPH_OPERATOR
    dag.dag_egress.port = "reply"
    validateLangGraphLinks(dag, LANGGRAPH_OPERATOR)
    return dag


async def async_call(syncClient: Any, request: envelope.LangGraphRequest, *, timeoutMs: int) -> envelope.LangGraphReply:
    """Sends one request once and returns its reply."""

    payload = await syncClient.async_call(
        payload=request.SerializeToString(),
        payloadTypeUrl=_REQUEST_TYPE_URL,
        payloadSerializationFormat=int(opnet_types_pb2.OpNetPayloadType.PROTO),
        timeoutMs=timeoutMs,
    )
    reply = envelope.LangGraphReply()
    reply.ParseFromString(payload)
    return reply


def _statusName(reply: envelope.LangGraphReply) -> str:
    return envelope.LangGraphReplyStatus.Name(reply.status)


def _expectStatus(check: Check, label: str, reply: envelope.LangGraphReply, status: int) -> bool:
    if reply.status == status:
        return True
    check.failures.append(f"{label}: status {_statusName(reply)}, expected {envelope.LangGraphReplyStatus.Name(status)}: {reply}")
    return False


def _expectOutput(check: Check, label: str, reply: envelope.LangGraphReply, expected: Any) -> None:
    if not _expectStatus(check, label, reply, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED):
        return
    actual = decodeValue(reply.output)
    if actual != expected:
        check.failures.append(f"{label}: output {actual!r}, expected the in-process output {expected!r}")


def _expectLeavesRanOnce(check: Check, label: str, reply: envelope.LangGraphReply | None, run: str) -> None:
    if reply is None:
        check.failures.append(f"{label}: no reply to read")
        return
    if reply.status != envelope.LANGGRAPH_REPLY_STATUS_COMPLETED:
        check.failures.append(f"{label}: no output to read, status {_statusName(reply)}")
        return
    trail = decodeValue(reply.output).get("trail", [])
    entries = sorted(entry for entry in trail if entry.split(":")[1:2] == [run])
    expected = sorted(f"{leaf}:{run}:1" for leaf in LEAVES)
    if entries != expected:
        check.failures.append(f"{label}: leaf entries {entries}, expected {expected}")


def _isBusy(reply: envelope.LangGraphReply) -> bool:
    """A busy answer: the thread is still held by a request whose reply has
    gone out but whose release has not landed yet (LangGraph design §6)."""
    return (
        reply.status == envelope.LANGGRAPH_REPLY_STATUS_FAILED
        and reply.error.code == envelope.LANGGRAPH_ERROR_CODE_CONFLICT
        and "is running" in reply.error.message
    )


async def _async_callOrFail(
    syncClient: Any,
    check: Check,
    label: str,
    request: envelope.LangGraphRequest,
    *,
    timeoutMs: int,
    retryBusy: bool = False,
) -> envelope.LangGraphReply | None:
    """Sends one request. With `retryBusy`, a busy answer is sent again with a
    growing backoff, a bounded number of times. A call that raises is a
    failure of `check`, and the reply is None."""

    delay = 0.2
    for attempt in range(_BUSY_TRIES):
        try:
            reply = await async_call(syncClient, request, timeoutMs=timeoutMs)
        except Exception as exc:  # noqa: BLE001 - every call failure is a test failure
            check.failures.append(f"{label}: call failed: {type(exc).__name__}: {exc}")
            return None
        if not retryBusy or not _isBusy(reply) or attempt == _BUSY_TRIES - 1:
            return reply
        await asyncio.sleep(delay)
        delay = min(delay * 2, 5.0)
    return reply


async def async_runScenario(syncClient: Any, *, threadPrefix: str, timeoutMs: int) -> ScenarioResult:
    """Sends every request of the smoke test and returns one check per assertion.

    A request whose call raises fails its check; a check that needs a missing
    reply fails too.
    """

    mainThread = f"{threadPrefix}-main"
    conflictThread = f"{threadPrefix}-conflict"
    expected = runInProcess()

    interruptCheck = Check("input that interrupts is answered INTERRUPTED with the in-process interrupt")
    first = await _async_callOrFail(
        syncClient,
        interruptCheck,
        "first",
        envelope.LangGraphRequest(thread_id=mainThread, input=encodeValue(MAIN_INPUT)),
        timeoutMs=timeoutMs,
    )
    if first is not None and _expectStatus(
        interruptCheck, "first", first, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED
    ):
        interrupts = [decodeValue(item.value) for item in first.interrupts.items]
        if interrupts != expected.interrupts:
            interruptCheck.failures.append(f"first: interrupts {interrupts}, expected {expected.interrupts}")

    resumeCheck = Check("resume completes with the in-process output")
    laterCheck = Check("a later input on the resumed thread completes with the in-process output")
    resumed = later = None
    if first is None:
        resumeCheck.failures.append("resume: not sent, the first request has no reply")
        laterCheck.failures.append("later: not sent, the first request has no reply")
    else:
        resumed = await _async_callOrFail(
            syncClient,
            resumeCheck,
            "resume",
            envelope.LangGraphRequest(
                thread_id=mainThread,
                command=envelope.LangGraphCommand(resume=encodeValue(RESUME_VALUE)),
            ),
            timeoutMs=timeoutMs,
            retryBusy=True,
        )
        if resumed is not None:
            _expectOutput(resumeCheck, "resume", resumed, expected.resumed)
        later = await _async_callOrFail(
            syncClient,
            laterCheck,
            "later",
            envelope.LangGraphRequest(thread_id=mainThread, input=encodeValue(LATER_INPUT)),
            timeoutMs=timeoutMs,
            retryBusy=True,
        )
        if later is not None:
            _expectOutput(laterCheck, "later", later, expected.later)

    leavesCheck = Check("each leaf ran once per run")
    _expectLeavesRanOnce(leavesCheck, "resume", resumed, MAIN_INPUT["run"])
    _expectLeavesRanOnce(leavesCheck, "later", later, LATER_INPUT["run"])

    conflictCheck = Check("of two requests at once on one thread, each completes or gets CONFLICT, one completes")
    conflictRequest = envelope.LangGraphRequest(thread_id=conflictThread, input=encodeValue(CONFLICT_INPUT))
    replies = await asyncio.gather(
        _async_callOrFail(syncClient, conflictCheck, "conflict request 1", conflictRequest, timeoutMs=timeoutMs),
        _async_callOrFail(syncClient, conflictCheck, "conflict request 2", conflictRequest, timeoutMs=timeoutMs),
    )
    conflictCompleted = 0
    if all(reply is not None for reply in replies):
        outcomes = [(_statusName(reply), envelope.LangGraphErrorCode.Name(reply.error.code)) for reply in replies]
        completedOutcome = ("LANGGRAPH_REPLY_STATUS_COMPLETED", "LANGGRAPH_ERROR_CODE_UNSPECIFIED")
        busyOutcome = ("LANGGRAPH_REPLY_STATUS_FAILED", "LANGGRAPH_ERROR_CODE_CONFLICT")
        completed = [reply for reply, outcome in zip(replies, outcomes) if outcome == completedOutcome]
        conflictCompleted = len(completed)
        if any(outcome not in (completedOutcome, busyOutcome) for outcome in outcomes) or not completed:
            conflictCheck.failures.append(
                f"conflict: outcomes {outcomes}, expected each COMPLETED or CONFLICT and one COMPLETED"
            )
        else:
            # The first run to complete holds only its own leaf entries.
            first = min(completed, key=lambda reply: len(decodeValue(reply.output).get("trail", [])))
            _expectLeavesRanOnce(conflictCheck, "conflict", first, CONFLICT_INPUT["run"])

    return ScenarioResult(
        mainThreadId=mainThread,
        conflictThreadId=conflictThread,
        checks=[interruptCheck, resumeCheck, laterCheck, leavesCheck, conflictCheck],
        conflictCompleted=conflictCompleted,
    )


def printChecks(checks: list[Check]) -> None:
    for check in checks:
        print(f"  {'FAIL' if check.failures else 'PASS'}  {check.name}")
        for failure in check.failures:
            print(f"        {failure}")
