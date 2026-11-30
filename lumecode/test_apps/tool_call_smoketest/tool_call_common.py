"""Names the tool-call smoke operators and its DAG share, and the `events` port helper.

Every operator but the sink publishes `ToolEvent`s on its `events` egress port;
the DAG joins them into one link whose consumer is the sink's `events` port.
"""

from __future__ import annotations

from typing import Any

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumesof.actgraph import Operator, Proto

AGENT_OPERATOR = "agent"
ECHO_OPERATOR = "echo"
SUM_OPERATOR = "sum"
HOLD_OPERATOR = "hold"
CYCLE_A_OPERATOR = "cycle-a"
CYCLE_B_OPERATOR = "cycle-b"
SINK_OPERATOR = "sink"

# The agent's ports.
AGENT_REQUEST_PORT = "request"
AGENT_REPLY_PORT = "reply"
AGENT_ECHO_CALL_PORT = "echo"
AGENT_SUM_CALL_PORT = "sum"
AGENT_HOLD_CALL_PORT = "hold"
AGENT_HOLD_STATUS_CALL_PORT = "hold_status"
AGENT_CYCLE_CALL_PORT = "cycle"
# The tools' ports.
ECHO_SERVICE_PORT = "echo"
SUM_SERVICE_PORT = "sum"
SUM_ECHO_CALL_PORT = "echo"
HOLD_SERVICE_PORT = "hold"
HOLD_STATUS_SERVICE_PORT = "status"
CYCLE_SERVICE_PORT = "serve"
CYCLE_NEXT_CALL_PORT = "next"
# Every producer's and the sink's.
EVENTS_PORT = "events"

# The kinds of `ToolEvent`.
EVENT_AGENT_REPLIED = "replied"
EVENT_SUM_SUMMED = "summed"
EVENT_HOLD_STARTED = "started"
EVENT_OBSERVED_PREFIX = "observed-"

# The agent cancels the hold call only once the hold tool's `status` port says
# the call is parked (its handler has made the Promise it waits on): a call
# cancelled before it is delivered never reaches the tool (sidecar design
# section 13.2), so the cancel cascade would have nothing to show. The agent
# asks every HOLD_STATUS_POLL_SECONDS and gives up after HOLD_STATUS_CAP_SECONDS;
# each ask is itself bounded by the time left to that cap.
HOLD_STATUS_POLL_SECONDS = 0.5
HOLD_STATUS_CAP_SECONDS = 180.0
# How long the hold tool waits for the cancel before it answers.
HOLD_MAX_SECONDS = 300.0

# Joins the frames a deadlock error passed through onto its message:
# "<detector's message> <- cycle-b <- cycle-a".
FRAME_SEPARATOR = " <- "


def protoPayload(messageType: Any) -> dict[str, Any]:
    """The `@operator_ports` payload spec of a protobuf message type."""
    return {
        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
        "type_url": messageType.DESCRIPTOR.full_name,
    }


def callPortSpec(name: str, request: Any, response: Any) -> dict[str, Any]:
    """A `call` or `service` entry of `@operator_ports`."""
    return {"name": name, "request": protoPayload(request), "response": protoPayload(response)}


EVENTS_EGRESS_SPEC = {"name": EVENTS_PORT, **protoPayload(pb.ToolEvent)}


def observedKind(kind: Any) -> str:
    """The event kind for a frame that caught a failed call of `kind` (a `PromiseErrorKind`)."""
    return f"{EVENT_OBSERVED_PREFIX}{kind.name}"


def appendFrame(message: str, frame: str) -> str:
    return f"{message}{FRAME_SEPARATOR}{frame}"


def framesOf(message: str) -> list[str]:
    """The frames `appendFrame` added to `message`, innermost first."""
    return message.split(FRAME_SEPARATOR)[1:]


async def async_emitEvent(operator: Operator, *, requestId: str, source: str, kind: str, detail: str = "") -> None:
    """Publish one `ToolEvent` on the operator's `events` port."""
    await operator.async_emit(
        output_port=EVENTS_PORT,
        message=pb.ToolEvent(request_id=requestId, source=source, kind=kind, detail=detail),
    )
