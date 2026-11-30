"""One frame of the deadlock cycle, shared by the cycle-a and cycle-b tools.

cycle-a's service calls cycle-b, whose service calls cycle-a again. Each tool
has one replica and its SERVICE port one slot (the sidecar's default consumer
`maxConcurrency`), so the second call on cycle-a finds its only slot held by
the first frame, which waits on cycle-b, which waits on that call: the
deadlock of ActGraph dataflow model section 7.5. The detector aborts the
starved call DEADLOCK, and each frame that catches `CallDeadlockError`
publishes `observed-DEADLOCK` with its depth and raises it again with its own
name appended to the message, so the agent sees every frame it passed.
"""

from __future__ import annotations

import logging

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumecode.test_apps.tool_call_smoketest.tool_call_common import (
    CYCLE_NEXT_CALL_PORT,
    CYCLE_SERVICE_PORT,
    EVENTS_EGRESS_SPEC,
    appendFrame,
    async_emitEvent,
    callPortSpec,
    observedKind,
)
from lumesof.actgraph import CallDeadlockError, Operator

LOG = logging.getLogger(__name__)

CYCLE_PORTS = {
    "ingress": [],
    "egress": [EVENTS_EGRESS_SPEC],
    "call": [callPortSpec(CYCLE_NEXT_CALL_PORT, pb.CycleRequest, pb.CycleResponse)],
    "service": [callPortSpec(CYCLE_SERVICE_PORT, pb.CycleRequest, pb.CycleResponse)],
}


async def async_runFrame(operator: Operator, *, frame: str, request: pb.CycleRequest) -> pb.CycleResponse:
    """Call the next frame; on `CallDeadlockError`, publish it and raise it again with `frame` appended."""

    requestId = request.request_id
    LOG.info(f"cycle frame={frame} request={requestId} depth={request.depth} calling the next frame")
    try:
        await operator.async_call(
            CYCLE_NEXT_CALL_PORT, pb.CycleRequest(request_id=requestId, depth=request.depth + 1)
        )
    except CallDeadlockError as exc:
        LOG.info(f"cycle frame={frame} request={requestId} depth={request.depth} observed kind={exc.kind.name}: {exc}")
        await async_emitEvent(
            operator, requestId=requestId, source=frame, kind=observedKind(exc.kind), detail=str(request.depth)
        )
        raise CallDeadlockError(appendFrame(exc.errorMessage, frame), errorType=exc.errorType) from exc
    # Not reached while the cycle deadlocks: every frame waits on the next.
    return pb.CycleResponse(request_id=requestId)
