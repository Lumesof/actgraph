"""The agent: one small agent loop per sync request, over durable calls to its tools.

For each `ToolCallRequest` it:

1. calls the echo tool with the request's text (`async_call`);
2. calls the sum tool, which calls echo once per addend (a nested call);
3. starts a call on the hold tool (`async_startCall`), asks the hold tool's
   `status` port until that call is parked on its Promise, cancels it
   (`async_cancelFuture`), and awaits its Future, which raises
   `PromiseFailedError` with kind CANCELLED;
4. calls cycle-a, whose cycle with cycle-b deadlocks, and catches the
   `CallDeadlockError` that every frame raised in turn;

then publishes `replied` on its `events` port and its `ToolCallReply` on
`reply`, the sync reply. A redelivered activation replays: each call gets its
stored outcome back and makes no new call.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Optional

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
    EVENT_AGENT_REPLIED,
    EVENTS_EGRESS_SPEC,
    HOLD_STATUS_CAP_SECONDS,
    HOLD_STATUS_POLL_SECONDS,
    async_emitEvent,
    callPortSpec,
    framesOf,
    protoPayload,
)
from lumesof.actgraph import CallDeadlockError, Operator, PromiseFailedError, Proto, operator_ports

LOG = logging.getLogger(__name__)


@operator_ports(
    {
        "ingress": [{"name": AGENT_REQUEST_PORT, **protoPayload(pb.ToolCallRequest)}],
        "egress": [{"name": AGENT_REPLY_PORT, **protoPayload(pb.ToolCallReply)}, EVENTS_EGRESS_SPEC],
        "call": [
            callPortSpec(AGENT_ECHO_CALL_PORT, pb.EchoMessage, pb.EchoMessage),
            callPortSpec(AGENT_SUM_CALL_PORT, pb.SumRequest, pb.SumResponse),
            callPortSpec(AGENT_HOLD_CALL_PORT, pb.HoldRequest, pb.HoldResponse),
            callPortSpec(AGENT_HOLD_STATUS_CALL_PORT, pb.HoldStatusRequest, pb.HoldStatusResponse),
            callPortSpec(AGENT_CYCLE_CALL_PORT, pb.CycleRequest, pb.CycleResponse),
        ],
    }
)
class AgentOperator(Operator):
    @Operator.on_ingress(AGENT_REQUEST_PORT)
    async def async_handleRequest(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, pb.ToolCallRequest):
            raise TypeError(f"AgentOperator expects ToolCallRequest, got {type(message).__name__}")
        requestId = message.request_id
        LOG.info(
            f"agent request={requestId} message_id={Operator.currentMessageId()} "
            f"attempt={Operator.currentDeliveryAttempt()}"
        )
        reply = pb.ToolCallReply(request_id=requestId)
        await self._async_callEcho(message, reply)
        await self._async_callSum(message, reply)
        await self._async_startAndCancelHold(requestId, reply)
        await self._async_callCycle(requestId, reply)
        LOG.info(f"agent request={requestId} replying: {reply}")
        await async_emitEvent(self, requestId=requestId, source=AGENT_OPERATOR, kind=EVENT_AGENT_REPLIED)
        await self.async_emit(output_port=AGENT_REPLY_PORT, message=reply)
        return Proto.opnet_types.Result(ok=True)

    async def _async_callEcho(self, request: pb.ToolCallRequest, reply: pb.ToolCallReply) -> None:
        try:
            echoed = await self.async_call(
                AGENT_ECHO_CALL_PORT, pb.EchoMessage(request_id=request.request_id, text=request.text)
            )
        except PromiseFailedError as exc:
            reply.failures.append(f"echo call failed kind={exc.kind.name}: {exc}")
            return
        reply.echo_text = echoed.text

    async def _async_callSum(self, request: pb.ToolCallRequest, reply: pb.ToolCallReply) -> None:
        try:
            summed = await self.async_call(
                AGENT_SUM_CALL_PORT, pb.SumRequest(request_id=request.request_id, addends=request.addends)
            )
        except PromiseFailedError as exc:
            reply.failures.append(f"sum call failed kind={exc.kind.name}: {exc}")
            return
        reply.sum = summed.sum

    async def _async_startAndCancelHold(self, requestId: str, reply: pb.ToolCallReply) -> None:
        future = await self.async_startCall(AGENT_HOLD_CALL_PORT, pb.HoldRequest(request_id=requestId))
        if not await self._async_waitUntilHoldIsParked(requestId):
            reply.failures.append(
                f"the hold tool did not report its call parked within {HOLD_STATUS_CAP_SECONDS} s; "
                "cancelling it anyway"
            )
        await self.async_cancelFuture(future, reason="the agent cancels its hold call")
        try:
            await self.async_awaitFuture(future)
            reply.failures.append("hold call answered after it was cancelled")
        except PromiseFailedError as exc:
            reply.cancel_kind = exc.kind.name
            reply.cancel_error_class = type(exc).__name__

    async def _async_waitUntilHoldIsParked(self, requestId: str) -> bool:
        """Ask the hold tool's `status` port until the hold call is parked; False at the cap.

        Each ask is a durable call whose deadline, and whose wait, is the time
        left to HOLD_STATUS_CAP_SECONDS, so the cap holds even when the status
        port never answers. An ask that fails (DROPPED at its deadline, for
        example) or is not answered in time counts as "not parked". A replayed
        activation gets the stored answers of its earlier asks in order and
        stops at the same `parked` answer.
        """

        deadline = time.monotonic() + HOLD_STATUS_CAP_SECONDS
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            try:
                future = await self.async_startCall(
                    AGENT_HOLD_STATUS_CALL_PORT, pb.HoldStatusRequest(request_id=requestId), timeout=remaining
                )
                parked = (await self.async_awaitFuture(future, timeout=remaining)).parked
            except (PromiseFailedError, TimeoutError) as exc:
                LOG.info(f"agent request={requestId} hold status not answered: {type(exc).__name__}: {exc}")
                parked = False
            if parked:
                LOG.info(f"agent request={requestId} hold call is parked; cancelling it")
                return True
            await asyncio.sleep(min(HOLD_STATUS_POLL_SECONDS, max(deadline - time.monotonic(), 0.0)))

    async def _async_callCycle(self, requestId: str, reply: pb.ToolCallReply) -> None:
        try:
            await self.async_call(AGENT_CYCLE_CALL_PORT, pb.CycleRequest(request_id=requestId, depth=0))
            reply.failures.append("cycle call answered; expected CallDeadlockError")
            return
        except CallDeadlockError as exc:
            reply.deadlock_frames.extend([*framesOf(exc.errorMessage), AGENT_OPERATOR])
            error = exc
        except PromiseFailedError as exc:
            reply.failures.append(f"cycle call failed kind={exc.kind.name}, expected DEADLOCK: {exc}")
            error = exc
        reply.deadlock_kind = error.kind.name
        reply.deadlock_error_class = type(error).__name__


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    AgentOperator.runMain(argv)


if __name__ == "__main__":
    main()
