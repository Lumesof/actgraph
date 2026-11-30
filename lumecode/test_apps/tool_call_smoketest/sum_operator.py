"""The sum tool: sums its addends by calling the echo tool once per addend (a nested call)."""

from __future__ import annotations

import logging
from typing import Optional

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumecode.test_apps.tool_call_smoketest.tool_call_common import (
    EVENT_SUM_SUMMED,
    EVENTS_EGRESS_SPEC,
    SUM_ECHO_CALL_PORT,
    SUM_OPERATOR,
    SUM_SERVICE_PORT,
    async_emitEvent,
    callPortSpec,
)
from lumesof.actgraph import Operator, operator_ports

LOG = logging.getLogger(__name__)


@operator_ports(
    {
        "ingress": [],
        "egress": [EVENTS_EGRESS_SPEC],
        "call": [callPortSpec(SUM_ECHO_CALL_PORT, pb.EchoMessage, pb.EchoMessage)],
        "service": [callPortSpec(SUM_SERVICE_PORT, pb.SumRequest, pb.SumResponse)],
    }
)
class SumOperator(Operator):
    @Operator.on_service(SUM_SERVICE_PORT)
    async def async_sum(self, request):
        # Every echo call starts before the first is awaited, so they are all
        # outstanding at once; the echo tool's one slot takes them in turn.
        futures = [
            await self.async_startCall(
                SUM_ECHO_CALL_PORT, pb.EchoMessage(request_id=request.request_id, text=str(addend))
            )
            for addend in request.addends
        ]
        total = 0
        for future in futures:
            echoed = await self.async_awaitFuture(future)
            total += int(echoed.text)
        LOG.info(f"sum request={request.request_id} addends={list(request.addends)} sum={total}")
        await async_emitEvent(
            self, requestId=request.request_id, source=SUM_OPERATOR, kind=EVENT_SUM_SUMMED, detail=str(total)
        )
        return pb.SumResponse(sum=total)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    SumOperator.runMain(argv)


if __name__ == "__main__":
    main()
