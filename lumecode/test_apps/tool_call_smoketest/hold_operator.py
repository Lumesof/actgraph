"""The hold tool: waits, holding its call, until the caller cancels it.

Its `hold` handler makes a Promise with no task, which nothing settles, and
awaits it. Cancelling the call cancels the hold call's root and, by the cancel
cascade (ActGraph dataflow model section 7.2), every root the handler made, so
the await raises `PromiseFailedError` with kind CANCELLED. The handler
publishes `started` once its Promise exists and `observed-CANCELLED` when the
cancel reaches it; a cancel that lands while it is still making the Promise
makes that create obsolete, which raises the same error and is observed the
same way.

Its `status` port, a SERVICE port with its own slot, answers whether the hold
call of a request is parked on its Promise. The agent cancels only after it
says so. The tool has one replica, so this process holds every hold call.
"""

from __future__ import annotations

import logging
from typing import Optional

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumecode.test_apps.tool_call_smoketest.tool_call_common import (
    EVENT_HOLD_STARTED,
    EVENTS_EGRESS_SPEC,
    HOLD_MAX_SECONDS,
    HOLD_OPERATOR,
    HOLD_SERVICE_PORT,
    HOLD_STATUS_SERVICE_PORT,
    async_emitEvent,
    callPortSpec,
    observedKind,
)
from lumesof.actgraph import Operator, PromiseFailedError, operator_ports

LOG = logging.getLogger(__name__)


@operator_ports(
    {
        "ingress": [],
        "egress": [EVENTS_EGRESS_SPEC],
        "service": [
            callPortSpec(HOLD_SERVICE_PORT, pb.HoldRequest, pb.HoldResponse),
            callPortSpec(HOLD_STATUS_SERVICE_PORT, pb.HoldStatusRequest, pb.HoldStatusResponse),
        ],
    }
)
class HoldOperator(Operator):
    def __init__(self) -> None:
        super().__init__()
        # The request ids whose hold call has made its Promise and not yet ended.
        self._parked: set[str] = set()

    @Operator.on_service(HOLD_SERVICE_PORT)
    async def async_hold(self, request):
        requestId = request.request_id
        try:
            _, future = await self.async_makePromise()
            self._parked.add(requestId)
            LOG.info(f"hold request={requestId} parked on its Promise")
            await async_emitEvent(self, requestId=requestId, source=HOLD_OPERATOR, kind=EVENT_HOLD_STARTED)
            await self.async_awaitFuture(future, timeout=HOLD_MAX_SECONDS)
        except PromiseFailedError as exc:
            LOG.info(f"hold request={requestId} observed kind={exc.kind.name}: {exc}")
            await async_emitEvent(self, requestId=requestId, source=HOLD_OPERATOR, kind=observedKind(exc.kind))
            raise
        except TimeoutError:
            LOG.warning(f"hold request={requestId} was not cancelled within {HOLD_MAX_SECONDS} s; answering")
        finally:
            self._parked.discard(requestId)
        return pb.HoldResponse(request_id=requestId)

    @Operator.on_service(HOLD_STATUS_SERVICE_PORT)
    async def async_status(self, request):
        return pb.HoldStatusResponse(request_id=request.request_id, parked=request.request_id in self._parked)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    HoldOperator.runMain(argv)


if __name__ == "__main__":
    main()
