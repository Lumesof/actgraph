"""The sink of the `events` link, which the agent and the tools all produce into.

It logs one line per event it gets:
`tool call smoke event request=<id> source=<operator> kind=<kind> detail=<detail> message_id=<id>`.
The standalone test reads these lines; delivery is at least once, so it counts
events by message id.
"""

from __future__ import annotations

import logging
from typing import Optional

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumecode.test_apps.tool_call_smoketest.tool_call_common import EVENTS_PORT, protoPayload
from lumesof.actgraph import Operator, Proto, operator_ports

LOG = logging.getLogger(__name__)


@operator_ports(
    {
        "ingress": [{"name": EVENTS_PORT, **protoPayload(pb.ToolEvent)}],
        "egress": [],
    }
)
class SinkOperator(Operator):
    @Operator.on_ingress(EVENTS_PORT)
    async def async_handleEvent(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, pb.ToolEvent):
            raise TypeError(f"SinkOperator expects ToolEvent, got {type(message).__name__}")
        LOG.info(
            f"tool call smoke event request={message.request_id} source={message.source} kind={message.kind} "
            f"detail={message.detail} message_id={Operator.currentMessageId()}"
        )
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    SinkOperator.runMain(argv)


if __name__ == "__main__":
    main()
