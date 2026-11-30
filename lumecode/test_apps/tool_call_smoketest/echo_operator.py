"""The echo tool: a SERVICE port that answers each call with its request."""

from __future__ import annotations

import logging
from typing import Optional

from lumecode.test_apps.tool_call_smoketest import tool_call_smoketest_pb2 as pb
from lumecode.test_apps.tool_call_smoketest.tool_call_common import ECHO_SERVICE_PORT, callPortSpec
from lumesof.actgraph import Operator, operator_ports

LOG = logging.getLogger(__name__)


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "service": [callPortSpec(ECHO_SERVICE_PORT, pb.EchoMessage, pb.EchoMessage)],
    }
)
class EchoOperator(Operator):
    @Operator.on_service(ECHO_SERVICE_PORT)
    async def async_echo(self, request):
        LOG.info(f"echo request={request.request_id} text={request.text} message_id={Operator.currentMessageId()}")
        return pb.EchoMessage(request_id=request.request_id, text=request.text)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    EchoOperator.runMain(argv)


if __name__ == "__main__":
    main()
