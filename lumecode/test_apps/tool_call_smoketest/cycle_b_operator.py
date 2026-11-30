"""cycle-b, the deadlock cycle's second tool: its service calls cycle-a again (see `cycle_frame`)."""

from __future__ import annotations

from typing import Optional

from lumecode.test_apps.tool_call_smoketest.cycle_frame import CYCLE_PORTS, async_runFrame
from lumecode.test_apps.tool_call_smoketest.tool_call_common import CYCLE_B_OPERATOR, CYCLE_SERVICE_PORT
from lumesof.actgraph import Operator, operator_ports


@operator_ports(CYCLE_PORTS)
class CycleBOperator(Operator):
    @Operator.on_service(CYCLE_SERVICE_PORT)
    async def async_serve(self, request):
        return await async_runFrame(self, frame=CYCLE_B_OPERATOR, request=request)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    CycleBOperator.runMain(argv)


if __name__ == "__main__":
    main()
