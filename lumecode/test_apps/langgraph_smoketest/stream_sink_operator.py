"""The sink on the LangGraph operator's `stream` port.

It logs one line per record it gets:
`langgraph smoke stream record thread=<id> claim_version=<v> sequence=<s> kind=<arm>`,
with ` status=<reply status>` after a `terminal` record. The standalone test
reads these lines.
"""

from __future__ import annotations

import logging
from typing import Optional

from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumesof.actgraph import Operator, Proto, operator_ports

LOG = logging.getLogger(__name__)

SINK_PORT = "records"


@operator_ports(
    {
        "ingress": [
            {
                "name": SINK_PORT,
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": envelope.LangGraphStreamRecord.DESCRIPTOR.full_name,
            },
        ],
        "egress": [],
    }
)
class StreamSinkOperator(Operator):
    @Operator.on_ingress(SINK_PORT)
    async def async_handleRecord(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, envelope.LangGraphStreamRecord):
            raise TypeError(f"StreamSinkOperator expects LangGraphStreamRecord, got {type(message).__name__}")
        kind = message.WhichOneof("body")
        status = f" status={envelope.LangGraphReplyStatus.Name(message.terminal)}" if kind == "terminal" else ""
        LOG.info(
            f"langgraph smoke stream record thread={message.thread_id} claim_version={message.claim_version} "
            f"sequence={message.sequence} kind={kind}{status}"
        )
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    StreamSinkOperator.runMain(argv)


if __name__ == "__main__":
    main()
