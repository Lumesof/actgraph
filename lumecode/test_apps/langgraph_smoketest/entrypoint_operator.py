"""Receives each sync request and passes it on to the LangGraph operator."""

from __future__ import annotations

from typing import Optional

from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumesof.actgraph import Operator, Proto, operator_ports

_REQUEST_TYPE = envelope.LangGraphRequest.DESCRIPTOR.full_name


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": _REQUEST_TYPE,
            },
        ],
        "egress": [
            {
                "name": "request",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": _REQUEST_TYPE,
            },
        ],
    }
)
class EntrypointOperator(Operator):
    @Operator.on_ingress("input")
    async def async_handleInput(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, envelope.LangGraphRequest):
            raise TypeError(f"EntrypointOperator expects LangGraphRequest, got {type(message).__name__}")
        await self.async_emit(output_port="request", message=message)
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    EntrypointOperator.runMain(argv)


if __name__ == "__main__":
    main()
