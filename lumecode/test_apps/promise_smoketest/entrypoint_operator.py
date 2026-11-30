"""Receives each sync request and passes the document on to the chunk worker."""

from __future__ import annotations

from typing import Optional

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumesof.actgraph import Operator, Proto, operator_ports

_DOCUMENT_TYPE = promise_smoketest_pb2.Document.DESCRIPTOR.full_name


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": _DOCUMENT_TYPE,
            },
        ],
        "egress": [
            {
                "name": "document",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": _DOCUMENT_TYPE,
            },
        ],
    }
)
class EntrypointOperator(Operator):
    @Operator.on_ingress("input")
    async def async_handleInput(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, promise_smoketest_pb2.Document):
            raise TypeError(f"EntrypointOperator expects Document, got {type(message).__name__}")
        await self.async_emit(output_port="document", message=message)
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    EntrypointOperator.runMain(argv)


if __name__ == "__main__":
    main()
