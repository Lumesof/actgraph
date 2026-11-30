from __future__ import annotations

from typing import Optional

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumesof.actgraph import Operator, Proto, operator_ports

_SCATTER_TIMEOUT_MS = 30_000


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": scatter_gather_smoketest_pb2.NumberPair.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "root_anchor",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": scatter_gather_smoketest_pb2.LcmResult.DESCRIPTOR.full_name,
            },
        ],
        "scatter": [
            {
                "name": "fanout",
                "egress": [
                    {
                        "name": "lcm",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": scatter_gather_smoketest_pb2.NumberPair.DESCRIPTOR.full_name,
                    },
                    {
                        "name": "gcd",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": scatter_gather_smoketest_pb2.NumberPair.DESCRIPTOR.full_name,
                    },
                ],
            },
        ],
        "gather": [],
    }
)
class EntrypointOperator(Operator):
    @Operator.on_ingress("input")
    async def async_handleInput(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, scatter_gather_smoketest_pb2.NumberPair):
            raise TypeError(
                f"EntrypointOperator expects NumberPair, got {type(message).__name__}"
            )
        await self.async_scatter(
            output_port="fanout",
            master_context=self.currentMessageContext(),
            timeout_ms=_SCATTER_TIMEOUT_MS,
            messages={
                "lcm": (None, scatter_gather_smoketest_pb2.NumberPair(m=message.m, n=message.n)),
                "gcd": (None, scatter_gather_smoketest_pb2.NumberPair(m=message.m, n=message.n)),
            },
        )
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    EntrypointOperator.runMain(argv)


if __name__ == "__main__":
    main()
