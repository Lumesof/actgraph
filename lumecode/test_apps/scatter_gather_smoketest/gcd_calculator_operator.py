from __future__ import annotations

from typing import Optional

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeGcd
from lumesof.actgraph import Operator, Proto, operator_ports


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
                "name": "output",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": scatter_gather_smoketest_pb2.GcdResult.DESCRIPTOR.full_name,
            },
        ],
        "scatter": [],
        "gather": [],
    }
)
class GcdCalculatorOperator(Operator):
    @Operator.on_ingress("input")
    async def async_handleInput(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, scatter_gather_smoketest_pb2.NumberPair):
            raise TypeError(
                f"GcdCalculatorOperator expects NumberPair, got {type(message).__name__}"
            )
        result = scatter_gather_smoketest_pb2.GcdResult(
            pair=scatter_gather_smoketest_pb2.NumberPair(m=message.m, n=message.n),
            gcd=computeGcd(m=message.m, n=message.n),
        )
        await self.async_emit(output_port="output", message=result)
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    GcdCalculatorOperator.runMain(argv)


if __name__ == "__main__":
    main()
