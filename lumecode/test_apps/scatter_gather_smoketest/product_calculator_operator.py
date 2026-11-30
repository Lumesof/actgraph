from __future__ import annotations

from typing import Mapping, Optional

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeProduct
from lumesof.actgraph import Operator, Proto, operator_ports


@operator_ports(
    {
        "ingress": [
            {
                "name": "root",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": scatter_gather_smoketest_pb2.LcmResult.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "output",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": scatter_gather_smoketest_pb2.ProductResult.DESCRIPTOR.full_name,
            },
        ],
        "scatter": [],
        "gather": [
            {
                "name": "inputs",
                "ingress": [
                    {
                        "name": "lcm",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": scatter_gather_smoketest_pb2.LcmResult.DESCRIPTOR.full_name,
                    },
                    {
                        "name": "gcd",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": scatter_gather_smoketest_pb2.GcdResult.DESCRIPTOR.full_name,
                    },
                ],
            },
        ],
    }
)
class ProductCalculatorOperator(Operator):
    @Operator.on_ingress("root")
    async def async_handleRoot(self, *, input_port: str, message):
        del input_port, message
        # Root gatherer link is a materialization anchor; gatherer semantics happen on subports.
        return Proto.opnet_types.Result(ok=True)

    @Operator.on_gather("inputs")
    async def async_handleGather(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, Mapping):
            raise TypeError(
                f"ProductCalculatorOperator expects mapping payload, got {type(message).__name__}"
            )
        lcmResult = message.get("lcm")
        gcdResult = message.get("gcd")
        if not isinstance(lcmResult, scatter_gather_smoketest_pb2.LcmResult):
            raise TypeError(
                f"ProductCalculatorOperator expects lcm payload LcmResult, got {type(lcmResult).__name__}"
            )
        if not isinstance(gcdResult, scatter_gather_smoketest_pb2.GcdResult):
            raise TypeError(
                f"ProductCalculatorOperator expects gcd payload GcdResult, got {type(gcdResult).__name__}"
            )
        if lcmResult.pair.m != gcdResult.pair.m or lcmResult.pair.n != gcdResult.pair.n:
            raise ValueError(
                "ProductCalculatorOperator received mismatched input pairs for lcm/gcd subports"
            )

        productValue = computeProduct(left=lcmResult.lcm, right=gcdResult.gcd)
        inputProductValue = computeProduct(left=lcmResult.pair.m, right=lcmResult.pair.n)
        response = scatter_gather_smoketest_pb2.ProductResult(
            pair=scatter_gather_smoketest_pb2.NumberPair(
                m=lcmResult.pair.m,
                n=lcmResult.pair.n,
            ),
            lcm=lcmResult.lcm,
            gcd=gcdResult.gcd,
            product=productValue,
            identity_holds=productValue == inputProductValue,
        )
        await self.async_emit(output_port="output", message=response)
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    ProductCalculatorOperator.runMain(argv)


if __name__ == "__main__":
    main()
