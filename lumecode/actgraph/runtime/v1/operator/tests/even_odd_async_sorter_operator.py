import argparse
import asyncio
import logging
from typing import Optional

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "even_out",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_out",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddAsyncSorterOperator(Operator):
    @on_ingress("input")
    async def handleInput(
        self,
        *,
        input_port: str,
        message: even_odd_operator_pb2.NumberWithPortMessage,
    ) -> None:
        del input_port
        outputPort = "even_out" if message.number % 2 == 0 else "odd_out"
        logging.info(
            f"EvenOddAsyncSorterOperator routing number={message.number} port={message.port} "
            f"to output_port={outputPort}"
        )
        await self.async_emit(output_port=outputPort, message=message)


def _buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Start an EvenOddAsyncSorterOperator and connect it to an OperatorSidecar."
    )
    parser.add_argument(
        "--sidecar-uri",
        default="tcp://127.0.0.1:50051",
        help="OperatorSidecar URI to connect to (default: %(default)s)",
    )
    return parser


async def _async_run(sidecarUri: str) -> None:
    operator = EvenOddAsyncSorterOperator()
    await operator.async_runUntilStopped(sidecarUri)


def main(argv: Optional[list[str]] = None) -> None:
    logging.basicConfig(level=logging.INFO)
    parser = _buildParser()
    args = parser.parse_args(argv)
    try:
        asyncio.run(_async_run(args.sidecar_uri))
    except KeyboardInterrupt:
        logging.info("EvenOddAsyncSorterOperator interrupted, shutting down.")


if __name__ == "__main__":
    main()
