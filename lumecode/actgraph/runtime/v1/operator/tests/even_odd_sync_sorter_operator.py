import argparse
import asyncio
import logging
from typing import Optional

from google.protobuf.message import Message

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
                "type_url": even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "even_out",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_out",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddSyncSorterOperator(Operator):
    def __init__(self, threshold: int = 0, handle_delay_ms: int = 0) -> None:
        super().__init__()
        self.threshold = threshold
        self.handle_delay_ms = handle_delay_ms

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--threshold",
            type=int,
            default=0,
            help="Numbers below this value are dropped (default: 0 = route all).",
        )
        parser.add_argument(
            "--handle_delay_ms",
            type=int,
            default=0,
            help="Milliseconds each invocation sleeps before routing, to model a slow handler.",
        )

    @on_ingress("input")
    async def handleInput(
        self,
        *,
        input_port: str,
        message: Message,
    ) -> None:
        logging.info(
            f"EvenOddSyncSorterOperator handleInput invoked input_port={input_port} "
            f"message_type={type(message).__name__}"
        )
        if not isinstance(message, even_odd_operator_pb2.NumberMessage):
            raise TypeError(
                f"EvenOddSyncSorterOperator expects NumberMessage, got {type(message).__name__}"
            )
        if self.handle_delay_ms > 0:
            await asyncio.sleep(self.handle_delay_ms / 1000)
        if message.number < self.threshold:
            logging.info(
                f"EvenOddSyncSorterOperator dropping number={message.number} below threshold={self.threshold}"
            )
            return
        outputPort = "even_out" if message.number % 2 == 0 else "odd_out"
        logging.info(
            f"EvenOddSyncSorterOperator routing number={message.number} to output_port={outputPort}"
        )
        logging.info(
            f"EvenOddSyncSorterOperator publishing output_port={outputPort} number={message.number}"
        )
        await self.async_emit(output_port=outputPort, message=message)
        logging.info(
            f"EvenOddSyncSorterOperator published output_port={outputPort} number={message.number}"
        )


def main(argv: Optional[list[str]] = None) -> None:
    EvenOddSyncSorterOperator.runMain(argv)


if __name__ == "__main__":
    main()
