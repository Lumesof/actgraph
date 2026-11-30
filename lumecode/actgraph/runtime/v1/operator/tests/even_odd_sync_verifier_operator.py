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
                "name": "even_in",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_in",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "output",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.VerdictMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddSyncVerifierOperator(Operator):
    @on_ingress("even_in")
    async def handleEvenInput(
        self,
        *,
        input_port: str,
        message: Message,
    ) -> None:
        logging.info(
            f"EvenOddSyncVerifierOperator handleEvenInput invoked input_port={input_port} "
            f"message_type={type(message).__name__}"
        )
        numberMessage = self._requireNumberMessage(message)
        await self._async_emitVerdict(numberMessage=numberMessage, expectedEven=True)

    @on_ingress("odd_in")
    async def handleOddInput(
        self,
        *,
        input_port: str,
        message: Message,
    ) -> None:
        logging.info(
            f"EvenOddSyncVerifierOperator handleOddInput invoked input_port={input_port} "
            f"message_type={type(message).__name__}"
        )
        numberMessage = self._requireNumberMessage(message)
        await self._async_emitVerdict(numberMessage=numberMessage, expectedEven=False)

    def _requireNumberMessage(self, message: Message) -> even_odd_operator_pb2.NumberMessage:
        if not isinstance(message, even_odd_operator_pb2.NumberMessage):
            raise TypeError(
                f"EvenOddSyncVerifierOperator expects NumberMessage, got {type(message).__name__}"
            )
        return message

    async def _async_emitVerdict(
        self,
        *,
        numberMessage: even_odd_operator_pb2.NumberMessage,
        expectedEven: bool,
    ) -> None:
        isEven = numberMessage.number % 2 == 0
        verdict = "pass" if isEven == expectedEven else "fail"
        expectedParity = "even" if expectedEven else "odd"
        logging.info(
            f"EvenOddSyncVerifierOperator validating number={numberMessage.number} "
            f"expected={expectedParity} verdict={verdict}"
        )
        logging.info(
            f"EvenOddSyncVerifierOperator publishing output_port=output "
            f"number={numberMessage.number} verdict={verdict}"
        )
        await self.async_emit(
            output_port="output",
            message=even_odd_operator_pb2.VerdictMessage(
                number=numberMessage.number,
                verdict=verdict,
            ),
        )
        logging.info(
            f"EvenOddSyncVerifierOperator published output_port=output "
            f"number={numberMessage.number} verdict={verdict}"
        )


def _buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Start an EvenOddSyncVerifierOperator and connect it to an OperatorSidecar."
    )
    parser.add_argument(
        "--sidecar-uri",
        default="tcp://127.0.0.1:50051",
        help="OperatorSidecar URI to connect to (default: %(default)s)",
    )
    return parser


async def _async_run(sidecarUri: str) -> None:
    operator = EvenOddSyncVerifierOperator()
    await operator.async_runUntilStopped(sidecarUri)


def main(argv: Optional[list[str]] = None) -> None:
    logging.basicConfig(level=logging.INFO)
    parser = _buildParser()
    args = parser.parse_args(argv)
    try:
        asyncio.run(_async_run(args.sidecar_uri))
    except KeyboardInterrupt:
        logging.info("EvenOddSyncVerifierOperator interrupted, shutting down.")


if __name__ == "__main__":
    main()
