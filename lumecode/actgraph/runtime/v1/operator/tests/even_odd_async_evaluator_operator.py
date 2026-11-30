import argparse
import asyncio
import logging
from typing import Optional

from grpclib.client import Channel

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_status_collector_grpc, even_odd_status_collector_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "even_in",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_in",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": even_odd_operator_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [],
    }
)
class EvenOddAsyncEvaluatorOperator(Operator):
    @on_ingress("even_in")
    async def handleEvenInput(
        self,
        *,
        input_port: str,
        message: even_odd_operator_pb2.NumberWithPortMessage,
    ) -> None:
        del input_port
        await self._async_reportVerdict(numberMessage=message, expectedEven=True)

    @on_ingress("odd_in")
    async def handleOddInput(
        self,
        *,
        input_port: str,
        message: even_odd_operator_pb2.NumberWithPortMessage,
    ) -> None:
        del input_port
        await self._async_reportVerdict(numberMessage=message, expectedEven=False)

    async def _async_reportVerdict(
        self,
        *,
        numberMessage: even_odd_operator_pb2.NumberWithPortMessage,
        expectedEven: bool,
    ) -> None:
        isEven = numberMessage.number % 2 == 0
        verdict = "pass" if isEven == expectedEven else "fail"
        expectedParity = "even" if expectedEven else "odd"
        collectorPort = int(numberMessage.port)
        logging.info(
            f"EvenOddAsyncEvaluatorOperator validating number={numberMessage.number} "
            f"expected={expectedParity} verdict={verdict} collector_port={collectorPort}"
        )
        channel = Channel(host="host.docker.internal", port=collectorPort)
        try:
            stub = even_odd_status_collector_grpc.EvenOddStatusCollectorStub(channel)
            await stub.ReportVerdict(
                even_odd_status_collector_pb2.ReportVerdictRequest(
                    report=even_odd_status_collector_pb2.AsyncVerdictReport(
                        number=numberMessage.number,
                        verdict=verdict,
                        port=collectorPort,
                    )
                )
            )
        finally:
            channel.close()


def _buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Start an EvenOddAsyncEvaluatorOperator and connect it to an OperatorSidecar."
    )
    parser.add_argument(
        "--sidecar-uri",
        default="tcp://127.0.0.1:50051",
        help="OperatorSidecar URI to connect to (default: %(default)s)",
    )
    return parser


async def _async_run(sidecarUri: str) -> None:
    operator = EvenOddAsyncEvaluatorOperator()
    await operator.async_runUntilStopped(sidecarUri)


def main(argv: Optional[list[str]] = None) -> None:
    logging.basicConfig(level=logging.INFO)
    parser = _buildParser()
    args = parser.parse_args(argv)
    try:
        asyncio.run(_async_run(args.sidecar_uri))
    except KeyboardInterrupt:
        logging.info("EvenOddAsyncEvaluatorOperator interrupted, shutting down.")


if __name__ == "__main__":
    main()
