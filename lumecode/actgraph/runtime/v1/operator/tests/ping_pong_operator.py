import argparse
import asyncio
import logging
from typing import Optional

from google.protobuf import empty_pb2
from google.protobuf.message import Message

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports

on_ingress = Operator.on_ingress

_OPENING_PING_IDEMPOTENCY_ROOT = "9b6d1e44-2c7a-4f18-b3d5-6e0a8c4f21b7"


@operator_ports(
    {
        "ingress": [
            {
                "name": "ping",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
            },
            {
                "name": "pong",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "ping",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
            },
            {
                "name": "pong",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": empty_pb2.Empty.DESCRIPTOR.full_name,
            },
        ],
    }
)
class PingPongOperator(Operator):
    def __init__(self) -> None:
        super().__init__()
        self.last_ping: Optional[Message] = None
        self.last_pong: Optional[Message] = None

    async def async_onStart(self) -> None:
        # Startup publishes are outside delivery dispatch, so they must supply an
        # idempotency root explicitly.
        with self.outputIdempotencyScope(root=_OPENING_PING_IDEMPOTENCY_ROOT):
            await self.async_emit(
                output_port="ping",
                message=empty_pb2.Empty(),
            )

    @on_ingress("ping")
    async def handlePing(
        self,
        *,
        input_port: str,
        message: Message,
    ) -> Message:
        self.last_ping = message
        await self.async_emit(
            output_port="pong",
            message=message,
        )
        return message

    @on_ingress("pong")
    async def handlePong(
        self,
        *,
        input_port: str,
        message: Message,
    ) -> Message:
        self.last_pong = message
        await self.async_emit(
            output_port="ping",
            message=message,
        )
        return message


async def _async_main(sidecar_uri: str) -> None:
    operator = PingPongOperator()
    await operator.async_runUntilStopped(sidecar_uri)


def main(argv: Optional[list[str]] = None) -> None:
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(
        description="Start a PingPongOperator and connect it to an OperatorSidecar."
    )
    parser.add_argument(
        "--sidecar-uri",
        default="tcp://127.0.0.1:50051",
        help="OperatorSidecar URI to connect to (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    try:
        asyncio.run(_async_main(args.sidecar_uri))
    except KeyboardInterrupt:
        logging.info("PingPongOperator interrupted, shutting down.")


if __name__ == "__main__":
    main()
