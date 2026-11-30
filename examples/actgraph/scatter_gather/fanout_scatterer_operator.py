from __future__ import annotations

from google.protobuf import duration_pb2
from google.protobuf import timestamp_pb2

from lumesof.actgraph import Operator, Proto, operator_ports


@operator_ports(
    {
        "ingress": [
            {
                "name": "start",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": timestamp_pb2.Timestamp.DESCRIPTOR.full_name,
            },
        ],
        "egress": [],
        "scatter": [
            {
                "name": "fanout",
                "egress": [
                    {
                        "name": "left",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": timestamp_pb2.Timestamp.DESCRIPTOR.full_name,
                    },
                    {
                        "name": "right",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": duration_pb2.Duration.DESCRIPTOR.full_name,
                    },
                ],
            },
        ],
        "gather": [],
    }
)
class FanoutScattererOperator(Operator):
    @Operator.on_ingress("start")
    async def handleStart(self, *, input_port: str, message):
        del input_port
        await self.async_scatter(
            output_port="fanout",
            master_context=self.currentMessageContext(),
            timeout_ms=2000,
            messages={
                "left": (None, timestamp_pb2.Timestamp(seconds=message.seconds + 1)),
                "right": (None, duration_pb2.Duration(seconds=message.seconds)),
            },
        )
        return Proto.opnet_types.Result(ok=True)
