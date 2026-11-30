from __future__ import annotations

from google.protobuf import duration_pb2
from google.protobuf import timestamp_pb2

from lumesof.actgraph import Operator, Proto, operator_ports


@operator_ports(
    {
        "ingress": [],
        "egress": [
            {
                "name": "aggregated",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": timestamp_pb2.Timestamp.DESCRIPTOR.full_name,
            },
        ],
        "scatter": [],
        "gather": [
            {
                "name": "aggregate",
                "ingress": [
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
    }
)
class AggregateGathererOperator(Operator):
    @Operator.on_gather("aggregate")
    async def handleAggregate(self, *, input_port: str, message):
        del input_port
        left = message["left"]
        right = message["right"]
        combined = timestamp_pb2.Timestamp()
        combined.seconds = left.seconds + right.seconds
        await self.async_emit(
            output_port="aggregated",
            message=combined,
        )
        return Proto.opnet_types.Result(ok=True)
