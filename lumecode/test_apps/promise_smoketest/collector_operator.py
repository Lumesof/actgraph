"""The sink on the chunk worker's `merged` egress. Its output is the sync reply.

It logs one line per receipt and puts this process's receipt count for the
document in the reply. The standalone test counts the log lines; the launch
test prints the count.
"""

from __future__ import annotations

import logging
from collections import Counter
from typing import Optional

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumesof.actgraph import Operator, Proto, operator_ports

LOG = logging.getLogger(__name__)


@operator_ports(
    {
        "ingress": [
            {
                "name": "merged",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": promise_smoketest_pb2.MergedDocument.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "output",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": promise_smoketest_pb2.CollectedDocument.DESCRIPTOR.full_name,
            },
        ],
    }
)
class CollectorOperator(Operator):
    def __init__(self) -> None:
        super().__init__()
        self._timesSeen: Counter[str] = Counter()

    @Operator.on_ingress("merged")
    async def async_handleMerged(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, promise_smoketest_pb2.MergedDocument):
            raise TypeError(f"CollectorOperator expects MergedDocument, got {type(message).__name__}")
        self._timesSeen[message.document_id] += 1
        timesSeen = self._timesSeen[message.document_id]
        LOG.info(f"collector received doc={message.document_id} seq={timesSeen}")
        await self.async_emit(
            output_port="output",
            message=promise_smoketest_pb2.CollectedDocument(merged=message, times_seen=timesSeen),
        )
        return Proto.opnet_types.Result(ok=True)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    CollectorOperator.runMain(argv)


if __name__ == "__main__":
    main()
