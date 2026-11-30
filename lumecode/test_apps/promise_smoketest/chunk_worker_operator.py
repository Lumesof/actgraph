"""Splits each document into chunk tasks over this operator's replicas, one Promise per task.

The activation makes one `embed_chunk` Promise per chunk, each with the
explicit key `chunk/<index>`, and awaits them together (dataflow model §5).
It then makes one `merge` Promise, keyed `merge`, whose task returns the
merge marker. It builds the merged document from the chunk values in chunk
order and the marker, and emits it on its `merged` egress. The keys make a
redelivery of the same document get the same roots back, whatever it did
before.

Two document id suffixes force a redelivery: `-fail-task` exits the process
on chunk 0's first task attempt, and `-fail-activation` raises after making
the chunk Promises on the handler's first delivery.
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any, Optional, Sequence

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_ACTIVATION_SUFFIX
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_TASK_SUFFIX
from lumecode.test_apps.promise_smoketest.chunk_utils import embedChunkText
from lumesof.actgraph import Operator, Promise, Proto, operator_ports

LOG = logging.getLogger(__name__)

# Long enough for a task that sleeps past the ack window, plus the other tasks.
_AWAIT_TIMEOUT_SECONDS = 600.0


@operator_ports(
    {
        "ingress": [
            {
                "name": "document",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": promise_smoketest_pb2.Document.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "merged",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": promise_smoketest_pb2.MergedDocument.DESCRIPTOR.full_name,
            },
        ],
    }
)
class ChunkWorkerOperator(Operator):
    @Operator.task(
        "embed_chunk",
        input=promise_smoketest_pb2.ChunkTask,
        output=promise_smoketest_pb2.ChunkEmbedding,
    )
    async def async_embedChunk(self, *, promise: Promise, message) -> promise_smoketest_pb2.ChunkEmbedding:
        LOG.info(
            f"ChunkWorkerOperator task ran name=embed_chunk document_id={message.document_id} "
            f"chunk_index={message.chunk_index} epoch={promise.epoch} sleep_ms={message.sleep_ms}"
        )
        if message.document_id.endswith(FAIL_TASK_SUFFIX) and message.chunk_index == 0 and promise.epoch == 1:
            LOG.info(
                f"ChunkWorkerOperator exits the process on the first attempt document_id={message.document_id} "
                f"chunk_index=0"
            )
            os._exit(1)
        if message.sleep_ms > 0:
            await asyncio.sleep(message.sleep_ms / 1000)
        return promise_smoketest_pb2.ChunkEmbedding(
            document_id=message.document_id,
            chunk_index=message.chunk_index,
            digest=embedChunkText(text=message.text),
            task_epoch=promise.epoch,
        )

    @Operator.task(
        "merge",
        input=promise_smoketest_pb2.MergeTask,
        output=promise_smoketest_pb2.MergeMarker,
    )
    async def async_merge(self, *, promise: Promise, message) -> promise_smoketest_pb2.MergeMarker:
        LOG.info(
            f"ChunkWorkerOperator task ran name=merge document_id={message.document_id} epoch={promise.epoch}"
        )
        return promise_smoketest_pb2.MergeMarker(
            document_id=message.document_id,
            chunk_count=message.chunk_count,
            task_epoch=promise.epoch,
        )

    @Operator.on_ingress("document")
    async def async_handleDocument(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, promise_smoketest_pb2.Document):
            raise TypeError(f"ChunkWorkerOperator expects Document, got {type(message).__name__}")
        attempt = self.currentDeliveryAttempt()
        LOG.info(
            f"ChunkWorkerOperator handleDocument invoked document_id={message.document_id} "
            f"chunks={len(message.chunks)} attempt={attempt}"
        )
        made = [
            await self.async_makePromise(
                self.async_embedChunk(
                    promise_smoketest_pb2.ChunkTask(
                        document_id=message.document_id,
                        chunk_index=index,
                        text=text,
                        sleep_ms=message.slow_task_ms if index == 0 else 0,
                    )
                ),
                key=f"chunk/{index}",
            )
            for index, text in enumerate(message.chunks)
        ]
        promisesReplayed = bool(made) and all(future.replayed for _, future in made)
        if message.document_id.endswith(FAIL_ACTIVATION_SUFFIX) and attempt == 1:
            raise RuntimeError(
                f"ChunkWorkerOperator fails the first attempt after making its Promises "
                f"document_id={message.document_id}"
            )
        embeddings = await asyncio.gather(
            *(self.async_awaitFuture(future, timeout=_AWAIT_TIMEOUT_SECONDS) for _, future in made)
        )
        _, mergeFuture = await self.async_makePromise(
            self.async_merge(
                promise_smoketest_pb2.MergeTask(document_id=message.document_id, chunk_count=len(message.chunks))
            ),
            key="merge",
        )
        marker = await self.async_awaitFuture(mergeFuture, timeout=_AWAIT_TIMEOUT_SECONDS)
        merged = mergeChunks(documentId=message.document_id, marker=marker, embeddings=embeddings)
        merged.promises_replayed = promisesReplayed
        await self.async_emit(output_port="merged", message=merged)
        return Proto.opnet_types.Result(ok=True)


def mergeChunks(
    *,
    documentId: str,
    marker: Any,
    embeddings: Sequence[Any],
) -> promise_smoketest_pb2.MergedDocument:
    """Build the merged document from the chunk values, in chunk order, and the merge marker.

    Raises when a value is not a `ChunkEmbedding` of its chunk or the marker
    is not a `MergeMarker`.
    """

    if not isinstance(marker, promise_smoketest_pb2.MergeMarker):
        raise TypeError(f"document_id={documentId} merge value is {type(marker).__name__}, not MergeMarker")
    merged = promise_smoketest_pb2.MergedDocument(document_id=documentId)
    for index, embedding in enumerate(embeddings):
        if not isinstance(embedding, promise_smoketest_pb2.ChunkEmbedding):
            raise TypeError(f"document_id={documentId} chunk {index} is {type(embedding).__name__}, not ChunkEmbedding")
        if embedding.chunk_index != index:
            raise RuntimeError(f"document_id={documentId} chunk {index} answered for chunk {embedding.chunk_index}")
        merged.embeddings.append(embedding)
    merged.merge_marker.CopyFrom(marker)
    return merged


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    ChunkWorkerOperator.runMain(argv)


if __name__ == "__main__":
    main()
