from __future__ import annotations

import unittest

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumecode.test_apps.promise_smoketest.chunk_worker_operator import ChunkWorkerOperator
from lumecode.test_apps.promise_smoketest.chunk_worker_operator import mergeChunks
from lumecode.actgraph.runtime.v1.operator.promise import RegisteredTask


def _embedding(index: int) -> promise_smoketest_pb2.ChunkEmbedding:
    return promise_smoketest_pb2.ChunkEmbedding(document_id="d", chunk_index=index, digest=f"x{index}", task_epoch=1)


class ChunkWorkerOperatorTests(unittest.TestCase):
    def test_tasksAreRegisteredUnderTheirNames(self) -> None:
        self.assertIsInstance(ChunkWorkerOperator.async_embedChunk, RegisteredTask)
        self.assertEqual(ChunkWorkerOperator.async_embedChunk.name, "embed_chunk")
        self.assertEqual(ChunkWorkerOperator.async_merge.name, "merge")
        self.assertIs(ChunkWorkerOperator.async_merge.outputType, promise_smoketest_pb2.MergeMarker)
        call = ChunkWorkerOperator.async_merge(promise_smoketest_pb2.MergeTask(document_id="d", chunk_count=2))
        self.assertTrue(call.spec().startswith(b"merge\x00"))

    def test_mergeChunksKeepsChunkOrderAndTheMarker(self) -> None:
        marker = promise_smoketest_pb2.MergeMarker(document_id="d", chunk_count=2, task_epoch=1)
        merged = mergeChunks(documentId="d", marker=marker, embeddings=[_embedding(0), _embedding(1)])
        self.assertEqual(list(merged.embeddings), [_embedding(0), _embedding(1)])
        self.assertEqual(merged.merge_marker, marker)
        self.assertEqual(merged.document_id, "d")

    def test_mergeChunksFailsOnAValueOfAnotherChunk(self) -> None:
        marker = promise_smoketest_pb2.MergeMarker(document_id="d", chunk_count=2, task_epoch=1)
        with self.assertRaisesRegex(RuntimeError, "chunk 0 answered for chunk 1"):
            mergeChunks(documentId="d", marker=marker, embeddings=[_embedding(1), _embedding(0)])

    def test_mergeChunksFailsWhenTheMarkerIsNotAMergeMarker(self) -> None:
        with self.assertRaisesRegex(TypeError, "not MergeMarker"):
            mergeChunks(documentId="d", marker=_embedding(0), embeddings=[_embedding(0)])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
