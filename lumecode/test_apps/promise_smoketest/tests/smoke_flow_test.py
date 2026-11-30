from __future__ import annotations

import unittest

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_ACTIVATION_SUFFIX
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_TASK_SUFFIX
from lumecode.test_apps.promise_smoketest.chunk_utils import embedChunkText
from lumecode.test_apps.promise_smoketest.smoke_flow import buildDeterministicDocuments
from lumecode.test_apps.promise_smoketest.smoke_flow import buildReplayDocument
from lumecode.test_apps.promise_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.promise_smoketest.smoke_flow import verifyCollectedDocument
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2


def _goodReply(
    document: promise_smoketest_pb2.Document,
    *,
    chunkZeroEpoch: int = 1,
    promisesReplayed: bool = False,
) -> promise_smoketest_pb2.CollectedDocument:
    merged = promise_smoketest_pb2.MergedDocument(document_id=document.document_id, promises_replayed=promisesReplayed)
    for index, text in enumerate(document.chunks):
        merged.embeddings.add(
            document_id=document.document_id,
            chunk_index=index,
            digest=embedChunkText(text=text),
            task_epoch=chunkZeroEpoch if index == 0 else 1,
        )
    merged.merge_marker.document_id = document.document_id
    merged.merge_marker.chunk_count = len(document.chunks)
    merged.merge_marker.task_epoch = 1
    return promise_smoketest_pb2.CollectedDocument(merged=merged, times_seen=1)


class SmokeFlowTests(unittest.TestCase):
    def test_buildSyncDagWiresTheThreeOperatorsWithTwoChunkWorkers(self) -> None:
        dag = buildSyncDag(
            entrypointImage="registry/entrypoint@sha256:111",
            chunkWorkerImage="registry/chunk-worker@sha256:222",
            collectorImage="registry/collector@sha256:333",
        )

        self.assertEqual(dag.graph_type, dag_pb2.SYNC)
        self.assertEqual((dag.dag_ingress.operator, dag.dag_ingress.port), ("entrypoint", "input"))
        self.assertEqual((dag.dag_egress.operator, dag.dag_egress.port), ("collector", "output"))
        operators = {operator.name: operator for operator in dag.operators}
        self.assertEqual(set(operators), {"entrypoint", "chunk-worker", "collector"})
        self.assertEqual(operators["chunk-worker"].image_url, "registry/chunk-worker@sha256:222")
        self.assertEqual(operators["chunk-worker"].instance_policy.num_min_instances, 2)
        self.assertEqual(operators["chunk-worker"].instance_policy.num_max_instances, 2)
        self.assertEqual(operators["entrypoint"].instance_policy.num_min_instances, 1)
        self.assertEqual(operators["collector"].instance_policy.num_min_instances, 1)
        links = {link.name: link for link in dag.links}
        self.assertEqual(
            (
                links["entrypoint-to-chunk-worker"].egress_endpoints[0].port.operator,
                links["entrypoint-to-chunk-worker"].ingress_operator,
            ),
            ("entrypoint", "chunk-worker"),
        )
        self.assertEqual(
            (
                links["chunk-worker-to-collector"].egress_endpoints[0].port.operator,
                links["chunk-worker-to-collector"].ingress_operator,
            ),
            ("chunk-worker", "collector"),
        )
        self.assertEqual(links["chunk-worker-to-collector"].ingress_port, "merged")

    def test_buildDeterministicDocumentsIsStableAndCarriesTheSlowSleep(self) -> None:
        first = buildDeterministicDocuments(documentCount=5)
        self.assertEqual(first, buildDeterministicDocuments(documentCount=5))
        self.assertEqual([document.document_id for document in first], [f"doc-{i}" for i in range(5)])
        for document in first:
            self.assertGreaterEqual(len(document.chunks), 2)
            self.assertEqual(document.slow_task_ms, 0)
        slow = buildDeterministicDocuments(documentCount=1, idPrefix="slow", slowTaskMs=75_000)[0]
        self.assertEqual((slow.document_id, slow.slow_task_ms), ("slow-0", 75_000))

    def test_verifyCollectedDocumentAcceptsACorrectReply(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        self.assertEqual(verifyCollectedDocument(document=document, collected=_goodReply(document)), [])

    def test_buildReplayDocumentEndsWithTheSuffix(self) -> None:
        self.assertEqual(buildReplayDocument(suffix=FAIL_TASK_SUFFIX).document_id, "replay-fail-task")
        self.assertEqual(buildReplayDocument(suffix=FAIL_ACTIVATION_SUFFIX).document_id, "replay-fail-activation")
        with self.assertRaises(ValueError):
            buildReplayDocument(suffix="-other")

    def test_verifyCollectedDocumentRequiresChunkZeroOnItsSecondAttemptForAFailTaskDocument(self) -> None:
        document = buildReplayDocument(suffix=FAIL_TASK_SUFFIX)
        self.assertEqual(
            verifyCollectedDocument(document=document, collected=_goodReply(document, chunkZeroEpoch=2)), []
        )
        # The activation may have died with the replica, so replayed Promises are fine too.
        self.assertEqual(
            verifyCollectedDocument(
                document=document, collected=_goodReply(document, chunkZeroEpoch=2, promisesReplayed=True)
            ),
            [],
        )
        failures = verifyCollectedDocument(document=document, collected=_goodReply(document))
        self.assertEqual(failures, ["replay-fail-task: chunk 0 task ran with epoch 1, expected 2"])

    def test_verifyCollectedDocumentRejectsASecondRunOfAnotherChunkOfAFailTaskDocument(self) -> None:
        document = buildReplayDocument(suffix=FAIL_TASK_SUFFIX)
        reply = _goodReply(document, chunkZeroEpoch=2)
        reply.merged.embeddings[1].task_epoch = 2
        failures = verifyCollectedDocument(document=document, collected=reply)
        self.assertEqual(failures, ["replay-fail-task: chunk 1 task ran with epoch 2, expected 1"])

    def test_verifyCollectedDocumentRequiresReplayedPromisesForAFailActivationDocument(self) -> None:
        document = buildReplayDocument(suffix=FAIL_ACTIVATION_SUFFIX)
        self.assertEqual(
            verifyCollectedDocument(document=document, collected=_goodReply(document, promisesReplayed=True)), []
        )
        failures = verifyCollectedDocument(document=document, collected=_goodReply(document))
        self.assertEqual(failures, ["replay-fail-activation: promises_replayed=False, expected True"])

    def test_verifyCollectedDocumentRejectsReplayedPromisesForAPlainDocument(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        failures = verifyCollectedDocument(document=document, collected=_goodReply(document, promisesReplayed=True))
        self.assertEqual(failures, ["doc-0: promises_replayed=True, expected False"])

    def test_verifyCollectedDocumentRejectsARedeliveredTask(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        reply = _goodReply(document)
        reply.merged.embeddings[0].task_epoch = 2
        reply.merged.merge_marker.task_epoch = 2
        failures = verifyCollectedDocument(document=document, collected=reply)
        self.assertEqual(len(failures), 2)
        self.assertIn("chunk 0 task ran with epoch 2", failures[0])
        self.assertIn("merge task ran with epoch 2", failures[1])

    def test_verifyCollectedDocumentRejectsAMissingOrRepeatedChunk(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        reply = _goodReply(document)
        reply.merged.embeddings[1].CopyFrom(reply.merged.embeddings[0])
        failures = verifyCollectedDocument(document=document, collected=reply)
        self.assertEqual(len(failures), 1)
        self.assertIn("expected each of 0..", failures[0])

    def test_verifyCollectedDocumentRejectsAWrongDigest(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        reply = _goodReply(document)
        reply.merged.embeddings[0].digest = "0" * 16
        failures = verifyCollectedDocument(document=document, collected=reply)
        self.assertEqual(len(failures), 1)
        self.assertIn("chunk 0 digest", failures[0])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
