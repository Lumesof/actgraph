"""The Promise smoke DAG, its documents, and the checks on each reply."""

from __future__ import annotations

import random

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_ACTIVATION_SUFFIX
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_TASK_SUFFIX
from lumecode.test_apps.promise_smoketest.chunk_utils import embedChunkText
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumesof.actgraph import (
    Graph,
    OperatorImageDescriptor,
    OperatorPortDescriptor,
    graph_type,
    materialize,
)

ENTRYPOINT_OPERATOR = "entrypoint"
CHUNK_WORKER_OPERATOR = "chunk-worker"
COLLECTOR_OPERATOR = "collector"
CHUNK_WORKER_REPLICAS = 2

_DOCUMENT_TYPE = promise_smoketest_pb2.Document.DESCRIPTOR.full_name
_MERGED_TYPE = promise_smoketest_pb2.MergedDocument.DESCRIPTOR.full_name
_COLLECTED_TYPE = promise_smoketest_pb2.CollectedDocument.DESCRIPTOR.full_name

_WORDS = ("alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel")


def buildDeterministicDocuments(
    *,
    documentCount: int,
    idPrefix: str = "doc",
    slowTaskMs: int = 0,
) -> list[promise_smoketest_pb2.Document]:
    """Documents of 2 to 6 chunks each, the same on every call."""

    rng = random.Random(20261105)
    documents = []
    for documentIndex in range(documentCount):
        chunkCount = rng.randint(2, 6)
        chunks = [
            " ".join(rng.choice(_WORDS) for _ in range(rng.randint(3, 8))) + f" #{documentIndex}.{chunkIndex}"
            for chunkIndex in range(chunkCount)
        ]
        documents.append(
            promise_smoketest_pb2.Document(
                document_id=f"{idPrefix}-{documentIndex}",
                chunks=chunks,
                slow_task_ms=slowTaskMs,
            )
        )
    return documents


def buildReplayDocument(*, suffix: str) -> promise_smoketest_pb2.Document:
    """One deterministic document whose id ends with `suffix`, FAIL_TASK_SUFFIX or FAIL_ACTIVATION_SUFFIX."""

    if suffix not in (FAIL_TASK_SUFFIX, FAIL_ACTIVATION_SUFFIX):
        raise ValueError(f"unknown replay suffix {suffix!r}")
    document = buildDeterministicDocuments(documentCount=1, idPrefix="replay")[0]
    document.document_id = f"replay{suffix}"
    return document


def verifyCollectedDocument(
    *,
    document: promise_smoketest_pb2.Document,
    collected: promise_smoketest_pb2.CollectedDocument,
) -> list[str]:
    """Return every way the reply breaks the document's expected outcome; empty when it holds.

    The reply must hold one value per chunk in chunk order with the right
    digest. Each task, the merge task included, ran on its first delivery,
    except chunk 0 of a FAIL_TASK_SUFFIX document, which must have run on its
    second. A FAIL_ACTIVATION_SUFFIX document's chunk Promises must have been
    replayed by its redelivery; a plain document's must not. Those of a
    FAIL_TASK_SUFFIX document are not checked, because its activation may have
    died with the replica.
    """

    documentId = document.document_id
    failTask = documentId.endswith(FAIL_TASK_SUFFIX)
    failActivation = documentId.endswith(FAIL_ACTIVATION_SUFFIX)
    failures: list[str] = []
    merged = collected.merged
    if merged.document_id != documentId:
        failures.append(f"{documentId}: reply is for document_id={merged.document_id!r}")
    chunkIndexes = [embedding.chunk_index for embedding in merged.embeddings]
    if chunkIndexes != list(range(len(document.chunks))):
        failures.append(
            f"{documentId}: chunk outputs {chunkIndexes}, expected each of 0..{len(document.chunks) - 1} once"
        )
    for embedding in merged.embeddings:
        if 0 <= embedding.chunk_index < len(document.chunks):
            expectedDigest = embedChunkText(text=document.chunks[embedding.chunk_index])
            if embedding.digest != expectedDigest:
                failures.append(
                    f"{documentId}: chunk {embedding.chunk_index} digest {embedding.digest}, expected {expectedDigest}"
                )
        expectedEpoch = 2 if failTask and embedding.chunk_index == 0 else 1
        if embedding.task_epoch != expectedEpoch:
            failures.append(
                f"{documentId}: chunk {embedding.chunk_index} task ran with epoch {embedding.task_epoch}, "
                f"expected {expectedEpoch}"
            )
    marker = merged.merge_marker
    if marker.document_id != documentId or marker.chunk_count != len(document.chunks):
        failures.append(f"{documentId}: merge marker {marker} does not match the document")
    if marker.task_epoch != 1:
        failures.append(f"{documentId}: merge task ran with epoch {marker.task_epoch}, expected 1")
    if not failTask and merged.promises_replayed != failActivation:
        failures.append(f"{documentId}: promises_replayed={merged.promises_replayed}, expected {failActivation}")
    return failures


@graph_type("sync")
class _PromiseSmokeGraph(Graph):
    def __init__(self, *, entrypointImage: str, chunkWorkerImage: str, collectorImage: str) -> None:
        self._entrypointImage = entrypointImage
        self._chunkWorkerImage = chunkWorkerImage
        self._collectorImage = collectorImage

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("promise-smoketest-sync")
        self.createOperatorFromImageDescriptor(
            name=ENTRYPOINT_OPERATOR,
            descriptor=_descriptor(
                imageUrl=self._entrypointImage,
                ingress=("input", _DOCUMENT_TYPE),
                egress=("document", _DOCUMENT_TYPE),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name=CHUNK_WORKER_OPERATOR,
            descriptor=_descriptor(
                imageUrl=self._chunkWorkerImage,
                ingress=("document", _DOCUMENT_TYPE),
                egress=("merged", _MERGED_TYPE),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name=COLLECTOR_OPERATOR,
            descriptor=_descriptor(
                imageUrl=self._collectorImage,
                ingress=("merged", _MERGED_TYPE),
                egress=("output", _COLLECTED_TYPE),
            ),
        )
        self.setIngress(
            to={"operator_name": ENTRYPOINT_OPERATOR, "port_name": "input"},
            linkName="inject-input",
        )
        self.connect(
            from_={"operator_name": ENTRYPOINT_OPERATOR, "port_name": "document"},
            to={"operator_name": CHUNK_WORKER_OPERATOR, "port_name": "document"},
            linkName="entrypoint-to-chunk-worker",
        )
        self.connect(
            from_={"operator_name": CHUNK_WORKER_OPERATOR, "port_name": "merged"},
            to={"operator_name": COLLECTOR_OPERATOR, "port_name": "merged"},
            linkName="chunk-worker-to-collector",
        )
        self.setEgress(
            from_={"operator_name": COLLECTOR_OPERATOR, "port_name": "output"},
            linkName="retrieve-output",
        )
        return self.createDag()


def buildSyncDag(*, entrypointImage: str, chunkWorkerImage: str, collectorImage: str) -> dag_pb2.Dag:
    """The sync DAG: entrypoint -> chunk worker (two replicas) -> collector."""

    dag = _PromiseSmokeGraph(
        entrypointImage=entrypointImage,
        chunkWorkerImage=chunkWorkerImage,
        collectorImage=collectorImage,
    ).materializeDag()
    # The Graph API has no replica setting, so set the chunk worker's on the DAG.
    for operator in dag.operators:
        if operator.name == CHUNK_WORKER_OPERATOR:
            operator.instance_policy.num_min_instances = CHUNK_WORKER_REPLICAS
            operator.instance_policy.num_max_instances = CHUNK_WORKER_REPLICAS
    return dag


def _descriptor(
    *,
    imageUrl: str,
    ingress: tuple[str, str],
    egress: tuple[str, str],
) -> OperatorImageDescriptor:
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=(
            _port(name=ingress[0], direction="ingress", typeUrl=ingress[1]),
            _port(name=egress[0], direction="egress", typeUrl=egress[1]),
        ),
    )


def _port(*, name: str, direction: str, typeUrl: str) -> OperatorPortDescriptor:
    return OperatorPortDescriptor(
        name=name,
        direction=direction,
        serializationFormat="PROTO",
        typeUrl=typeUrl,
    )
