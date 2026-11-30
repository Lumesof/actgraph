"""Run the Promise smoke test against a cluster's cluster API.

Phase 1 sends `--document-count` documents and checks each reply. Phase 2
sends one document whose first chunk task sleeps `--slow-task-ms`, longer than
the substrate's 60 s default ack window, and checks that its reply still
arrives once and every task ran on its first delivery. Phase 3 sends one
document whose activation fails after making its chunk Promises on its first
delivery, and checks that the redelivery got the same Promises back. Phase 4, last so no other document is
affected, sends one document whose chunk 0 task exits its replica's process on
the first attempt, and checks that chunk 0 ran again with epoch 2 and every
other task once. Each line prints the collector's receipt count for the
document.

The cluster is named by `--cluster-api-url` alone; every request goes through
the ActGraph SDK (`lumecode/test_apps/smoke_test/cluster_api_access.py`). For a local
or self-hosted cluster that URL is a port-forward to its gateway:

    kubectl -n <namespace> port-forward svc/cluster-api 8080:80
    ... --cluster-api-url=http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import sys
import uuid
from typing import Sequence

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_ACTIVATION_SUFFIX
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_TASK_SUFFIX
from lumecode.test_apps.promise_smoketest.smoke_flow import buildDeterministicDocuments
from lumecode.test_apps.promise_smoketest.smoke_flow import buildReplayDocument
from lumecode.test_apps.promise_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.promise_smoketest.smoke_flow import verifyCollectedDocument
from lumecode.test_apps.smoke_test.cluster_api_access import (
    addClusterApiArguments,
    async_cancelAndAwaitCancelled,
    async_openClusterApiClient,
    async_submitAndAwaitStarted,
    resolveClusterApiUrl,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    CapabilityTokenError,
    addCapabilityTokenArguments,
    resolveCapabilityToken,
)
from lumesof.actgraph import Client, ClusterApiError, Job

_DEFAULT_OWNER = "smoke-test@example.com"
_DEFAULT_APP_ID = "smoke-test-promise"
_DEFAULT_DOCUMENT_COUNT = 20
_DEFAULT_MAX_CONCURRENCY = 4
# Past the substrate's default ack window of 60 s.
_DEFAULT_SLOW_TASK_MS = 75_000

_SMOKE_RPC_TIMEOUT_MS = 60_000
# The slow document's call waits for its sleeping task on top of the normal timeout.
_SLOW_RPC_EXTRA_TIMEOUT_MS = 60_000
# The task-replay document waits for the dead replica's restart and for chunk
# 0's delivery to pass the 60 s ack window before it is delivered again: two
# ack windows plus three minutes for the restart.
_TASK_REPLAY_RPC_TIMEOUT_MS = 2 * 60_000 + 180_000
_START_JOB_READY_TIMEOUT_SECONDS = 500.0
_CANCEL_TIMEOUT_SECONDS = 500.0
_DOCUMENT_TYPE_URL = f"type.googleapis.com/{promise_smoketest_pb2.Document.DESCRIPTOR.full_name}"
_ENABLE_DEBUG_REFUSAL = (
    "--enable-debug is no longer supported: the cluster API has no option to keep a failed "
    "job's resources (managed cluster API boundary design O9)."
)


@dataclass(frozen=True)
class PromiseSubmission:
    """What the smoke run submits: the DAG bytes and the token bound to them."""

    owner: str
    serializedDag: bytes
    capabilityToken: str
    appId: str


def _printLaunchError(exc: Exception) -> None:
    if isinstance(exc, ClusterApiError) and exc.code == "CLUSTER_NOT_REACHABLE" and exc.status == 0:
        # The SDK's own (status 0): nothing was sent (boundary design §14). An
        # answered `CLUSTER_NOT_REACHABLE` (an HTTP answer) is a refusal below.
        print(f"ERROR: the cluster API is unreachable: {exc.message}", file=sys.stderr)
        return
    if isinstance(exc, ClusterApiError):
        print(
            f"ERROR: the cluster API refused the request: {exc.code} (HTTP {exc.status}, "
            f"request {exc.request_id or '<none>'}): {exc.message}",
            file=sys.stderr,
        )
        return
    print(f"ERROR: {exc}", file=sys.stderr)


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Launch the Promise composition smoke test against a cluster's cluster API.",
    )
    addClusterApiArguments(parser)
    parser.add_argument(
        "--cluster-id",
        required=True,
        help=(
            "The cluster's UUID, as `lumectl clusters list` shows it; a `fake` "
            "cluster's fixed capability token is found by it. There is no default."
        ),
    )
    parser.add_argument("--owner", default=_DEFAULT_OWNER, help="SubmitJob owner")
    parser.add_argument("--app-id", default=_DEFAULT_APP_ID, help="Sync app id used for the smoke job")
    parser.add_argument("--enable-debug", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--entrypoint-image", required=True, help="Entrypoint operator image URL")
    parser.add_argument("--chunk-worker-image", required=True, help="Chunk worker operator image URL")
    parser.add_argument("--collector-image", required=True, help="Collector operator image URL")
    parser.add_argument(
        "--document-count",
        type=int,
        default=_DEFAULT_DOCUMENT_COUNT,
        help=f"Number of documents in phase 1 (default: {_DEFAULT_DOCUMENT_COUNT})",
    )
    parser.add_argument(
        "--max-concurrency",
        type=int,
        default=_DEFAULT_MAX_CONCURRENCY,
        help=f"Maximum in-flight phase 1 requests (default: {_DEFAULT_MAX_CONCURRENCY})",
    )
    parser.add_argument(
        "--slow-task-ms",
        type=int,
        default=_DEFAULT_SLOW_TASK_MS,
        help=(
            "How long the phase 2 document's first chunk task sleeps; keep it above the "
            f"substrate's ack window (default: {_DEFAULT_SLOW_TASK_MS})"
        ),
    )
    addCapabilityTokenArguments(parser)
    return parser


def validateArgs(args: argparse.Namespace) -> str:
    """The cluster API URL, once every flag is usable.

    Raises:
        ValueError: (or `ClusterApiTargetError`) naming the unusable flag.
    """
    if args.enable_debug:
        raise ValueError(_ENABLE_DEBUG_REFUSAL)
    if args.document_count <= 0:
        raise ValueError("--document-count must be greater than zero")
    if args.max_concurrency <= 0:
        raise ValueError("--max-concurrency must be greater than zero")
    if args.slow_task_ms <= 0:
        raise ValueError("--slow-task-ms must be greater than zero")
    return resolveClusterApiUrl(args)


def buildSubmission(args: argparse.Namespace, dag: dag_pb2.Dag) -> PromiseSubmission:
    """What the smoke run submits, token included, as `lumectl jobs submit` resolves it.

    The DAG is serialized once and those bytes are submitted, because the
    token is bound to their hash.
    """
    dagBytes = dag.SerializeToString()
    capabilityToken = resolveCapabilityToken(
        args,
        dag_bytes=dagBytes,
        cluster_id=uuid.UUID(args.cluster_id.strip()),
        authority_mode=args.service_identity_authority,
    )
    return PromiseSubmission(
        owner=args.owner.strip(),
        serializedDag=dagBytes,
        capabilityToken=capabilityToken,
        appId=args.app_id.strip(),
    )


async def async_submitPromiseJob(
    client: Client,
    submission: PromiseSubmission,
    *,
    startTimeoutSeconds: float = _START_JOB_READY_TIMEOUT_SECONDS,
    report: Callable[[str], None] = print,
) -> Job:
    """Submit the smoke job and wait until it has started."""
    report("Submitting job")
    return await async_submitAndAwaitStarted(
        client,
        owner=submission.owner,
        serializedDag=submission.serializedDag,
        capabilityToken=submission.capabilityToken,
        appId=submission.appId,
        startTimeoutSeconds=startTimeoutSeconds,
        report=report,
    )


async def asyncCallDocument(
    syncClient,
    *,
    document: promise_smoketest_pb2.Document,
    timeoutMs: int,
    idempotencyKey: str | None = None,
) -> tuple[list[str], int]:
    """Send one document as one call; return the reply's failures and the collector's receipt count.

    The failures are empty when the reply passes, and the count is 0 when
    there is no reply. An unkeyed call is sent once and never retried here: a
    retry is a second request. Phases 2 and 4 outlive the cluster API's 90 s
    request ceiling, so they send `idempotencyKey`, and the SDK resends a
    keyed call held past that ceiling (and a resend that failed) with the same
    key until its deadline; the key keeps it one call, which the collector's
    receipt count still checks.
    """
    try:
        responsePayload = await syncClient.async_call(
            payload=document.SerializeToString(),
            payloadTypeUrl=_DOCUMENT_TYPE_URL,
            timeoutMs=timeoutMs,
            idempotencyKey=idempotencyKey,
        )
    except Exception as exc:  # noqa: BLE001 - every call failure is a test failure
        return [f"{document.document_id}: call failed: {type(exc).__name__}: {exc}"], 0
    if not responsePayload:
        return [f"{document.document_id}: empty reply"], 0
    collected = promise_smoketest_pb2.CollectedDocument()
    collected.ParseFromString(responsePayload)
    return verifyCollectedDocument(document=document, collected=collected), collected.times_seen


async def asyncRunDocuments(
    syncClient,
    *,
    documents: Sequence[promise_smoketest_pb2.Document],
    maxConcurrency: int,
    timeoutMs: int,
    idempotencyRunId: str | None = None,
) -> list[str]:
    """Send every document, at most `maxConcurrency` at a time, and print each result.

    With `idempotencyRunId`, each document's call carries the idempotency key
    `<idempotencyRunId>-<document_id>`: fresh per document and per run.
    """

    semaphore = asyncio.Semaphore(maxConcurrency)

    async def _asyncRunOne(document: promise_smoketest_pb2.Document) -> list[str]:
        idempotencyKey = (
            None if idempotencyRunId is None else f"{idempotencyRunId}-{document.document_id}"
        )
        async with semaphore:
            failures, timesSeen = await asyncCallDocument(
                syncClient, document=document, timeoutMs=timeoutMs, idempotencyKey=idempotencyKey
            )
        status = "FAIL" if failures else "PASS"
        print(f"  {status}  {document.document_id} chunks={len(document.chunks)} collector_receipts={timesSeen}")
        for failure in failures:
            print(f"        {failure}")
        return failures

    results = await asyncio.gather(*[_asyncRunOne(document) for document in documents])
    return [failure for failures in results for failure in failures]


async def asyncRunPhases(
    syncClient,
    *,
    documentCount: int,
    maxConcurrency: int,
    slowTaskMs: int,
    runId: str,
) -> tuple[list[str], int]:
    """Run the four phases on `syncClient`; return the failures and the number of documents sent.

    Phases 2 and 4 outlast the cluster API's 90 s request ceiling by design,
    so their calls carry an idempotency key made from `runId`; phases 1 and 3
    fit inside it and are sent without one.
    """
    documents = buildDeterministicDocuments(documentCount=documentCount)
    slowDocument = buildDeterministicDocuments(documentCount=1, idPrefix="slow", slowTaskMs=slowTaskMs)[0]
    print(f"Phase 1: {len(documents)} documents, max_concurrency={maxConcurrency}")
    failures = await asyncRunDocuments(
        syncClient,
        documents=documents,
        maxConcurrency=maxConcurrency,
        timeoutMs=_SMOKE_RPC_TIMEOUT_MS,
    )
    print(f"Phase 2: one document whose first chunk task sleeps {slowTaskMs} ms")
    failures += await asyncRunDocuments(
        syncClient,
        documents=[slowDocument],
        maxConcurrency=1,
        timeoutMs=slowTaskMs + _SLOW_RPC_EXTRA_TIMEOUT_MS,
        idempotencyRunId=runId,
    )
    print("Phase 3: one document whose activation fails after making its Promises on its first delivery")
    failures += await asyncRunDocuments(
        syncClient,
        documents=[buildReplayDocument(suffix=FAIL_ACTIVATION_SUFFIX)],
        maxConcurrency=1,
        timeoutMs=_SMOKE_RPC_TIMEOUT_MS,
    )
    print("Phase 4: one document whose chunk 0 task exits its replica on the first attempt")
    failures += await asyncRunDocuments(
        syncClient,
        documents=[buildReplayDocument(suffix=FAIL_TASK_SUFFIX)],
        maxConcurrency=1,
        timeoutMs=_TASK_REPLAY_RPC_TIMEOUT_MS,
        idempotencyRunId=runId,
    )
    return failures, len(documents) + 3


async def asyncRunSmokeTest(args: argparse.Namespace) -> int:
    clusterApiUrl = validateArgs(args)
    dag = buildSyncDag(
        entrypointImage=args.entrypoint_image.strip(),
        chunkWorkerImage=args.chunk_worker_image.strip(),
        collectorImage=args.collector_image.strip(),
    )
    submission = buildSubmission(args, dag)

    async with async_openClusterApiClient(clusterApiUrl) as client:
        job = await async_submitPromiseJob(client, submission)
        print(f"Job started (job_id={job.id()})")

        failures, total = await asyncRunPhases(
            job.syncClient(),
            documentCount=args.document_count,
            maxConcurrency=args.max_concurrency,
            slowTaskMs=args.slow_task_ms,
            runId=uuid.uuid4().hex,
        )
        failedDocuments = len({failure.split(":", 1)[0] for failure in failures})
        if failures:
            print(f"\nSMOKE TEST FAILED ({failedDocuments}/{total} assertions failed)")
            return 1

        print(f"\nSMOKE TEST PASSED ({total}/{total} assertions passed)")
        print("Cancelling smoke-test job")
        await async_cancelAndAwaitCancelled(
            client, job.id(), reason="smoke test cleanup", timeoutSeconds=_CANCEL_TIMEOUT_SECONDS
        )
        print(f"CancelJob issued for job_id={job.id()}")
        return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = buildParser()
    args = parser.parse_args(argv)
    try:
        return asyncio.run(asyncRunSmokeTest(args))
    except KeyboardInterrupt:
        return 130
    except (
        ClusterApiError,
        TimeoutError,
        RuntimeError,
        CapabilityTokenError,
        ValueError,
    ) as exc:
        # `RuntimeError`: the job reached a status it never leaves (an image
        # that does not pull fails it) before `STARTED`.
        _printLaunchError(exc)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
