from __future__ import annotations

import inspect
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from io import StringIO

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumecode.test_apps.promise_smoketest.chunk_utils import embedChunkText
from lumecode.test_apps.promise_smoketest.launch_test_main import asyncCallDocument
from lumecode.test_apps.promise_smoketest.launch_test_main import asyncRunPhases
from lumecode.test_apps.promise_smoketest.launch_test_main import _printLaunchError
from lumecode.test_apps.promise_smoketest.launch_test_main import buildParser
from lumecode.test_apps.promise_smoketest.launch_test_main import buildSubmission
from lumecode.test_apps.promise_smoketest.launch_test_main import main
from lumecode.test_apps.promise_smoketest.launch_test_main import validateArgs
from lumecode.test_apps.promise_smoketest.smoke_flow import buildDeterministicDocuments
from lumecode.test_apps.promise_smoketest.smoke_flow import buildSyncDag
from lumecode.actgraph.local_state import local_state
from lumesof.actgraph import ClusterApiError, SyncJobClient

_CLUSTER_API_URL = "--cluster-api-url=http://127.0.0.1:8080"
_IMAGE_ARGS = [
    # Every launcher needs the cluster's UUID: there is no default cluster.
    "--cluster-id=5a0c1000-0000-4000-8000-0000000000c1",
    "--entrypoint-image=registry/entrypoint@sha256:abc",
    "--chunk-worker-image=registry/chunk-worker@sha256:def",
    "--collector-image=registry/collector@sha256:ghi",
]


def _recordFakeCluster(clusterId: str, token: str) -> None:
    """What a `fake`-mode `lumectl` deploy records in the config directory the
    test points `LUMESOF_CONFIG_DIR` at: the cluster's row, then its fixed token."""
    with local_state.LocalStateStore.open() as store:
        store.upsertClusterForDeploy(
            clusterUuid=clusterId,
            clusterName="smoke-test-cluster",
            provider="local",
            kubeContext=None,
            namespace=None,
            clusterApiUrl=None,
            serviceIdentityAuthority="fake",
            provisionInputs={},
            deployInputs={},
            now=0,
        )
        store.writeFixedCapabilityToken(clusterId, token)


class _FakeSyncClient:
    """Stands in for the SDK's `SyncJobClient`, with its `async_call` signature
    (`test_theFakeHasTheSdksCallSignature` pins it): records each call and
    answers from a list."""

    def __init__(self, answers: list) -> None:
        self._answers = list(answers)
        self.calls: list[dict] = []

    async def async_call(
        self,
        *,
        payload: bytes,
        payloadTypeUrl: str,
        payloadSerializationFormat: int = 1,
        deadlineTsUnixMs: int = 0,
        timeoutMs: int = 0,
        readyWaitSeconds: float = 0.0,
        idempotencyKey: str | None = None,
    ) -> bytes:
        self.calls.append(
            {
                "payload": payload,
                "payloadTypeUrl": payloadTypeUrl,
                "timeoutMs": timeoutMs,
                "idempotencyKey": idempotencyKey,
            }
        )
        answer = self._answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _replyFor(document: promise_smoketest_pb2.Document, *, timesSeen: int = 1) -> bytes:
    merged = promise_smoketest_pb2.MergedDocument(document_id=document.document_id)
    for index, text in enumerate(document.chunks):
        merged.embeddings.add(
            document_id=document.document_id, chunk_index=index, digest=embedChunkText(text=text), task_epoch=1
        )
    merged.merge_marker.document_id = document.document_id
    merged.merge_marker.chunk_count = len(document.chunks)
    merged.merge_marker.task_epoch = 1
    return promise_smoketest_pb2.CollectedDocument(merged=merged, times_seen=timesSeen).SerializeToString()


class LaunchTestMainTests(unittest.IsolatedAsyncioTestCase):
    def test_buildParserDefaults(self) -> None:
        args = buildParser().parse_args([_CLUSTER_API_URL, *_IMAGE_ARGS])

        self.assertEqual(validateArgs(args), "http://127.0.0.1:8080")
        self.assertEqual(args.document_count, 20)
        self.assertEqual(args.max_concurrency, 4)
        self.assertEqual(args.slow_task_ms, 75_000)
        self.assertEqual(args.chunk_worker_image, "registry/chunk-worker@sha256:def")
        self.assertEqual(args.collector_image, "registry/collector@sha256:ghi")

    def test_everyRetiredDirectTargetFlagIsRefusedNamingTheClusterApiUrl(self) -> None:
        for flag in (
            "--public-host=127.0.0.1",
            "--flow-server=tcp://127.0.0.1:30070",
            "--config-service=tcp://127.0.0.1:30074",
            "--tls-ca-cert-path=/tmp/lumesof_roots.pem",
            "--tls",
            "--no-tls",
        ):
            with self.subTest(flag=flag):
                args = buildParser().parse_args([_CLUSTER_API_URL, flag, *_IMAGE_ARGS])
                with self.assertRaises(ValueError) as raised:
                    validateArgs(args)
                self.assertIn(f"{flag.split('=')[0]} no longer selects a cluster", str(raised.exception))
                self.assertIn("--cluster-api-url", str(raised.exception))

    def test_noClusterApiUrlEnableDebugAndBadCountsAreRefused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            validateArgs(buildParser().parse_args(_IMAGE_ARGS))
        self.assertIn("No cluster API URL", str(raised.exception))
        for flag, message in (
            ("--enable-debug", "--enable-debug is no longer supported"),
            ("--document-count=0", "--document-count must be greater than zero"),
            ("--max-concurrency=0", "--max-concurrency must be greater than zero"),
            ("--slow-task-ms=0", "--slow-task-ms must be greater than zero"),
        ):
            with self.subTest(flag=flag):
                with self.assertRaises(ValueError) as raised:
                    validateArgs(buildParser().parse_args([_CLUSTER_API_URL, flag, *_IMAGE_ARGS]))
                self.assertIn(message, str(raised.exception))

    def test_mainRefusesARetiredFlagBeforeReachingAnyCluster(self) -> None:
        stderr = StringIO()
        with redirect_stderr(stderr):
            exitCode = main(["--flow-server=tcp://127.0.0.1:30070", *_IMAGE_ARGS])
        self.assertEqual(exitCode, 1)
        self.assertIn("--flow-server no longer selects a cluster", stderr.getvalue())

    def test_buildSubmissionCarriesTheClusterFixedCapabilityToken(self) -> None:
        clusterId = "11111111-1111-1111-1111-111111111111"
        configDir = tempfile.TemporaryDirectory()
        self.addCleanup(configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir.name
        try:
            _recordFakeCluster(clusterId, "fixed-token")
            args = buildParser().parse_args(
                [
                    *_IMAGE_ARGS,
                    _CLUSTER_API_URL,
                    f"--cluster-id={clusterId}",
                    "--app-id=test-app",
                    "--owner=test-owner@example.com",
                ]
            )
            dag = buildSyncDag(
                entrypointImage="registry/entrypoint@sha256:abc",
                chunkWorkerImage="registry/chunk-worker@sha256:def",
                collectorImage="registry/collector@sha256:ghi",
            )
            submission = buildSubmission(args, dag)
        finally:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.assertEqual(submission.capabilityToken, "fixed-token")
        self.assertEqual(submission.appId, "test-app")
        self.assertEqual(submission.owner, "test-owner@example.com")
        self.assertEqual(submission.serializedDag, dag.SerializeToString())

    async def test_asyncCallDocumentSendsTheDocumentAndChecksTheReply(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        syncClient = _FakeSyncClient([_replyFor(document)])

        failures, timesSeen = await asyncCallDocument(syncClient, document=document, timeoutMs=1234)

        self.assertEqual(failures, [])
        self.assertEqual(timesSeen, 1)
        self.assertEqual(len(syncClient.calls), 1)
        sent = promise_smoketest_pb2.Document()
        sent.ParseFromString(syncClient.calls[0]["payload"])
        self.assertEqual(sent, document)
        self.assertEqual(
            syncClient.calls[0]["payloadTypeUrl"],
            "type.googleapis.com/lumecode.apps.promise_smoketest.Document",
        )
        self.assertEqual(syncClient.calls[0]["timeoutMs"], 1234)

    async def test_onlyThePhasesPastTheRequestCeilingSendAnIdempotencyKey(self) -> None:
        # Phases 2 and 4 outlast the cluster API's 90 s ceiling, which refuses
        # an unkeyed call that long: each sends a key fresh to its document and
        # the run. Phases 1 and 3 fit inside the ceiling and send none.
        documentCount = 2
        syncClient = _FakeSyncClient([b""] * (documentCount + 3))

        failures, total = await asyncRunPhases(
            syncClient, documentCount=documentCount, maxConcurrency=1, slowTaskMs=75_000, runId="run-1"
        )

        self.assertEqual(total, documentCount + 3)
        self.assertEqual(len(failures), documentCount + 3)
        sent = []
        for call in syncClient.calls:
            document = promise_smoketest_pb2.Document()
            document.ParseFromString(call["payload"])
            sent.append((document.document_id, call["timeoutMs"], call["idempotencyKey"]))
        phase1, phase2, phase3, phase4 = (
            sent[:documentCount],
            sent[documentCount],
            sent[documentCount + 1],
            sent[documentCount + 2],
        )
        for documentId, timeoutMs, key in phase1 + [phase3]:
            with self.subTest(documentId=documentId):
                self.assertLessEqual(timeoutMs, 90_000)
                self.assertIsNone(key)
        for documentId, timeoutMs, key in (phase2, phase4):
            with self.subTest(documentId=documentId):
                self.assertGreater(timeoutMs, 90_000)
                self.assertEqual(key, f"run-1-{documentId}")
        self.assertNotEqual(phase2[2], phase4[2])

    def test_theFakeHasTheSdksCallSignature(self) -> None:
        self.assertEqual(
            inspect.signature(_FakeSyncClient.async_call).parameters.keys(),
            inspect.signature(SyncJobClient.async_call).parameters.keys(),
        )

    async def test_asyncCallDocumentReturnsTheCollectorReceiptCount(self) -> None:
        # A later receipt after a lost emit is correct at-least-once behaviour, so it is reported, not failed.
        document = buildDeterministicDocuments(documentCount=1)[0]
        syncClient = _FakeSyncClient([_replyFor(document, timesSeen=2)])

        failures, timesSeen = await asyncCallDocument(syncClient, document=document, timeoutMs=1000)

        self.assertEqual(failures, [])
        self.assertEqual(timesSeen, 2)

    async def test_asyncCallDocumentReportsAnEmptyReply(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        syncClient = _FakeSyncClient([b""])

        failures, timesSeen = await asyncCallDocument(syncClient, document=document, timeoutMs=1000)

        self.assertEqual(failures, [f"{document.document_id}: empty reply"])
        self.assertEqual(timesSeen, 0)

    async def test_asyncCallDocumentDoesNotRetryAFailedCall(self) -> None:
        document = buildDeterministicDocuments(documentCount=1)[0]
        syncClient = _FakeSyncClient([TimeoutError("deadline"), _replyFor(document)])

        failures, timesSeen = await asyncCallDocument(syncClient, document=document, timeoutMs=1000)

        self.assertEqual(len(syncClient.calls), 1)
        self.assertEqual(failures, [f"{document.document_id}: call failed: TimeoutError: deadline"])
        self.assertEqual(timesSeen, 0)

    def test_printLaunchErrorCallsOnlyTheSdksOwnNotReachableUnreachable(self) -> None:
        def printed(status: int) -> str:
            stderr = StringIO()
            with redirect_stderr(stderr):
                _printLaunchError(
                    ClusterApiError(
                        code="CLUSTER_NOT_REACHABLE",
                        message="no cluster at this address",
                        request_id="",
                        retryable=False,
                        status=status,
                    )
                )
            return stderr.getvalue().strip()

        # The SDK's own (status 0): nothing was sent.
        self.assertEqual(printed(0), "ERROR: the cluster API is unreachable: no cluster at this address")
        # An HTTP answer with the same code reached something: a refusal.
        self.assertEqual(
            printed(404),
            "ERROR: the cluster API refused the request: CLUSTER_NOT_REACHABLE (HTTP 404, "
            "request <none>): no cluster at this address",
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
