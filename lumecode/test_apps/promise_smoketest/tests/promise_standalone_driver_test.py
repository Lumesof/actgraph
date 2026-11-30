"""The Promise smoke DAG end to end: Flow Server, substrate, sidecars, operator containers.

Runs the cluster launch test's documents and checks through
`StandaloneGraphTestDriver`, with a short ack window so the slow document's
task sleeps well past it. It includes the activation-replay document. It does
not include the task-replay document, whose task exits its process: the driver
does not restart a dead operator container, so only the cluster launch test
sends it.
"""

from __future__ import annotations

import glob
import logging
import os
import re
import shutil
import tempfile
import unittest
import uuid
from collections import Counter
from typing import Callable, Dict

from google.protobuf import any_pb2

from lumecode.test_apps.promise_smoketest import promise_smoketest_pb2
from lumecode.test_apps.promise_smoketest.chunk_utils import FAIL_ACTIVATION_SUFFIX
from lumecode.test_apps.promise_smoketest.smoke_flow import CHUNK_WORKER_REPLICAS
from lumecode.test_apps.promise_smoketest.smoke_flow import buildDeterministicDocuments
from lumecode.test_apps.promise_smoketest.smoke_flow import buildReplayDocument
from lumecode.test_apps.promise_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.promise_smoketest.smoke_flow import verifyCollectedDocument
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import (
    BasePublisher,
    FlowServerFactoryContext,
    StandaloneGraphTestDriver,
    SyncGeneratorAndVerifier,
)
from lumecode.actgraph.runtime.v1.test_utils.test_registry import (
    RunImages,
    pushImagesForThisRun,
    removeRunImages,
    removeTestRegistry,
    resolveImageLoader,
    startTestRegistry,
)

_TEST_CI: InmemoryDevClusterFlowDb | None = None
# Each loader's fixed image name. It names the image's repository only: the
# test loads every image under a name unique to the run (`pushImagesForThisRun`).
_IMAGES = (
    ("entrypoint_operator_test_load", "localhost/lumeflow-promise-smoke-entrypoint:latest"),
    ("chunk_worker_operator_test_load", "localhost/lumeflow-promise-smoke-chunk-worker:latest"),
    ("collector_operator_test_load", "localhost/lumeflow-promise-smoke-collector:latest"),
)
_REGISTRY_LABEL = "lumesof.promise_smoketest_registry=true"
_ACK_WINDOW_MILLIS = 4000
_SLOW_TASK_MS = 3 * _ACK_WINDOW_MILLIS
_DOCUMENT_COUNT = 6
# The operator SDK renews held deliveries within the substrate's lease, which
# Flow Server hands every operator; nothing else is set.
_OPERATOR_ENV: Dict[str, str] = {}
_COLLECTOR_RECEIPT = re.compile(r"collector received doc=(\S+) seq=")


class _NoopPublisher(BasePublisher):
    async def publish(self) -> None:
        return


class _DocumentsInOrder(SyncGeneratorAndVerifier):
    """Sends each document once and checks its reply with the launch test's check."""

    def __init__(self, documents: list[promise_smoketest_pb2.Document]) -> None:
        self._documents = list(documents)
        self._nextSend = 0
        self._nextVerify = 0
        self.failures: list[str] = []

    async def generate(self) -> any_pb2.Any | None:
        if self._nextSend >= len(self._documents):
            return None
        payload = any_pb2.Any()
        payload.Pack(self._documents[self._nextSend])
        self._nextSend += 1
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        collected = promise_smoketest_pb2.CollectedDocument()
        if not message.Unpack(collected):
            self.failures.append(f"reply has type {message.type_url}")
            return False
        document = self._documents[self._nextVerify]
        self._nextVerify += 1
        failures = verifyCollectedDocument(document=document, collected=collected)
        logging.info(f"verified document_id={document.document_id} failures={failures}")
        self.failures.extend(failures)
        return not failures

    @property
    def verifiedCount(self) -> int:
        return self._nextVerify


class _EnvExecutorControlClient:
    """Adds environment variables to every operator container it launches."""

    def __init__(self, delegate, *, operatorEnv: Dict[str, str]) -> None:
        self._delegate = delegate
        self._operatorEnv = dict(operatorEnv)

    async def Launch(self, request):
        request.workload.operator_container.env.update(self._operatorEnv)
        return await self._delegate.Launch(request)

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)


def _flowServerFactory(context: FlowServerFactoryContext) -> FlowServerService:
    return FlowServerService(
        session_maker=context.sessionMaker,
        cluster_id=context.clusterId,
        opnet_manager_client=context.opnetManagerClient,
        executor_control_client=_EnvExecutorControlClient(context.executorControlClient, operatorEnv=_OPERATOR_ENV),
        enableCreateLoop=context.enableCreateLoop,
        opnetControllerTarget=context.opnetControllerTarget,
        sidecarBraftNodeControlTarget=context.sidecarBraftNodeControlTarget,
        sidecarBraftDataPlaneTarget=context.sidecarBraftDataPlaneTarget,
        sidecarBraftControlTarget=context.sidecarBraftControlTarget,
        sidecarLogLevel="INFO",
        launchSettings=context.launchSettings,
        operatorDeliveryLeaseMs=context.operatorDeliveryLeaseMs,
    )


def setUpModule() -> None:
    global _TEST_CI
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )
    _TEST_CI = InmemoryDevClusterFlowDb()


def tearDownModule() -> None:
    global _TEST_CI
    try:
        if _TEST_CI is not None:
            _TEST_CI.tearDown()
    finally:
        _TEST_CI = None


class PromiseSmokeStandaloneDriverTests(unittest.IsolatedAsyncioTestCase):
    _registryContainerId = ""
    _images: Dict[str, str] = {}
    _runImages = RunImages()

    @classmethod
    def setUpClass(cls) -> None:
        if _TEST_CI is None:
            raise RuntimeError("In-memory Flow DB is not initialized")
        cls.testCi = _TEST_CI
        try:
            cls._images = cls._publishOperatorImages()
        except Exception:
            cls._removeRegistry()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        cls._removeRegistry()

    @classmethod
    def _publishOperatorImages(cls) -> Dict[str, str]:
        # A throwaway registry, so each image is pulled by digest as in a cluster.
        registry = startTestRegistry(
            labels=[_REGISTRY_LABEL], name=f"promise-smoke-registry-{uuid.uuid4().hex[:12]}"
        )
        cls._registryContainerId = registry.containerId
        cls._runImages = RunImages()
        pushImagesForThisRun(
            endpoint=registry.endpoint,
            images=[(resolveImageLoader('lumecode/test_apps/promise_smoketest', loaderName), localImage) for loaderName, localImage in _IMAGES],
            runImages=cls._runImages,
        )
        return {loaderName: cls._runImages.digestRefByLocalImage[localImage] for loaderName, localImage in _IMAGES}

    @classmethod
    def _removeRegistry(cls) -> None:
        # Only the image tags this run created; another slot's are its own.
        removeRunImages(cls._runImages.createdRefs)
        cls._runImages = RunImages()
        if cls._registryContainerId:
            removeTestRegistry(cls._registryContainerId)
            cls._registryContainerId = ""

    async def test_everyDocumentAndTaskIsHandledExactlyOnce(self) -> None:
        documents = buildDeterministicDocuments(documentCount=_DOCUMENT_COUNT)
        documents += buildDeterministicDocuments(documentCount=1, idPrefix="slow", slowTaskMs=_SLOW_TASK_MS)
        documents.append(buildReplayDocument(suffix=FAIL_ACTIVATION_SUFFIX))
        sender = _DocumentsInOrder(documents)
        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        instanceRoot = tempfile.mkdtemp(prefix="promise-smoke-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        images = self.__class__._images
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.testCi.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.testCi.getSqlAlchemyDialectUrl(),
            graphObject=buildSyncDag(
                entrypointImage=images["entrypoint_operator_test_load"],
                chunkWorkerImage=images["chunk_worker_operator_test_load"],
                collectorImage=images["collector_operator_test_load"],
            ),
            publisher=_NoopPublisher(),
            generatorAndVerifier=sender,
            testClassName=self.__class__.__name__,
            appId=f"promise-smoke-{uuid.uuid4().hex}",
            flowServerFactory=_flowServerFactory,
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=_ACK_WINDOW_MILLIS,
            localInstanceRoot=instanceRoot,
        )

        await driver.async_run()

        self.assertEqual(sender.failures, [])
        self.assertEqual(sender.verifiedCount, len(documents))
        taskRunsByLog: Dict[str, int] = {}
        chunkWorkerLogs = []
        collectorReceipts: Counter[str] = Counter()
        mergeRuns = 0
        activations = 0
        for logPath in glob.glob(os.path.join(instanceRoot, "*", "operator.log")):
            with open(logPath, encoding="utf-8", errors="replace") as logFile:
                logText = logFile.read()
            if "chunk_worker_operator" in logText or "ChunkWorkerOperator" in logText:
                chunkWorkerLogs.append(logPath)
            if "task ran name=embed_chunk" in logText:
                taskRunsByLog[logPath] = logText.count("task ran name=embed_chunk")
            mergeRuns += logText.count("task ran name=merge")
            activations += logText.count("ChunkWorkerOperator handleDocument invoked")
            collectorReceipts.update(_COLLECTOR_RECEIPT.findall(logText))
        logging.info(
            f"chunk worker logs: {chunkWorkerLogs}; embed_chunk runs by operator log: {taskRunsByLog}; "
            f"collector receipts: {dict(collectorReceipts)}"
        )
        # Both chunk worker replicas ran, and each ran at least one embed_chunk task.
        self.assertEqual(len(chunkWorkerLogs), CHUNK_WORKER_REPLICAS)
        self.assertEqual(sorted(taskRunsByLog), sorted(chunkWorkerLogs))
        # The logs agree with the replies: each task ran once, and each activation
        # once except the activation-replay document's, which ran twice.
        self.assertEqual(sum(taskRunsByLog.values()), sum(len(document.chunks) for document in documents))
        self.assertEqual(mergeRuns, len(documents))
        self.assertEqual(activations, len(documents) + 1)
        # The collector received each document once.
        self.assertEqual(dict(collectorReceipts), {document.document_id: 1 for document in documents})


if __name__ == "__main__":
    unittest.main()
