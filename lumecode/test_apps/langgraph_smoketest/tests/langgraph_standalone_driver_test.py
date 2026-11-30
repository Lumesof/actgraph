"""The LangGraph smoke DAG end to end: Flow Server, substrate, sidecars, operator containers.

Runs the cluster launch test's requests and checks (`smoke_flow.async_runScenario`)
through `StandaloneGraphTestDriver`. It also checks what the launch test
cannot see: the stream sink's records. For each thread, the records of each
claim (one per run) have sequences 0..n with none missing, each run ends with one
`terminal` record carrying the run's reply status, and each leaf wrote one
custom record per run it ran in.
"""

from __future__ import annotations

import asyncio
import logging
import re
import shutil
import tempfile
import time
import unittest
import uuid
from typing import Any

from google.protobuf import any_pb2

from lumecode.test_apps.langgraph_smoketest.smoke_flow import MAIN_THREAD_TERMINALS
from lumecode.test_apps.langgraph_smoketest.smoke_flow import ScenarioResult
from lumecode.test_apps.langgraph_smoketest.smoke_flow import async_runScenario
from lumecode.test_apps.langgraph_smoketest.smoke_flow import buildSyncDag
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.test_utils.test_registry import (
    RunImages,
    pushImagesForThisRun,
    removeRunImages,
    removeTestRegistry,
    resolveImageLoader,
    startTestRegistry,
)
from lumecode.lumesof.langgraph.v1.tests.operator_log import operatorLogMessages
from lumesof.actgraph import Test, dag_pb2

_TEST_CI: InmemoryDevClusterFlowDb | None = None
# Each loader's fixed image name. It names the image's repository only: the
# test loads every image under a name unique to the run (`pushImagesForThisRun`).
_IMAGES = (
    ("entrypoint_operator_test_load", "localhost/lumeflow-langgraph-smoke-entrypoint:latest"),
    ("langgraph_operator_test_load", "localhost/lumeflow-langgraph-smoke-langgraph:latest"),
    ("stream_sink_operator_test_load", "localhost/lumeflow-langgraph-smoke-stream-sink:latest"),
)
_REGISTRY_LABEL = "lumesof.langgraph_smoketest_registry=true"
_CALL_TIMEOUT_MS = 60_000
_SINK_WAIT_SECONDS = 60.0
_RECORD = re.compile(
    r"langgraph smoke stream record thread=(\S+) claim_version=(\d+) sequence=(\d+) kind=(\w+)(?: status=(\w+))?"
)
# Each run that ran the two leaves has two custom records; the resume runs only `approve`.
_MAIN_THREAD_CUSTOM_RECORDS = 4
# Each completed run on the conflict thread ends with one COMPLETED terminal
# and has one custom record per leaf; a busy request has no records.
_CONFLICT_RUN_TERMINAL = "LANGGRAPH_REPLY_STATUS_COMPLETED"
_CONFLICT_RUN_CUSTOM_RECORDS = 2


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


def _operatorLogs(instanceRoot: str) -> str:
    """The message of every operator log line, one per line: a pattern must
    not read the JSON record's other fields after it."""
    return operatorLogMessages(instanceRoot)


def _sinkRecords(instanceRoot: str, threadId: str) -> dict[tuple[int, int], tuple[str, str]]:
    """The sink's records of `threadId` by `(claim_version, sequence)`; delivery is at least once."""
    records: dict[tuple[int, int], tuple[str, str]] = {}
    for match in _RECORD.finditer(_operatorLogs(instanceRoot)):
        if match.group(1) == threadId:
            records[(int(match.group(2)), int(match.group(3)))] = (match.group(4), match.group(5) or "")
    return records


def _terminals(records: dict[tuple[int, int], tuple[str, str]]) -> list[str]:
    return [status for key, (kind, status) in sorted(records.items()) if kind == "terminal"]


class _NoGenerator(Test.SyncGeneratorAndVerifier):
    """Sends nothing; `_ScriptedDriver` makes its own calls."""

    async def generate(self) -> any_pb2.Any | None:
        return None

    async def verify(self, message: any_pb2.Any) -> bool:
        return False


class _ScriptedDriver(Test.StandaloneGraphTestDriver):
    """Runs `script` with the job's sync client, as the launch test does with the cluster's."""

    def __init__(self, *, script: Any, **kwargs: Any) -> None:
        super().__init__(generatorAndVerifier=_NoGenerator(), **kwargs)
        self._script = script

    async def _async_runSync(self, *, dag: dag_pb2.Dag, syncClient: Any, generatorAndVerifier: Any) -> None:
        await self._script(syncClient)


class _NoopPublisher(Test.BasePublisher):
    async def publish(self) -> None:
        return


class LangGraphSmokeStandaloneDriverTests(unittest.IsolatedAsyncioTestCase):
    _registryContainerId = ""
    _images: dict[str, str] = {}
    _runImages = RunImages()

    @classmethod
    def setUpClass(cls) -> None:
        if _TEST_CI is None:
            raise RuntimeError("In-memory Flow DB is not initialized")
        try:
            cls._images = cls._publishOperatorImages()
        except Exception:
            cls._removeRegistry()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        cls._removeRegistry()

    @classmethod
    def _publishOperatorImages(cls) -> dict[str, str]:
        # A throwaway registry, so each image is pulled by digest as in a cluster.
        registry = startTestRegistry(
            labels=[_REGISTRY_LABEL], name=f"langgraph-smoke-registry-{uuid.uuid4().hex[:12]}"
        )
        cls._registryContainerId = registry.containerId
        cls._runImages = RunImages()
        pushImagesForThisRun(
            endpoint=registry.endpoint,
            images=[
                (resolveImageLoader("lumecode/test_apps/langgraph_smoketest", loaderName), localImage)
                for loaderName, localImage in _IMAGES
            ],
            runImages=cls._runImages,
        )
        return {
            loaderName: cls._runImages.digestRefByLocalImage[localImage] for loaderName, localImage in _IMAGES
        }

    @classmethod
    def _removeRegistry(cls) -> None:
        # Only the image tags this run created; another slot's are its own.
        removeRunImages(cls._runImages.createdRefs)
        cls._runImages = RunImages()
        if cls._registryContainerId:
            removeTestRegistry(cls._registryContainerId)
            cls._registryContainerId = ""

    def _assertStream(
        self,
        records: dict[tuple[int, int], tuple[str, str]],
        *,
        terminals: tuple[str, ...],
        customRecords: int,
    ) -> None:
        self.assertTrue(records, "the sink got no records")
        claims = sorted({claim for claim, _ in records})
        # One claim per run: each run's records end with its one `terminal`.
        self.assertEqual(len(claims), len(terminals), claims)
        for claim in claims:
            sequences = sorted(sequence for c, sequence in records if c == claim)
            self.assertEqual(sequences, list(range(len(sequences))), f"claim {claim}")
            kinds = [records[(claim, sequence)][0] for sequence in sequences]
            self.assertEqual(kinds[-1], "terminal", f"claim {claim}")
            self.assertNotIn("terminal", kinds[:-1], f"claim {claim}")
        self.assertEqual(_terminals(records), list(terminals))
        self.assertEqual(records[max(records)][0], "terminal")
        self.assertEqual([kind for kind, _ in records.values()].count("custom"), customRecords)

    async def test_smokeScenarioPassesAndTheSinkGetsGaplessStreams(self) -> None:
        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        instanceRoot = tempfile.mkdtemp(prefix="langgraph-smoke-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        results: list[ScenarioResult] = []

        async def script(syncClient: Any) -> None:
            result = await async_runScenario(syncClient, threadPrefix="standalone", timeoutMs=_CALL_TIMEOUT_MS)
            results.append(result)
            # The terminal record follows the reply, so wait for the sink to log every run's.
            deadline = time.time() + _SINK_WAIT_SECONDS
            while time.time() < deadline:
                if len(_terminals(_sinkRecords(instanceRoot, result.mainThreadId))) >= len(
                    MAIN_THREAD_TERMINALS
                ) and _terminals(_sinkRecords(instanceRoot, result.conflictThreadId)):
                    break
                await asyncio.sleep(0.5)

        images = self.__class__._images
        driver = _ScriptedDriver(
            script=script,
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=buildSyncDag(
                entrypointImage=images["entrypoint_operator_test_load"],
                langgraphImage=images["langgraph_operator_test_load"],
                sinkImage=images["stream_sink_operator_test_load"],
            ),
            publisher=_NoopPublisher(),
            testClassName=self.__class__.__name__,
            appId=f"langgraph-smoke-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()

        (result,) = results
        for check in result.checks:
            logging.info(f"check {'FAIL' if check.failures else 'PASS'}: {check.name} {check.failures}")
        self.assertEqual({check.name: check.failures for check in result.checks if check.failures}, {})

        mainRecords = _sinkRecords(instanceRoot, result.mainThreadId)
        conflictRecords = _sinkRecords(instanceRoot, result.conflictThreadId)
        logging.info(f"sink records main={sorted(mainRecords.items())} conflict={sorted(conflictRecords.items())}")
        with self.subTest(thread=result.mainThreadId):
            self._assertStream(
                mainRecords, terminals=MAIN_THREAD_TERMINALS, customRecords=_MAIN_THREAD_CUSTOM_RECORDS
            )
        with self.subTest(thread=result.conflictThreadId):
            self._assertStream(
                conflictRecords,
                terminals=(_CONFLICT_RUN_TERMINAL,) * result.conflictCompleted,
                customRecords=_CONFLICT_RUN_CUSTOM_RECORDS * result.conflictCompleted,
            )


if __name__ == "__main__":
    unittest.main()
