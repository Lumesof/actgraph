"""The tool-call smoke DAG end to end: Flow Server, OpNet server, substrate, sidecars, operator containers.

The first run of cross-operator calls through real processes (ActGraph
dataflow model section 7). Each request runs the agent loop of
`agent_operator`: an echo call, a sum call that calls echo (nested), a hold
call it starts and cancels, and a call into the cycle-a/cycle-b cycle, which
deadlocks. The test checks each reply (`smoke_flow.verifyReply`) and then what
the sink of the five-producer `events` link logged in its `operator.log`
(`smoke_flow.parseOperatorLog`, `smoke_flow.verifyEvents`):
exactly one of each expected event per request, counted by message id, so a
call or activation that ran twice fails it.

The substrate checks the node bind token on every bind, so every bind the
OpNet server and the sidecars make must present the node's token.
"""

from __future__ import annotations

import asyncio
import glob
import logging
import os
import shutil
import tempfile
import time
import unittest
import uuid
from typing import Any, Dict

from google.protobuf import any_pb2

from lumecode.test_apps.tool_call_smoketest.smoke_flow import (
    ScenarioResult,
    async_runScenario,
    buildSyncDag,
    hasEveryEvent,
    parseOperatorLog,
    verifyEvents,
)
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import (
    BasePublisher,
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
# (DAG operator name, image loader target, the loader's local image)
# Each loader's fixed image name. It names the image's repository only: the
# test loads every image under a name unique to the run (`pushImagesForThisRun`).
_IMAGES = (
    ("agent", "agent_operator_test_load", "localhost/lumeflow-tool-call-smoke-agent:latest"),
    ("echo", "echo_operator_test_load", "localhost/lumeflow-tool-call-smoke-echo:latest"),
    ("sum", "sum_operator_test_load", "localhost/lumeflow-tool-call-smoke-sum:latest"),
    ("hold", "hold_operator_test_load", "localhost/lumeflow-tool-call-smoke-hold:latest"),
    ("cycle-a", "cycle_a_operator_test_load", "localhost/lumeflow-tool-call-smoke-cycle-a:latest"),
    ("cycle-b", "cycle_b_operator_test_load", "localhost/lumeflow-tool-call-smoke-cycle-b:latest"),
    ("sink", "sink_operator_test_load", "localhost/lumeflow-tool-call-smoke-sink:latest"),
)
_REGISTRY_LABEL = "lumesof.tool_call_smoketest_registry=true"
# Above the agent's HOLD_STATUS_CAP_SECONDS (180 s), so a hold call that never
# parks, whether or not the hold tool's `status` port answers, fails the
# request with the agent's own message rather than a sync timeout: each status
# ask is bounded by the time left to the cap. A passing request waits only for
# the hold call to park and for the deadlock detector's grace period (2 s) and
# check interval (0.5 s).
_CALL_TIMEOUT_MS = 300_000
_SINK_WAIT_SECONDS = 60.0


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


def _keepInstanceLogs(instanceRoot: str) -> None:
    """Copy each instance's `operator.log` and `sidecar.log` to the test's undeclared outputs.

    The instance root is deleted when the test ends; a failed run keeps its
    logs in `$TEST_UNDECLARED_OUTPUTS_DIR` (Bazel's `outputs.zip`).
    """
    outputsDir = os.environ.get("TEST_UNDECLARED_OUTPUTS_DIR", "")
    if not outputsDir:
        logging.warning("TEST_UNDECLARED_OUTPUTS_DIR is unset; the instance logs are not kept")
        return
    for pattern in ("operator.log", "sidecar.log"):
        for logPath in glob.glob(os.path.join(instanceRoot, "*", pattern)):
            instanceName = os.path.basename(os.path.dirname(logPath))
            target = os.path.join(outputsDir, "instances", instanceName, pattern)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            shutil.copyfile(logPath, target)
    logging.info(f"instance logs copied to {outputsDir}/instances")


def _operatorLogs(instanceRoot: str) -> str:
    text = ""
    for logPath in glob.glob(os.path.join(instanceRoot, "*", "operator.log")):
        with open(logPath, encoding="utf-8", errors="replace") as logFile:
            text += logFile.read()
    return text


class _NoopPublisher(BasePublisher):
    async def publish(self) -> None:
        return


class _NoGenerator(SyncGeneratorAndVerifier):
    """Sends nothing; `_ScriptedDriver` makes its own calls."""

    async def generate(self) -> any_pb2.Any | None:
        return None

    async def verify(self, message: any_pb2.Any) -> bool:
        return False


class _ScriptedDriver(StandaloneGraphTestDriver):
    """Runs `script` with the job's sync client while the job is up."""

    def __init__(self, *, script: Any, **kwargs: Any) -> None:
        super().__init__(generatorAndVerifier=_NoGenerator(), **kwargs)
        self._script = script

    async def _async_runSync(self, *, dag: dag_pb2.Dag, syncClient: Any, generatorAndVerifier: Any) -> None:
        await self._script(syncClient)


class ToolCallSmokeStandaloneDriverTests(unittest.IsolatedAsyncioTestCase):
    _registryContainerId = ""
    _images: Dict[str, str] = {}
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
    def _publishOperatorImages(cls) -> Dict[str, str]:
        # A throwaway registry, so each image is pulled by digest as in a cluster.
        registry = startTestRegistry(
            labels=[_REGISTRY_LABEL], name=f"tool-call-smoke-registry-{uuid.uuid4().hex[:12]}"
        )
        cls._registryContainerId = registry.containerId
        cls._runImages = RunImages()
        pushImagesForThisRun(
            endpoint=registry.endpoint,
            images=[(resolveImageLoader('lumecode/test_apps/tool_call_smoketest', loaderName), localImage) for _, loaderName, localImage in _IMAGES],
            runImages=cls._runImages,
        )
        return {operatorName: cls._runImages.digestRefByLocalImage[localImage] for operatorName, _, localImage in _IMAGES}

    @classmethod
    def _removeRegistry(cls) -> None:
        # Only the image tags this run created; another slot's are its own.
        removeRunImages(cls._runImages.createdRefs)
        cls._runImages = RunImages()
        if cls._registryContainerId:
            removeTestRegistry(cls._registryContainerId)
            cls._registryContainerId = ""

    async def test_agentLoopCallsNestsCancelsAndDeadlocksThroughRealProcesses(self) -> None:
        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        instanceRoot = tempfile.mkdtemp(prefix="tool-call-smoke-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        results: list[ScenarioResult] = []

        async def script(syncClient: Any) -> None:
            result = await async_runScenario(syncClient, requestPrefix="standalone", timeoutMs=_CALL_TIMEOUT_MS)
            results.append(result)
            # Each event is published before the reply or the call's answer,
            # but the sink logs it on its own delivery; wait for all of them
            # while the job is still up.
            deadline = time.time() + _SINK_WAIT_SECONDS
            while time.time() < deadline:
                if hasEveryEvent(result.requests, parseOperatorLog(_operatorLogs(instanceRoot))):
                    break
                await asyncio.sleep(0.5)

        driver = _ScriptedDriver(
            script=script,
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=buildSyncDag(images=self.__class__._images),
            publisher=_NoopPublisher(),
            testClassName=self.__class__.__name__,
            appId=f"tool-call-smoke-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=instanceRoot,
        )
        try:
            await driver.async_run()
            self._assertScenario(results, instanceRoot)
        except BaseException:
            _keepInstanceLogs(instanceRoot)
            raise

    def _assertScenario(self, results: list[ScenarioResult], instanceRoot: str) -> None:
        (result,) = results
        for check in result.checks:
            logging.info(f"check {'FAIL' if check.failures else 'PASS'}: {check.name} {check.failures}")
        for requestId, reply in result.replies.items():
            logging.info(f"reply {requestId}: {reply}")
        self.assertEqual({check.name: check.failures for check in result.checks if check.failures}, {})

        events = parseOperatorLog(_operatorLogs(instanceRoot))
        logging.info(f"sink events: {events}")
        self.assertEqual(verifyEvents(result.requests, events), [])


if __name__ == "__main__":
    unittest.main()
