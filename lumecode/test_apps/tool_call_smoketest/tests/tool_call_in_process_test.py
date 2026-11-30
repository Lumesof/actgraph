"""The tool-call smoke scenario with every operator connected in this process; no Docker.

The same DAG, requests and checks as `tool_call_standalone_driver_test`,
through `StandaloneGraphTestDriver` with the in-memory Flow DB, a real Flow
Server and OpNet server, a real braft substrate (three replicas, which checks
the node bind token on every bind) and a real sidecar per operator. Only the
container is replaced: `InProcessOperatorDockerApi` runs each operator class
in this process, connected to the socket of the sidecar the local executor
started for it. The sink's event lines are read from this process's log.
"""

from __future__ import annotations

import asyncio
import logging
import time
import unittest
import uuid
from typing import Any

from google.protobuf import any_pb2

from lumecode.test_apps.tool_call_smoketest.agent_operator import AgentOperator
from lumecode.test_apps.tool_call_smoketest.cycle_a_operator import CycleAOperator
from lumecode.test_apps.tool_call_smoketest.cycle_b_operator import CycleBOperator
from lumecode.test_apps.tool_call_smoketest.echo_operator import EchoOperator
from lumecode.test_apps.tool_call_smoketest.hold_operator import HoldOperator
from lumecode.test_apps.tool_call_smoketest.sink_operator import SinkOperator
from lumecode.test_apps.tool_call_smoketest.smoke_flow import (
    ScenarioResult,
    async_runScenario,
    buildSyncDag,
    hasEveryEvent,
    parseEvents,
    verifyEvents,
)
from lumecode.test_apps.tool_call_smoketest.sum_operator import SumOperator
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import FakeDockerApi
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.test_utils.in_process_operator_docker_api import InProcessOperatorDockerApi
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import (
    BasePublisher,
    StandaloneGraphTestDriver,
    SyncGeneratorAndVerifier,
)

_TEST_CI: InmemoryDevClusterFlowDb | None = None
_OPERATOR_CLASSES = {
    "agent": AgentOperator,
    "echo": EchoOperator,
    "sum": SumOperator,
    "hold": HoldOperator,
    "cycle-a": CycleAOperator,
    "cycle-b": CycleBOperator,
    "sink": SinkOperator,
}
_IMAGES = {name: f"local/tool-call-smoke-{name}:in-process" for name in _OPERATOR_CLASSES}
# Above the agent's HOLD_STATUS_CAP_SECONDS (180 s), so a hold call that never
# parks fails the request with the agent's own message; see the standalone test.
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


class _SinkLines(logging.Handler):
    """Keeps the message of every record the sink operator logs."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())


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


class ToolCallInProcessTests(unittest.IsolatedAsyncioTestCase):
    async def test_agentLoopCallsNestsCancelsAndDeadlocksThroughRealSidecarsAndSubstrate(self) -> None:
        sinkLines = _SinkLines()
        sinkLogger = logging.getLogger(SinkOperator.__module__)
        sinkLogger.addHandler(sinkLines)
        self.addCleanup(sinkLogger.removeHandler, sinkLines)
        results: list[ScenarioResult] = []

        async def script(syncClient: Any) -> None:
            result = await async_runScenario(syncClient, requestPrefix="in-process", timeoutMs=_CALL_TIMEOUT_MS)
            results.append(result)
            deadline = time.time() + _SINK_WAIT_SECONDS
            while time.time() < deadline:
                if hasEveryEvent(result.requests, parseEvents(sinkLines.lines)):
                    break
                await asyncio.sleep(0.5)

        images = set(_IMAGES.values())
        dockerApi = InProcessOperatorDockerApi(
            FakeDockerApi(availableImages=images, locallyPresentImages=images),
            {_IMAGES[name]: operatorClass for name, operatorClass in _OPERATOR_CLASSES.items()},
        )
        driver = _ScriptedDriver(
            script=script,
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=buildSyncDag(images=_IMAGES),
            publisher=_NoopPublisher(),
            testClassName=self.__class__.__name__,
            appId=f"tool-call-in-process-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            dockerApi=dockerApi,
        )
        await driver.async_run()

        self.assertEqual(sorted(dockerApi.startedImages), sorted(images))
        (result,) = results
        for check in result.checks:
            logging.info(f"check {'FAIL' if check.failures else 'PASS'}: {check.name} {check.failures}")
        for requestId, reply in result.replies.items():
            logging.info(f"reply {requestId}: {reply}")
        self.assertEqual({check.name: check.failures for check in result.checks if check.failures}, {})

        events = parseEvents(sinkLines.lines)
        logging.info(f"sink events: {events}")
        self.assertEqual(verifyEvents(result.requests, events), [])


if __name__ == "__main__":
    unittest.main()
