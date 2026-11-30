"""The Promise and Future API end to end: Flow Server, substrate, sidecar, operator container.

Each test runs one sync job of `PromiseTestOperator` through
`StandaloneGraphTestDriver` and checks the response of one activation, plus the
operator's own log lines for what the response cannot show.
"""

from __future__ import annotations

import glob
import logging
import os
import shutil
import tempfile
import unittest
import uuid
from typing import Callable, Dict

from google.protobuf import any_pb2, struct_pb2

from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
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
_OPERATOR_NAME = "promise-test"
# The loader's fixed image name. It names the image's repository only: the test
# loads the image under a name unique to the run (`pushImagesForThisRun`).
_LOCAL_IMAGE = "localhost/lumeflow-promise-test-operator:latest"
_LOADER_RUNFILE = "promise_test_operator_test_load"
_DEFAULT_ACK_WINDOW_MILLIS = 10_000
# Every activation in these tests waits on a Future; the operator SDK renews
# it within the substrate's lease, which Flow Server hands every operator.
_OPERATOR_ENV: Dict[str, str] = {}
_REGISTRY_LABEL = "lumesof.promise_api_integration_test_registry=true"


class _NoopPublisher(BasePublisher):
    async def publish(self) -> None:
        return


class _OneRequest(SyncGeneratorAndVerifier):
    """Sends one request and keeps the one response for the test to check."""

    def __init__(self, scenario: str) -> None:
        self._scenario = scenario
        self._sent = False
        self.response: struct_pb2.Struct | None = None

    async def generate(self) -> any_pb2.Any | None:
        if self._sent:
            return None
        self._sent = True
        request = struct_pb2.Struct()
        request.fields["scenario"].string_value = self._scenario
        payload = any_pb2.Any()
        payload.Pack(request)
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        response = struct_pb2.Struct()
        if not message.Unpack(response):
            return False
        self.response = response
        return True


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


class PromiseApiIntegrationTests(unittest.IsolatedAsyncioTestCase):
    _registryContainerId = ""
    _runImages = RunImages()
    _image = ""

    @classmethod
    def setUpClass(cls) -> None:
        if _TEST_CI is None:
            raise RuntimeError("In-memory Flow DB is not initialized")
        cls.testCi = _TEST_CI
        try:
            cls._image = cls._publishOperatorImage()
        except Exception:
            cls._removeRegistry()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        cls._removeRegistry()

    @classmethod
    def _publishOperatorImage(cls) -> str:
        # A throwaway registry, so the image is pulled by digest as in a cluster.
        registry = startTestRegistry(
            labels=[_REGISTRY_LABEL], name=f"promise-api-registry-{uuid.uuid4().hex[:12]}"
        )
        cls._registryContainerId = registry.containerId
        cls._runImages = RunImages()
        pushImagesForThisRun(
            endpoint=registry.endpoint,
            images=[(resolveImageLoader("lumecode/actgraph/runtime/v1/operator", _LOADER_RUNFILE), _LOCAL_IMAGE)],
            runImages=cls._runImages,
        )
        return cls._runImages.digestRefByLocalImage[_LOCAL_IMAGE]

    @classmethod
    def _removeRegistry(cls) -> None:
        # Only the image tags this run created; another slot's are its own.
        removeRunImages(cls._runImages.createdRefs)
        cls._runImages = RunImages()
        if cls._registryContainerId:
            removeTestRegistry(cls._registryContainerId)
            cls._registryContainerId = ""

    def _buildDag(self, *, initArgs: Dict[str, str] | None = None) -> dag_pb2.Dag:
        structPayload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=struct_pb2.Struct.DESCRIPTOR.full_name,
        )
        dag = dag_pb2.Dag()
        dag.name = "promise-api-dag"
        dag.graph_type = dag_pb2.GraphType.SYNC
        operator = dag.operators.add()
        operator.name = _OPERATOR_NAME
        operator.image_url = self.__class__._image
        for name, direction in (("input", dag_pb2.Port.INGRESS), ("output", dag_pb2.Port.EGRESS)):
            port = operator.ports.add()
            port.name = name
            port.direction = direction
            port.payload_type.CopyFrom(structPayload)
        for key, value in (initArgs or {}).items():
            operator.init_args[key] = value
        linkInput = dag.links.add()
        linkInput.name = "link-input"
        linkInput.link_type = dag_pb2.Link.SYNC_INJECTOR
        linkInput.ingress_operator = _OPERATOR_NAME
        linkInput.ingress_port = "input"
        linkInput.payload_type.CopyFrom(structPayload)
        linkOutput = dag.links.add()
        linkOutput.name = "link-output"
        linkOutput.link_type = dag_pb2.Link.SYNC_RETRIEVER
        linkOutput.egress_endpoints.add(port={"operator": _OPERATOR_NAME, "port": "output"})
        linkOutput.payload_type.CopyFrom(structPayload)
        dag.dag_ingress.operator = _OPERATOR_NAME
        dag.dag_ingress.port = "input"
        dag.dag_egress.operator = _OPERATOR_NAME
        dag.dag_egress.port = "output"
        return dag

    @staticmethod
    def _flowServerFactory(operatorEnv: Dict[str, str]) -> Callable[[FlowServerFactoryContext], FlowServerService]:
        def _factory(context: FlowServerFactoryContext) -> FlowServerService:
            return FlowServerService(
                session_maker=context.sessionMaker,
                cluster_id=context.clusterId,
                opnet_manager_client=context.opnetManagerClient,
                executor_control_client=_EnvExecutorControlClient(
                    context.executorControlClient, operatorEnv=operatorEnv
                ),
                enableCreateLoop=context.enableCreateLoop,
                opnetControllerTarget=context.opnetControllerTarget,
                sidecarBraftNodeControlTarget=context.sidecarBraftNodeControlTarget,
                sidecarBraftDataPlaneTarget=context.sidecarBraftDataPlaneTarget,
                sidecarBraftControlTarget=context.sidecarBraftControlTarget,
                sidecarLogLevel="INFO",
                launchSettings=context.launchSettings,
                operatorDeliveryLeaseMs=context.operatorDeliveryLeaseMs,
            )

        return _factory

    async def _async_runScenario(
        self,
        *,
        scenario: str,
        initArgs: Dict[str, str] | None = None,
        ackWindowMillis: int = _DEFAULT_ACK_WINDOW_MILLIS,
    ) -> tuple[struct_pb2.Struct, str]:
        """Run one activation; return its response and the operator log text."""

        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        instanceRoot = tempfile.mkdtemp(prefix="promise-api-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        oneRequest = _OneRequest(scenario)
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.testCi.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.testCi.getSqlAlchemyDialectUrl(),
            graphObject=self._buildDag(initArgs=initArgs),
            publisher=_NoopPublisher(),
            generatorAndVerifier=oneRequest,
            testClassName=self.__class__.__name__,
            appId=f"promise-api-{uuid.uuid4().hex}",
            flowServerFactory=self._flowServerFactory(_OPERATOR_ENV),
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=ackWindowMillis,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()
        self.assertIsNotNone(oneRequest.response)
        logText = ""
        for logPath in glob.glob(os.path.join(instanceRoot, "*", "operator.log")):
            with open(logPath, encoding="utf-8", errors="replace") as logFile:
                logText += logFile.read()
        self.assertIn("PromiseTestOperator handleInput invoked", logText)
        return oneRequest.response, logText

    @staticmethod
    def _outcomes(response: struct_pb2.Struct) -> list[tuple[str, float]]:
        return [
            (value.struct_value.fields["input"].string_value, value.struct_value.fields["runs"].number_value)
            for value in response.fields["outcomes"].list_value.values
        ]

    async def test_twoPromisesReturnTheirValues(self) -> None:
        response, _ = await self._async_runScenario(scenario="two_tasks")

        self.assertEqual(self._outcomes(response), [("a", 1.0), ("b", 1.0)])
        self.assertFalse(response.fields["make_replayed"].bool_value)

    async def test_redeliveredActivationReusesItsPromiseOperations(self) -> None:
        response, logText = await self._async_runScenario(
            scenario="two_tasks",
            initArgs={"fail_first_attempt": "true"},
        )

        # The activation ran twice: the first attempt failed after it made its Promises.
        self.assertEqual(response.fields["attempt"].number_value, 2.0)
        self.assertEqual(logText.count("PromiseTestOperator handleInput invoked"), 2)
        self.assertTrue(response.fields["make_replayed"].bool_value)
        # Each task ran once in total.
        self.assertEqual(self._outcomes(response), [("a", 1.0), ("b", 1.0)])
        self.assertEqual(logText.count("PromiseTestOperator task ran name=work"), 2)

    async def test_taskOfACancelledRootRunsNoUserCode(self) -> None:
        response, logText = await self._async_runScenario(scenario="cancelled")

        self.assertEqual(response.fields["target_runs"].number_value, 0.0)
        self.assertEqual(response.fields["probe_runs"].number_value, 1.0)
        self.assertNotIn("task ran name=work input=target", logText)
        # The skipped delivery was acked: it was handled once and not redelivered.
        self.assertEqual(logText.count("Promise task skipped"), 1)

    async def test_waitLongerThanTheAckWindowDeliversTheActivationOnce(self) -> None:
        windowMillis = 2000
        response, logText = await self._async_runScenario(
            scenario="slow_wait",
            initArgs={"slow_task_ms": str(3 * windowMillis)},
            ackWindowMillis=windowMillis,
        )

        self.assertEqual(response.fields["slept_ms"].number_value, float(3 * windowMillis))
        self.assertEqual(logText.count("PromiseTestOperator handleInput invoked"), 1)
        self.assertEqual(logText.count("PromiseTestOperator task ran name=slow"), 1)

    async def test_taskWithALongErrorFailsItsPromiseOnce(self) -> None:
        response, logText = await self._async_runScenario(scenario="long_error")

        # The task raised 10240 bytes of text, over the substrate's 4096-byte
        # inline limit. The Promise still failed, with the text cut to 1024 bytes.
        self.assertEqual(response.fields["outcome"].string_value, "failed")
        error = response.fields["error"].string_value
        self.assertTrue(error.startswith("RuntimeError: eee"), error[:64])
        self.assertTrue(error.endswith("... (truncated)"), error[-64:])
        self.assertEqual(len(error.encode("utf-8")), 1024)
        # The fail was accepted the first time, so the task was not redelivered.
        self.assertEqual(response.fields["runs"].number_value, 1.0)
        self.assertEqual(logText.count("PromiseTestOperator task ran name=long_error"), 1)

    async def test_taskValueOverTheInlineLimitFailsItsPromiseOnce(self) -> None:
        response, logText = await self._async_runScenario(scenario="big_value")

        # The task returned a 5000-byte string, over the substrate's 4096-byte
        # inline limit. The refused fulfill failed the Promise with the substrate's message.
        self.assertEqual(response.fields["outcome"].string_value, "failed")
        error = response.fields["error"].string_value
        self.assertIn("exceeds max_inline_outcome_bytes=4096", error)
        self.assertEqual(response.fields["runs"].number_value, 1.0)
        self.assertEqual(logText.count("PromiseTestOperator task ran name=big_value"), 1)


if __name__ == "__main__":
    unittest.main()
