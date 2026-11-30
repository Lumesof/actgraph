import asyncio
import logging
import os
import tempfile
import unittest
import uuid
from contextlib import contextmanager

from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.server import Server
from grpclib.testing import ChannelFor
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging import lumesof_logging
from lumecode.crdb.schemas.flow.db_orm_models import TabClusters, TabExecutors, TabFlowJobs
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.executor import (
    executor_control_service_grpc,
    executor_control_service_pb2,
)
from lumecode.actgraph.runtime.v1.executor.controller import ExecutorController
from lumecode.actgraph.runtime.v1.executor.executor import Executor
from lumecode.actgraph.runtime.v1.executor.executor_control_service import ExecutorControlService
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    KubernetesDeploymentBuilder,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    NamespaceSpec,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor_controller import (
    KubernetesExecutorController,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_CREATE as _K8S_OPERATION_CREATE,
    OPERATION_DELETE as _K8S_OPERATION_DELETE,
    FakeKubernetesApi,
    buildPod as buildFakePod,
    buildRunningContainerStatus as buildFakeRunningContainerStatus,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.workload_fixtures import (
    IDENTITY_NAMESPACE,
    buildOperatorWorkload,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    DestroyOutcome as LocalDestroyOutcome,
    LaunchOutcome as LocalLaunchOutcome,
)
from lumecode.actgraph.runtime.v1.executor.local.local_workload_status import (
    LocalWorkloadStatus,
)

# The executor's configured operator namespace, and the namespace a Deployment
# is actually created in. They are different strings on purpose: every workload
# carries its service identity's placement, so the configured value names no
# object and a backend that fell back to it would put Deployments under the
# wrong key.
_KUBERNETES_NAMESPACE = "lumeflow-operators"
_KUBERNETES_DEPLOYMENT_NAMESPACE = IDENTITY_NAMESPACE


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class _UnaryStream:
    def __init__(self, request) -> None:
        self._request = request
        self._received = False
        self.response = None

    async def recv_message(self):
        if self._received:
            return None
        self._received = True
        return self._request

    async def send_message(self, message):
        self.response = message


@contextmanager
def _captureExecutorControlLogs(level: int = logging.DEBUG):
    targetLogger = logging.getLogger("lumecode.actgraph.runtime.v1.executor.executor_control_service")
    handler = _CaptureHandler()
    originalLevel = targetLogger.level
    targetLogger.addHandler(handler)
    targetLogger.setLevel(level)
    try:
        yield handler
    finally:
        targetLogger.removeHandler(handler)
        targetLogger.setLevel(originalLevel)


class _StubWorkloadExecutor(Executor):
    """A `LOCAL_EXECUTOR` that speaks the workload contract without a substrate.

    `LOCAL_EXECUTOR` now means "typed workload", so the fixture behind it has to
    answer the three lifecycle calls the service dispatches. It returns the real
    `LaunchOutcome` / `DestroyOutcome` / `LocalWorkloadStatus` types rather than
    ad-hoc stand-ins, so a field the service reads cannot be renamed out from
    under this test, and it drives the state writer in the real order so the
    metadata transitions are exercised.
    """

    NAMESPACE = "local"

    def __init__(self, node_name: str) -> None:
        super().__init__(node_name)
        self.launchedWorkloads: list[object] = []
        self.destroyed = False

    async def async_launchWorkload(self, *, workload, snapshot, stateWriter):
        self.launchedWorkloads.append(workload)
        await stateWriter.async_recordIntended(
            namespace=self.NAMESPACE,
            deploymentName=f"lf-op-{self.node_name}",
            canonicalSpecHash="stub-hash",
        )
        await stateWriter.async_recordObserved()
        return LocalLaunchOutcome(
            launchStatus=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
            namespace=self.NAMESPACE,
            deploymentName=f"lf-op-{self.node_name}",
            canonicalSpecHash="stub-hash",
            message="stub launch",
        )

    async def async_getWorkloadStatus(self, *, identity, snapshot):
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
            message="stub running",
        )

    async def async_destroyWorkload(self, *, identity, snapshot, stateWriter):
        await stateWriter.async_recordDestroying()
        self.destroyed = True
        return LocalDestroyOutcome(completed=True, message="stub destroyed")

    async def async_getAppStatus(self, appId: str):
        raise NotImplementedError("the workload backend has no CAS-shaped status.")


class _TestLocalExecutorController(ExecutorController):
    def __init__(self) -> None:
        self.createCalls: list[dict[str, object]] = []
        #: Every executor handed to the service, so a test can assert that the
        #: service actually drove one rather than only that the RPC returned.
        self.createdExecutors: list["_StubWorkloadExecutor"] = []

    def getExecutorType(self) -> int:
        return executor_control_service_pb2.LOCAL_EXECUTOR

    async def async_createExecutor(
        self,
        name: str,
        executor_config: dict[str, object] | None = None,
    ) -> Executor:
        normalizedName = self._normalizeExecutorName(name)
        normalizedConfig = self._normalizeExecutorConfig(executor_config)
        jobId = str(normalizedConfig.get("job_id", "")).strip()
        if not jobId:
            raise ValueError("job_id must be provided in executor_config.")
        self.createCalls.append(
            {
                "name": normalizedName,
                "job_id": jobId,
                "config": dict(normalizedConfig),
            }
        )
        executor = _StubWorkloadExecutor(normalizedName)
        self.createdExecutors.append(executor)
        return executor


class ExecutorControlGrpcTests(unittest.IsolatedAsyncioTestCase):
    _db: InmemoryDevClusterFlowDb | None = None
    _engine = None
    _Session: async_sessionmaker[AsyncSession]

    @classmethod
    def setUpClass(cls) -> None:
        cls._db = InmemoryDevClusterFlowDb()
        cls._engine = create_async_engine(
            cls._db.getSqlAlchemyDialectUrl(),
            async_creator=cls._db.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        cls._Session = async_sessionmaker(cls._engine, expire_on_commit=False, class_=AsyncSession)

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            loop = asyncio.new_event_loop()
            loop.run_until_complete(cls._engine.dispose())
            loop.close()
        except Exception:
            pass
        if cls._db is not None:
            cls._db.tearDown()
            cls._db = None

    async def asyncSetUp(self) -> None:
        self._clusterId = uuid.uuid4()
        self._flowJobId = uuid.uuid4()
        self._services: list[ExecutorControlService] = []
        self._executorControlServers: list[tuple[Server, str]] = []
        self.addAsyncCleanup(self._async_cleanupExecutorControlServers)

        async with self._Session.begin() as session:
            await session.execute(
                insert(TabClusters).values(
                    id=self._clusterId,
                    name=f"cluster-{self._clusterId.hex[:8]}",
                )
            )
            await session.execute(
                insert(TabFlowJobs).values(
                    id=self._flowJobId,
                    serialized_dag="serialized-dag",
                    owner="owner@example.com",
                    cluster_id=self._clusterId,
                    status="CREATED",
                )
            )

    def _createService(
        self,
        *,
        controller: ExecutorController | None = None,
        controllerConfig: dict[str, object] | None = None,
    ) -> ExecutorControlService:
        service = ExecutorControlService(
            controller or _TestLocalExecutorController(),
            session_maker=self._Session,
            controllerConfig=controllerConfig,
        )
        self._services.append(service)
        self.addAsyncCleanup(service.async_close)
        return service

    def _buildWorkloadLaunchRequest(
        self,
        *,
        executorId: str,
    ) -> executor_control_service_pb2.LaunchRequest:
        """A minimal typed-workload launch, for the arm `LOCAL_EXECUTOR` now takes."""
        return executor_control_service_pb2.LaunchRequest(
            executor_id=executorId,
            workload=executor_control_service_pb2.OperatorWorkload(
                operator_container=executor_control_service_pb2.WorkloadContainerSpec(
                    image="registry/operator@sha256:" + "a" * 64,
                ),
                job_id=str(self._flowJobId),
                executor_id=executorId,
                opnet_targets=executor_control_service_pb2.OpNetTargets(
                    sidecar_bind_target="unix:///var/run/lumeflow/opnet/sidecar.sock",
                ),
            ),
        )

    async def _async_startExecutorControlServer(
        self,
        service: ExecutorControlService,
    ) -> str:
        server = Server([service])
        socketPath = os.path.join(
            tempfile.gettempdir(),
            f"executor-control-grpc-{uuid.uuid4().hex}.sock",
        )
        try:
            os.unlink(socketPath)
        except FileNotFoundError:
            pass
        await server.start(path=socketPath)
        self._executorControlServers.append((server, socketPath))
        return socketPath

    async def _async_cleanupExecutorControlServers(self) -> None:
        for server, socketPath in reversed(self._executorControlServers):
            server.close()
            await server.wait_closed()
            if os.path.exists(socketPath):
                try:
                    os.unlink(socketPath)
                except FileNotFoundError:
                    pass
        self._executorControlServers.clear()

    async def _async_assertRpcRaisesStatus(self, coro, expectedStatus: Status) -> None:
        with self.assertRaises(GRPCError) as context:
            await coro
        self.assertEqual(context.exception.status, expectedStatus)

    async def test_createReturnsExecutorHandle(self) -> None:
        controller = _TestLocalExecutorController()
        service = self._createService(controller=controller)

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            response = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )

        self.assertTrue(response.executor_id)
        self.assertTrue(response.executor_name)
        self.assertEqual(response.job_id, str(self._flowJobId))
        self.assertEqual(service.getExecutorType(), executor_control_service_pb2.LOCAL_EXECUTOR)
        # The substrate is untouched until Launch, asserted against the workload
        # executor the controller actually handed over.
        self.assertEqual(len(controller.createdExecutors), 1)
        self.assertEqual(controller.createdExecutors[0].launchedWorkloads, [])
        self.assertFalse(controller.createdExecutors[0].destroyed)

    async def test_structuredLogsIncludeExecutorCorrelationFields(self) -> None:
        service = self._createService()

        with _captureExecutorControlLogs() as captureHandler:
            createStream = _UnaryStream(
                executor_control_service_pb2.CreateRequest(
                    job_id=str(self._flowJobId),
                    executor_name="executor-structured",
                )
            )
            await service.async_create(createStream)
            executorId = createStream.response.executor_id

            launchRequest = self._buildWorkloadLaunchRequest(executorId=executorId)
            launchStream = _UnaryStream(launchRequest)
            await service.async_launch(launchStream)

            statusStream = _UnaryStream(
                executor_control_service_pb2.GetStatusRequest(executor_id=executorId)
            )
            await service.async_getStatus(statusStream)

            destroyStream = _UnaryStream(
                executor_control_service_pb2.DestroyRequest(executor_id=executorId)
            )
            await service.async_destroy(destroyStream)

        recordsByEvent = {
            record.__dict__.get(lumesof_logging.EVENT): record
            for record in captureHandler.records
            if lumesof_logging.EVENT in record.__dict__
        }

        createRecord = recordsByEvent["lumeflow.executor.create.completed"]
        self.assertEqual(createRecord.__dict__[lumesof_logging.EVENT_OUTCOME], "success")
        self.assertEqual(createRecord.__dict__[lumesof_logging.RPC_METHOD], "Create")
        self.assertEqual(createRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_ID], executorId)
        self.assertEqual(
            createRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_NAME],
            "executor-structured",
        )
        self.assertEqual(
            createRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(self._flowJobId),
        )
        self.assertEqual(
            createRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_TYPE],
            executor_control_service_pb2.LOCAL_EXECUTOR,
        )
        self.assertNotIn("reused", createRecord.__dict__)

        launchRecord = recordsByEvent["lumeflow.executor.launch.completed"]
        self.assertEqual(launchRecord.__dict__[lumesof_logging.EVENT_OUTCOME], "success")
        self.assertEqual(launchRecord.__dict__[lumesof_logging.RPC_METHOD], "Launch")
        self.assertEqual(launchRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_ID], executorId)
        self.assertEqual(
            launchRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(self._flowJobId),
        )
        # The executor type is the whole of what a reader has to go on now, and
        # it is still LOCAL_EXECUTOR. The backend attribute that used to sit
        # beside it named the dispatch branch; with one branch it took the same
        # value on every line, so it is not emitted -- asserted rather than
        # merely dropped, so it cannot quietly come back as a constant.
        self.assertEqual(
            launchRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_TYPE],
            executor_control_service_pb2.LOCAL_EXECUTOR,
        )
        self.assertNotIn(lumesof_logging.LUMESOF_BACKEND, launchRecord.__dict__)
        self.assertNotIn("status", launchRecord.__dict__)
        self.assertIn("status=", launchRecord.getMessage())

        getStatusRecord = recordsByEvent["lumeflow.executor.get_status.completed"]
        self.assertEqual(getStatusRecord.__dict__[lumesof_logging.EVENT_OUTCOME], "success")
        self.assertEqual(getStatusRecord.__dict__[lumesof_logging.RPC_METHOD], "GetStatus")
        self.assertEqual(
            getStatusRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_ID],
            executorId,
        )
        self.assertEqual(
            getStatusRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(self._flowJobId),
        )
        self.assertEqual(
            getStatusRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_TYPE],
            executor_control_service_pb2.LOCAL_EXECUTOR,
        )
        self.assertNotIn(lumesof_logging.LUMESOF_BACKEND, getStatusRecord.__dict__)
        self.assertNotIn("status", getStatusRecord.__dict__)
        self.assertIn("status=", getStatusRecord.getMessage())

        destroyRecord = recordsByEvent["lumeflow.executor.destroy.completed"]
        self.assertEqual(destroyRecord.__dict__[lumesof_logging.EVENT_OUTCOME], "success")
        self.assertEqual(destroyRecord.__dict__[lumesof_logging.RPC_METHOD], "Destroy")
        self.assertEqual(
            destroyRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_ID],
            executorId,
        )
        self.assertEqual(
            destroyRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(self._flowJobId),
        )
        self.assertEqual(
            destroyRecord.__dict__[lumesof_logging.LUMESOF_EXECUTOR_TYPE],
            executor_control_service_pb2.LOCAL_EXECUTOR,
        )
        self.assertNotIn(lumesof_logging.LUMESOF_BACKEND, destroyRecord.__dict__)

    async def test_loadExecutorMetadataFailsOnTypeMismatch(self) -> None:
        """A row written by a differently-configured Executor Control is refused.

        The stored type is `KUBERNETES_EXECUTOR` and the service under test is a
        `LOCAL_EXECUTOR`: both are live types, so this exercises the mismatch
        guard rather than the "unparseable string" path.
        """
        service = self._createService()
        executorId = uuid.uuid4()
        executorName = "executor-mismatched-type"

        async with self._Session.begin() as session:
            await session.execute(
                insert(TabExecutors).values(
                    id=executorId,
                    name=executorName,
                    executor_type="KUBERNETES_EXECUTOR",
                    serialized_executor=b"{}",
                    flow_job_id=self._flowJobId,
                )
            )

        with self.assertRaises(GRPCError) as context:
            await service.async_loadExecutorMetadata(executorName)

        self.assertEqual(context.exception.status, Status.FAILED_PRECONDITION)

    async def test_createAllocatesAnExecutorWithoutLaunchingAWorkload(self) -> None:
        """Create allocates the row and the executor, and launches nothing.

        Renamed from `test_createCreatesExecutorAppWithoutLaunch`: there is no
        app any more. It once rested on a recorder fed by `async_launchApp`,
        which nothing in this suite could reach, so that assertion held whatever
        Create did -- leaving `assertIsNotNone(metadata)` as the only live check.
        The claim is about the *workload* executor, so it is asserted there.
        """
        controller = _TestLocalExecutorController()
        service = self._createService(controller=controller)

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            response = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )

        metadata = service._executorMetadata.get(response.executor_id)
        self.assertIsNotNone(metadata)
        self.assertEqual(len(controller.createdExecutors), 1)
        self.assertEqual(controller.createdExecutors[0].launchedWorkloads, [])
        self.assertIsNotNone(
            await self._async_loadPersistedSnapshot(response.executor_id)
        )

    async def test_createPassesJobIdToLocalController(self) -> None:
        controller = _TestLocalExecutorController()
        service = self._createService(controller=controller)

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            response = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )

        self.assertEqual(response.job_id, str(self._flowJobId))
        self.assertEqual(
            controller.createCalls,
            [
                {
                    "name": response.executor_name,
                    "job_id": str(self._flowJobId),
                    "config": {"job_id": str(self._flowJobId)},
                }
            ],
        )

    async def test_destroyRemovesExecutorFromCrdb(self) -> None:
        service = self._createService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(executor_id=createResponse.executor_id)
            )

        self.assertEqual(destroyResponse.status, executor_control_service_pb2.DESTROY_STATUS_SUCCESS)
        async with self._Session() as session:
            dbRow = await session.get(TabExecutors, uuid.UUID(createResponse.executor_id))
        self.assertIsNone(dbRow)

    async def test_destroyTearsDownALocalWorkloadBeforeDeletingTheMetadata(self) -> None:
        """A `LOCAL_EXECUTOR` must reach the workload teardown, not fall past it.

        The Destroy dispatch used to test `== KUBERNETES_EXECUTOR`, so a
        `LOCAL_EXECUTOR` fell out of that branch, matched no backend below it,
        and had its row deleted with the sidecar subprocess and the container
        still running -- nine `lf-op-*` containers left `Exited (1)` behind a
        passing test. The metadata delete is not evidence of teardown, so this
        asserts the executor was actually driven.
        """
        controller = _TestLocalExecutorController()
        service = self._createService(controller=controller)

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildWorkloadLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            destroyResponse.status,
            executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
        )
        self.assertEqual(len(controller.createdExecutors), 1)
        # The counterpart of the empty-recorder assertions elsewhere in this
        # file: the same `launchedWorkloads` list is non-empty here, which is
        # what makes "it is empty" a claim about the service rather than about
        # a recorder nothing is wired to.
        self.assertEqual(len(controller.createdExecutors[0].launchedWorkloads), 1)
        self.assertTrue(
            controller.createdExecutors[0].destroyed,
            msg=(
                "Destroy deleted the metadata without calling "
                "async_destroyWorkload; the sidecar and the container leak."
            ),
        )
        self.assertIsNone(
            await self._async_loadPersistedSnapshot(createResponse.executor_id)
        )

    async def test_launchRejectsUnsetPayloadWithInvalidArgument(self) -> None:
        controller = _TestLocalExecutorController()
        service = self._createService(controller=controller)

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            launchRequest = executor_control_service_pb2.LaunchRequest(
                executor_id=createResponse.executor_id
            )
            self.assertFalse(launchRequest.HasField("workload"))
            with self.assertRaises(GRPCError) as ctx:
                await stub.Launch(launchRequest)

        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("workload must be provided", ctx.exception.message)
        # Rejected before the backend was driven, asserted on the workload
        # executor the controller handed over.
        self.assertEqual(len(controller.createdExecutors), 1)
        self.assertEqual(controller.createdExecutors[0].launchedWorkloads, [])

    async def test_localExecutorReportsItsOwnTypeThroughTheLifecycle(self) -> None:
        """The type stays `LOCAL_EXECUTOR` on every surface that reports one.

        Both backends drive the same contract, so the executor type is the only
        thing left that says which substrate ran the job. It reaches logs,
        `GetStatusResponse`, and the persisted `ExecutorMetadata`, and a local
        run that reported itself as Kubernetes on any of them would be
        indistinguishable from a real cluster launch after the fact.

        This is the surviving half of the deleted `GetCapabilities` assertion.
        The other half -- the launch payload mode -- has no successor: there is
        one payload, so there is nothing left to advertise.
        """
        controller = _TestLocalExecutorController()
        service = self._createService(controller=controller)

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildWorkloadLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            statusResponse = await stub.GetStatus(
                executor_control_service_pb2.GetStatusRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            statusResponse.executor_type,
            executor_control_service_pb2.LOCAL_EXECUTOR,
        )
        snapshot = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertEqual(
            snapshot.executor_type,
            executor_control_service_pb2.LOCAL_EXECUTOR,
        )

    async def test_createReusesPersistedLocalExecutorByNameWithJobId(self) -> None:
        firstController = _TestLocalExecutorController()
        firstService = self._createService(controller=firstController)
        executorName = "executor-local-reuse"

        async with ChannelFor([firstService]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            firstResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(
                    executor_name=executorName,
                    job_id=str(self._flowJobId),
                )
            )

        secondController = _TestLocalExecutorController()
        secondService = self._createService(controller=secondController)

        async with ChannelFor([secondService]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            secondResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(
                    executor_name=executorName,
                    job_id=str(self._flowJobId),
                )
            )

        self.assertEqual(secondResponse.executor_id, firstResponse.executor_id)
        self.assertEqual(secondResponse.executor_name, executorName)
        self.assertEqual(secondResponse.job_id, str(self._flowJobId))
        self.assertEqual(
            secondController.createCalls,
            [
                {
                    "name": executorName,
                    "job_id": str(self._flowJobId),
                    "config": {"job_id": str(self._flowJobId)},
                }
            ],
        )

    # ------------------------------------------------- Kubernetes backend flows

    def _createKubernetesService(
        self,
        *,
        api: FakeKubernetesApi | None = None,
    ) -> tuple[ExecutorControlService, FakeKubernetesApi, KubernetesExecutorController]:
        effectiveApi = api or FakeKubernetesApi()
        # As on a cluster: the control namespace and the identity namespace the
        # Security Controller created both exist before any Deployment lands in
        # them, and the fake refuses a create into a namespace that is not there.
        for name in (_KUBERNETES_NAMESPACE, _KUBERNETES_DEPLOYMENT_NAMESPACE):
            effectiveApi.putNamespace(NamespaceSpec(name=name))
        controller = KubernetesExecutorController(
            namespace=_KUBERNETES_NAMESPACE,
            api=effectiveApi,
        )
        service = ExecutorControlService(
            controller,
            session_maker=self._Session,
            controllerConfig={"type": "kubernetes"},
        )
        self._services.append(service)
        self.addAsyncCleanup(service.async_close)
        return service, effectiveApi, controller

    async def _async_loadPersistedSnapshot(
        self,
        executorId: str,
    ) -> executor_control_service_pb2.ExecutorMetadata | None:
        async with self._Session() as session:
            row = (
                await session.execute(
                    select(TabExecutors).where(TabExecutors.id == uuid.UUID(executorId))
                )
            ).scalar_one_or_none()
        if row is None:
            return None
        snapshot = executor_control_service_pb2.ExecutorMetadata()
        snapshot.ParseFromString(row.serialized_executor or b"")
        return snapshot

    def _buildKubernetesLaunchRequest(
        self,
        *,
        executorId: str,
        operatorImage: str | None = None,
    ) -> executor_control_service_pb2.LaunchRequest:
        workload = buildOperatorWorkload(
            jobId=str(self._flowJobId),
            executorId=executorId,
            **({"operatorImage": operatorImage} if operatorImage else {}),
        )
        return executor_control_service_pb2.LaunchRequest(
            executor_id=executorId,
            workload=workload,
        )

    async def test_createKubernetesExecutorTouchesNoCluster(self) -> None:
        """Create allocates a row and makes no Kubernetes API call.

        Create touches no substrate at all: no cluster object, no container, and
        no subprocess. Launch is what starts the workload.
        """
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(
                    executor_name="operator-executor",
                    job_id=str(self._flowJobId),
                )
            )

        self.assertEqual(api.calls, [])
        snapshot = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertIsNotNone(snapshot)
        self.assertEqual(
            snapshot.executor_type,
            executor_control_service_pb2.KUBERNETES_EXECUTOR,
        )
        self.assertEqual(
            snapshot.reconcile_state,
            executor_control_service_pb2.RECONCILE_UNKNOWN,
        )
        self.assertEqual(snapshot.kubernetes_resource.deployment_name, "")
        self.assertEqual(snapshot.canonical_spec_hash, "")

    async def test_createKubernetesExecutorIsRepeatable(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            request = executor_control_service_pb2.CreateRequest(
                executor_name="operator-executor",
                job_id=str(self._flowJobId),
            )
            first = await stub.Create(request)
            second = await stub.Create(request)

        self.assertEqual(first.executor_id, second.executor_id)
        self.assertEqual(api.calls, [])

    async def test_launchKubernetesWorkloadCreatesTheDeploymentAndPersistsObserved(
        self,
    ) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            launchResponse = await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )

        self.assertEqual(
            launchResponse.status,
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
        )
        expectedName = kubernetes_identity.buildDeploymentName(
            jobId=str(self._flowJobId),
            executorId=createResponse.executor_id,
        )
        self.assertIn((_KUBERNETES_DEPLOYMENT_NAMESPACE, expectedName), api.deployments)
        snapshot = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertEqual(
            snapshot.reconcile_state,
            executor_control_service_pb2.RECONCILE_OBSERVED,
        )
        self.assertEqual(snapshot.kubernetes_resource.namespace, _KUBERNETES_DEPLOYMENT_NAMESPACE)
        self.assertEqual(snapshot.kubernetes_resource.deployment_name, expectedName)
        self.assertRegex(snapshot.canonical_spec_hash, r"^[0-9a-f]{64}$")
        stored = api.deployments[(_KUBERNETES_DEPLOYMENT_NAMESPACE, expectedName)]
        self.assertEqual(
            stored.metadata.annotations[
                kubernetes_identity.SPEC_HASH_ANNOTATION_KEY
            ],
            snapshot.canonical_spec_hash,
        )

    async def test_repeatedKubernetesLaunchIsIdempotent(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            request = self._buildKubernetesLaunchRequest(
                executorId=createResponse.executor_id
            )
            first = await stub.Launch(request)
            second = await stub.Launch(request)

        self.assertEqual(first.status, second.status)
        self.assertEqual(len(api.deployments), 1)

    async def test_relaunchWithADivergentSpecFailsWithoutMutatingTheObject(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            expectedName = kubernetes_identity.buildDeploymentName(
                jobId=str(self._flowJobId),
                executorId=createResponse.executor_id,
            )
            originalHash = api.deployments[
                (_KUBERNETES_DEPLOYMENT_NAMESPACE, expectedName)
            ].metadata.annotations[kubernetes_identity.SPEC_HASH_ANNOTATION_KEY]
            divergent = await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id,
                    operatorImage="registry.example.com/operator@sha256:" + "e" * 64,
                )
            )

        self.assertEqual(
            divergent.status,
            executor_control_service_pb2.LAUNCH_STATUS_FAILED,
        )
        # Not patched, not deleted, not adopted.
        self.assertEqual(
            api.deployments[
                (_KUBERNETES_DEPLOYMENT_NAMESPACE, expectedName)
            ].metadata.annotations[kubernetes_identity.SPEC_HASH_ANNOTATION_KEY],
            originalHash,
        )
        self.assertEqual(api.operationCount(_K8S_OPERATION_DELETE), 0)

    async def test_launchRejectsAWorkloadWhoseExecutorIdDisagrees(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            request = executor_control_service_pb2.LaunchRequest(
                executor_id=createResponse.executor_id,
                workload=buildOperatorWorkload(
                    jobId=str(self._flowJobId),
                    executorId=str(uuid.uuid4()),
                ),
            )
            with self.assertRaises(GRPCError) as ctx:
                await stub.Launch(request)

        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(api.calls, [])

    async def test_launchRejectsAWorkloadWhoseJobIdDisagrees(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            request = executor_control_service_pb2.LaunchRequest(
                executor_id=createResponse.executor_id,
                workload=buildOperatorWorkload(
                    jobId=str(uuid.uuid4()),
                    executorId=createResponse.executor_id,
                ),
            )
            with self.assertRaises(GRPCError) as ctx:
                await stub.Launch(request)

        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(api.calls, [])

    async def test_launchRejectsAnInvalidWorkloadBeforeAnyApiCall(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            workload = buildOperatorWorkload(
                jobId=str(self._flowJobId),
                executorId=createResponse.executor_id,
            )
            workload.kubernetes_placement.operator_resources.memory_limit = ""
            with self.assertRaises(GRPCError) as ctx:
                await stub.Launch(
                    executor_control_service_pb2.LaunchRequest(
                        executor_id=createResponse.executor_id,
                        workload=workload,
                    )
                )

        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(api.calls, [])
        snapshot = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertEqual(
            snapshot.reconcile_state,
            executor_control_service_pb2.RECONCILE_UNKNOWN,
        )

    async def test_getStatusReportsWorkloadDetailForARunningPod(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            api.putPods(
                _KUBERNETES_DEPLOYMENT_NAMESPACE,
                [
                    buildFakePod(
                        namespace=_KUBERNETES_DEPLOYMENT_NAMESPACE,
                        name="operator-pod",
                        labels=kubernetes_identity.buildIdentityLabels(
                            jobId=str(self._flowJobId),
                            executorId=createResponse.executor_id,
                            operatorName="sorter",
                        ),
                        phase="Running",
                        containerStatuses=[
                            buildFakeRunningContainerStatus(
                                name=kubernetes_identity.OPERATOR_CONTAINER_NAME,
                                ready=True,
                                restartCount=3,
                            )
                        ],
                        initContainerStatuses=[
                            buildFakeRunningContainerStatus(
                                name=kubernetes_identity.SIDECAR_CONTAINER_NAME,
                                ready=True,
                                restartCount=1,
                            )
                        ],
                    )
                ],
            )
            statusResponse = await stub.GetStatus(
                executor_control_service_pb2.GetStatusRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            statusResponse.executor_type,
            executor_control_service_pb2.KUBERNETES_EXECUTOR,
        )
        self.assertEqual(
            statusResponse.status,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )
        self.assertTrue(statusResponse.HasField("workload_detail"))
        self.assertEqual(statusResponse.workload_detail.operator_restart_count, 3)
        self.assertEqual(statusResponse.workload_detail.sidecar_restart_count, 1)
        self.assertEqual(statusResponse.workload_detail.workload_phase, "Running")
        self.assertEqual(statusResponse.process_group_id, 0)

    async def test_getStatusBeforeLaunchIsPendingRatherThanNotFound(self) -> None:
        """A created-but-never-launched executor is launchable, not failed."""
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            statusResponse = await stub.GetStatus(
                executor_control_service_pb2.GetStatusRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            statusResponse.status,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(api.calls, [])

    async def test_getStatusAfterAManualDeletionReportsFailure(self) -> None:
        """Manual deletion of a managed Deployment is job failure in v1."""
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            api.deployments.clear()
            statusResponse = await stub.GetStatus(
                executor_control_service_pb2.GetStatusRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            statusResponse.status,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertIn("not recreated", statusResponse.message)
        # Read-only: nothing was recreated on the way out.
        self.assertEqual(api.deployments, {})

    async def test_getStatusOnACorruptReconcileRowIsAPreconditionNotAnInternal(
        self,
    ) -> None:
        """`KubernetesReconcileStateError` from a status read, over the wire.

        A row that reached OBSERVED and carries no namespace is corrupt: Launch
        persists the namespace before it creates anything, so the executor
        refuses to read the cluster with a `KubernetesReconcileStateError`
        rather than substitute its own namespace and report a running job's
        Deployment as deleted.

        Unmapped, that fell through to the catch-all and became `INTERNAL` --
        on every poll, for as long as the caller keeps polling, which reads as
        "this service is broken" rather than "this executor's state and the
        cluster disagree and no retry will fix it". `Launch` already maps the
        same exception to `FAILED_PRECONDITION`; the two calls must not
        disagree about what the same fault means.

        The corruption is introduced by blanking the persisted namespace on the
        metadata the service holds -- which is exactly the shape of the row
        this refusal exists for -- and everything else here is the real
        service, the real executor and the real fake API server.
        """
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            metadata = service._executorMetadata[createResponse.executor_id]
            self.assertTrue(
                metadata.kubernetesNamespace,
                "Launch must have persisted a namespace for this to corrupt",
            )
            callsBefore = len(api.calls)
            metadata.kubernetesNamespace = ""

            with self.assertRaises(GRPCError) as caught:
                await stub.GetStatus(
                    executor_control_service_pb2.GetStatusRequest(
                        executor_id=createResponse.executor_id
                    )
                )

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("records no namespace", str(caught.exception.message))
        # And it refused before reading anything: substituting a namespace is
        # the outcome the refusal exists to prevent.
        self.assertEqual(len(api.calls), callsBefore)

    async def test_destroyDeletesTheDeploymentAndThenTheMetadata(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            destroyResponse.status,
            executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
        )
        self.assertEqual(api.deployments, {})
        deleteCalls = [
            call for call in api.calls if call.operation == _K8S_OPERATION_DELETE
        ]
        self.assertEqual(len(deleteCalls), 1)
        self.assertEqual(deleteCalls[0].propagationPolicy, "Foreground")
        self.assertIsNone(
            await self._async_loadPersistedSnapshot(createResponse.executor_id)
        )

    async def test_destroyIsSuccessWhenTheDeploymentIsAlreadyAbsent(self) -> None:
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            api.deployments.clear()
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            destroyResponse.status,
            executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
        )
        self.assertIsNone(
            await self._async_loadPersistedSnapshot(createResponse.executor_id)
        )

    async def test_destroyFailureRetainsMetadataAtDestroying(self) -> None:
        """Metadata is the only record of what to clean up.

        Deleting it before teardown is confirmed would convert a transient API
        failure into a permanent orphan, so a failed Destroy has to leave the row
        behind and stay retryable.
        """
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            api.queueApiError(_K8S_OPERATION_DELETE, status=503, reason="Unavailable")
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            destroyResponse.status,
            executor_control_service_pb2.DESTROY_STATUS_FAILED,
        )
        snapshot = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertIsNotNone(snapshot)
        self.assertEqual(
            snapshot.reconcile_state,
            executor_control_service_pb2.RECONCILE_DESTROYING,
        )

    async def test_destroyRefusesToDeleteAnObjectThisExecutorDoesNotOwn(self) -> None:
        """End to end, through the real service: Destroy must not delete a stranger.

        Launch hits 409 against an object at this executor's deterministic name
        whose identity labels belong to a different executor, so it is counted as
        an orphan and the launch fails. Flow Server then cancels the job. Destroy
        must leave the object alone: deleting it would foreground-delete another
        executor's running workload and every Pod under it.
        """
        service, api, _controller = self._createKubernetesService()

        async with ChannelFor([service]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            # The name this executor will address, derived the same way the
            # builder derives it rather than hardcoded.
            managedName = kubernetes_identity.buildDeploymentName(
                jobId=str(self._flowJobId),
                executorId=createResponse.executor_id,
            )
            # A stranger squatting on it, rendered by the real builder so its
            # labels are genuinely another executor's.
            stranger = KubernetesDeploymentBuilder(
                namespace=_KUBERNETES_DEPLOYMENT_NAMESPACE
            ).buildIntendedDeployment(
                buildOperatorWorkload(
                    jobId=str(uuid.uuid4()), executorId=str(uuid.uuid4())
                )
            )
            stranger.deployment.metadata.name = managedName
            api.putDeployment(stranger.deployment)
            strangerHash = stranger.canonicalSpecHash

            launchResponse = await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            self.assertEqual(
                launchResponse.status,
                executor_control_service_pb2.LAUNCH_STATUS_FAILED,
            )
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            destroyResponse.status,
            executor_control_service_pb2.DESTROY_STATUS_FAILED,
        )
        # The stranger is untouched: still present, still its own object, and no
        # delete was ever issued.
        self.assertEqual(api.operationCount(_K8S_OPERATION_DELETE), 0)
        self.assertIn((_KUBERNETES_DEPLOYMENT_NAMESPACE, managedName), api.deployments)
        self.assertEqual(
            kubernetes_identity.extractSpecHashAnnotation(
                api.deployments[(_KUBERNETES_DEPLOYMENT_NAMESPACE, managedName)]
            ),
            strangerHash,
        )
        # Metadata is retained, so the refusal stays visible rather than being
        # silently dropped along with the row.
        snapshot = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertIsNotNone(snapshot)

    async def test_destroyResumesFromAPersistedDestroyingRowAfterAReload(self) -> None:
        """An interrupted Destroy resumes rather than being re-diagnosed.

        The second service instance shares no in-memory state with the first, so
        it must recover from the persisted reconciliation state alone.
        """
        firstService, api, _controller = self._createKubernetesService()

        async with ChannelFor([firstService]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            api.queueApiError(_K8S_OPERATION_DELETE, status=503, reason="Unavailable")
            await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id
                )
            )

        secondService, _api, _controller2 = self._createKubernetesService(api=api)
        async with ChannelFor([secondService]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            statusResponse = await stub.GetStatus(
                executor_control_service_pb2.GetStatusRequest(
                    executor_id=createResponse.executor_id
                )
            )
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id
                )
            )

        self.assertEqual(
            statusResponse.status,
            executor_control_service_pb2.RUNTIME_STATUS_TERMINATED,
        )
        self.assertEqual(
            destroyResponse.status,
            executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
        )
        self.assertEqual(api.deployments, {})
        self.assertIsNone(
            await self._async_loadPersistedSnapshot(createResponse.executor_id)
        )

    async def test_reloadedExecutorAtIntendedStaysLaunchable(self) -> None:
        """The lost-response case, across a process restart.

        A row whose create never landed must remain retryable, and the retry must
        address the same deterministic object rather than allocating a second one.
        """
        firstService, api, _controller = self._createKubernetesService()

        async with ChannelFor([firstService]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            api.queueTimeout(_K8S_OPERATION_CREATE)
            with self.assertRaises(GRPCError):
                await stub.Launch(
                    self._buildKubernetesLaunchRequest(
                        executorId=createResponse.executor_id
                    )
                )

        snapshot = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertEqual(
            snapshot.reconcile_state,
            executor_control_service_pb2.RECONCILE_INTENDED,
        )
        self.assertEqual(api.deployments, {})

        secondService, _api, _controller2 = self._createKubernetesService(api=api)
        async with ChannelFor([secondService]) as channel:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            statusResponse = await stub.GetStatus(
                executor_control_service_pb2.GetStatusRequest(
                    executor_id=createResponse.executor_id
                )
            )
            launchResponse = await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )

        self.assertEqual(
            statusResponse.status,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(
            launchResponse.status,
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
        )
        self.assertEqual(len(api.deployments), 1)
        reloaded = await self._async_loadPersistedSnapshot(createResponse.executor_id)
        self.assertEqual(
            reloaded.reconcile_state,
            executor_control_service_pb2.RECONCILE_OBSERVED,
        )

    async def test_fullLifecycleOverAStartedGrpcServerOnAUnixSocket(self) -> None:
        """Create, Launch, GetStatus, Destroy across a real server socket.

        Re-pointed from the VM backend, which used to be the only vehicle that
        drove the four RPCs through a `Server` bound to a UDS rather than through
        the in-process `ChannelFor`. What that vehicle was actually covering is
        the transport -- grpclib server binding, UDS framing, and the streams the
        service writes on -- not anything VM-specific, so it moves to the
        Kubernetes backend rather than disappearing with the VM executor.
        """
        service, api, _controller = self._createKubernetesService()
        serverSocketPath = await self._async_startExecutorControlServer(service)
        channel = Channel(path=serverSocketPath)
        try:
            stub = executor_control_service_grpc.ExecutorControlServiceStub(channel)
            createResponse = await stub.Create(
                executor_control_service_pb2.CreateRequest(job_id=str(self._flowJobId))
            )
            launchResponse = await stub.Launch(
                self._buildKubernetesLaunchRequest(
                    executorId=createResponse.executor_id
                )
            )
            statusResponse = await stub.GetStatus(
                executor_control_service_pb2.GetStatusRequest(
                    executor_id=createResponse.executor_id,
                )
            )
            destroyResponse = await stub.Destroy(
                executor_control_service_pb2.DestroyRequest(
                    executor_id=createResponse.executor_id,
                )
            )
        finally:
            channel.close()

        expectedName = kubernetes_identity.buildDeploymentName(
            jobId=str(self._flowJobId),
            executorId=createResponse.executor_id,
        )
        self.assertEqual(
            launchResponse.status,
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
        )
        self.assertEqual(launchResponse.job_id, str(self._flowJobId))
        self.assertEqual(statusResponse.job_id, str(self._flowJobId))
        self.assertEqual(
            statusResponse.executor_type,
            executor_control_service_pb2.KUBERNETES_EXECUTOR,
        )
        self.assertEqual(
            destroyResponse.status,
            executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
        )
        # The transport is the point, but the backend still has to have been
        # driven end to end: the Deployment was created and then deleted, and
        # the metadata row is gone.
        createCalls = [
            call for call in api.calls if call.operation == _K8S_OPERATION_CREATE
        ]
        deleteCalls = [
            call for call in api.calls if call.operation == _K8S_OPERATION_DELETE
        ]
        self.assertEqual(len(createCalls), 1)
        self.assertEqual(len(deleteCalls), 1)
        self.assertEqual(deleteCalls[0].name, expectedName)
        self.assertEqual(api.deployments, {})
        self.assertIsNone(
            await self._async_loadPersistedSnapshot(createResponse.executor_id)
        )


def _encodeLengthDelimitedField(fieldNumber: int, value: bytes) -> bytes:
    """Hand-encode one length-delimited protobuf field, without using the runtime."""
    if len(value) >= 128:
        raise ValueError("helper only encodes single-byte lengths")
    tag = (fieldNumber << 3) | 2
    return bytes([tag, len(value)]) + value


def _encodeVarintField(fieldNumber: int, value: int) -> bytes:
    """Hand-encode one varint protobuf field, without using the runtime."""
    if not 0 <= value < 128:
        raise ValueError("helper only encodes single-byte varints")
    tag = fieldNumber << 3
    return bytes([tag, value])


class ExecutorControlServiceStaticContractTests(unittest.TestCase):
    """Tests for the pure decode and capability helpers, without a live service."""

    def test_parseExecutorSnapshotSkipsLegacyCtldAddressAtFieldFour(self) -> None:
        # ExecutorMetadata rows written before 2026-03-24 carry a string
        # ctld_address at field 4, which now holds the ReconcileState varint.
        # A wire-type mismatch must be skipped as an unknown field: if it ever
        # became a hard error, _parseExecutorSnapshot turns any ParseFromString
        # failure into INTERNAL, so every such row would become a permanently
        # undecodable executor on restart recovery.
        executorId = str(uuid.uuid4())
        jobId = str(uuid.uuid4())
        legacyBytes = b"".join(
            [
                _encodeLengthDelimitedField(1, executorId.encode("utf-8")),
                _encodeLengthDelimitedField(2, b"executor-legacy"),
                _encodeVarintField(3, executor_control_service_pb2.LOCAL_EXECUTOR),
                # Field 4, wire type 2: the removed legacy string.
                _encodeLengthDelimitedField(4, b"tcp://10.0.0.7:50055"),
                _encodeLengthDelimitedField(5, jobId.encode("utf-8")),
            ]
        )
        self.assertEqual(legacyBytes[legacyBytes.index(b"tcp://10.0.0.7:50055") - 2], 0x22)

        snapshot = ExecutorControlService._parseExecutorSnapshot(legacyBytes)

        self.assertEqual(snapshot.executor_id, executorId)
        self.assertEqual(snapshot.executor_name, "executor-legacy")
        self.assertEqual(snapshot.executor_type, executor_control_service_pb2.LOCAL_EXECUTOR)
        self.assertEqual(snapshot.job_id, jobId)
        self.assertEqual(
            snapshot.reconcile_state,
            executor_control_service_pb2.RECONCILE_UNKNOWN,
        )
        # Fields this row never carried stay at their defaults rather than
        # picking up bytes from the skipped legacy field.
        self.assertEqual(snapshot.canonical_spec_hash, "")
        self.assertFalse(snapshot.HasField("kubernetes_resource"))

    def test_parseExecutorSnapshotRewritesLegacyRowWithReconcileState(self) -> None:
        executorId = str(uuid.uuid4())
        legacyBytes = b"".join(
            [
                _encodeLengthDelimitedField(1, executorId.encode("utf-8")),
                _encodeLengthDelimitedField(4, b"tcp://10.0.0.7:50055"),
            ]
        )

        snapshot = ExecutorControlService._parseExecutorSnapshot(legacyBytes)
        snapshot.reconcile_state = executor_control_service_pb2.RECONCILE_OBSERVED

        reparsed = ExecutorControlService._parseExecutorSnapshot(snapshot.SerializeToString())

        self.assertEqual(reparsed.executor_id, executorId)
        self.assertEqual(
            reparsed.reconcile_state,
            executor_control_service_pb2.RECONCILE_OBSERVED,
        )


if __name__ == "__main__":
    unittest.main()
