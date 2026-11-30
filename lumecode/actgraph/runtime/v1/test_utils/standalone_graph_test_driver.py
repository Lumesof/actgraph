from __future__ import annotations

import abc
import asyncio
import contextlib
import logging
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional, Sequence

from google.protobuf import any_pb2
from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.server import Server
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging.test_log_collectors import OtlpTestLogCollector
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.crdb.schemas.flow.db_orm_models import TabClusters
from lumecode.actgraph.runtime.v1.executor import executor_control_service_grpc
from lumecode.actgraph.runtime.v1.executor.executor_control_service import ExecutorControlService
from lumecode.actgraph.runtime.v1.executor.local.docker_api import DockerApi
from lumecode.actgraph.runtime.v1.executor.local.local_executor_controller import (
    SIDECAR_BAZEL_LABEL,
    LocalExecutorController,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.flow_server import kubernetes_launch
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_grpc, flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.actgraph.runtime.v1.graph.graph import Graph
from lumecode.actgraph.runtime.v1.opnet import (
    opnet_controller_grpc,
    opnet_types_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    OpNetSubstrateSyncClient,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import OpNetControllerService, OpNetManagerService
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import (
    SubstrateConfig,
    _channelFromTarget,
)
from python.runfiles import Runfiles

LOG = logging.getLogger(__name__)

#: Where `sidecar_main` is found in this test target's runfiles. It is executor
#: configuration rather than a per-job input: `sidecar_container.image` names an
#: image, and there is no image on a machine that runs the sidecar as a
#: subprocess. A test using this driver must carry the binary in its `data`.
_SIDECAR_MAIN_RUNFILES_PATHS = (
    "_main/lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_main",
    "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_main",
    "bazel-bin/lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_main",
)

#: Where each operator instance's directory is created: the socket, the two log
#: files, and `instance.json`. `/tmp` and deliberately **not** `TEST_TMPDIR`,
#: because the directory is bind-mounted into a container and the Docker daemon
#: -- which does not run inside the Bazel sandbox -- has to be able to resolve
#: the path. Anchoring in the sandbox works under `bazel run` and fails under
#: `bazel test`, which is a difference nobody enjoys discovering.
_DEFAULT_LOCAL_INSTANCE_ROOT = "/tmp"

#: The cluster-controlled settings the workload builder requires, filled in with
#: the values that are true on one machine.
#:
#: `sidecarImage` is a placeholder and is never read: the local backend ignores
#: `sidecar_container.image` wholesale, because it runs `sidecar_main` as a
#: subprocess. The resource requests and limits are likewise ignored -- they
#: describe a kubelet -- but the builder requires them, so plausible values are
#: supplied rather than the requirement being relaxed for one caller.
#:
#: `inClusterOpNetTargets=False` is the load-bearing one. It stops the builder
#: rewriting the OpNet targets onto in-cluster Service DNS: the sidecar here is a
#: process beside the substrate, and the configured targets are unix sockets that
#: no Service name can stand in for.
_LOCAL_LAUNCH_SETTINGS = kubernetes_launch.KubernetesLaunchSettings(
    sidecarImage="local/sidecar-subprocess:ignored",
    controlNamespace="",
    operatorResources=kubernetes_launch.ContainerResourceSettings(
        cpuRequest="100m",
        memoryRequest="128Mi",
        cpuLimit="2",
        memoryLimit="2Gi",
    ),
    inClusterOpNetTargets=False,
)
_DEFAULT_OWNER = "owner@example.com"
_DEFAULT_STATUS_TIMEOUT_SECONDS = 120.0
_DEFAULT_STATUS_POLL_SECONDS = 0.1
_DEFAULT_SYNC_CALL_TIMEOUT_MS = 120_000
_DEFAULT_COLLECTOR_DUMP_SECONDS = 1.0
_CANONICAL_ANY_TYPE_PREFIX = "type.googleapis.com/"
_DEFAULT_SUBSTRATE_REPLICA_COUNT = 3
_SUBSTRATE_REPLICA_COUNT_ENV = "BRAFT_SUBSTRATE_NUM_REPLICAS"
_ALLOWED_SUBSTRATE_REPLICA_COUNTS = frozenset((1, 3, 5))
_SUBSTRATE_PENDING_ACK_MAX_DURATION_MS = 10_000
#: How long cleanup waits for a cancelled job to actually reach CANCELLED.
#: `CancelJob` -> `Destroy` is the only trigger for local-executor container
#: teardown on the happy path, so a wait that expires means containers and
#: sidecars are probably still alive. The value is a budget, not a deadline
#: anything depends on; it exists as a constant so the log can name it.
_CANCEL_WAIT_TIMEOUT_SECONDS = 90.0


def _getSubstrateReplicaCountFromEnv() -> int:
    rawValue = os.getenv(_SUBSTRATE_REPLICA_COUNT_ENV, "").strip()
    if not rawValue:
        return _DEFAULT_SUBSTRATE_REPLICA_COUNT
    try:
        replicaCount = int(rawValue)
    except ValueError as exc:
        raise ValueError(
            f"{_SUBSTRATE_REPLICA_COUNT_ENV} must be an integer in "
            f"{sorted(_ALLOWED_SUBSTRATE_REPLICA_COUNTS)}; got {rawValue!r}"
        ) from exc
    if replicaCount not in _ALLOWED_SUBSTRATE_REPLICA_COUNTS:
        raise ValueError(
            f"{_SUBSTRATE_REPLICA_COUNT_ENV} must be one of "
            f"{sorted(_ALLOWED_SUBSTRATE_REPLICA_COUNTS)}; got {replicaCount}"
        )
    return replicaCount


class BasePublisher(abc.ABC):
    @abc.abstractmethod
    async def publish(self) -> None:
        """Publish all graph dependencies required for a standalone test run."""


class SyncGeneratorAndVerifier(abc.ABC):
    @abc.abstractmethod
    async def generate(self) -> any_pb2.Any | None:
        """Return the next request payload or None when generation is complete."""

    @abc.abstractmethod
    async def verify(self, message: any_pb2.Any) -> bool:
        """Return True when a bridge response satisfies test expectations."""


class AsyncGeneratorAndVerifier(abc.ABC):
    @abc.abstractmethod
    async def startVerifier(self) -> None:
        """Start verifier-side resources. Runs on a dedicated verifier loop."""

    @abc.abstractmethod
    async def generate(self) -> any_pb2.Any | None:
        """Return the next message to inject or None when generation is complete."""

    @abc.abstractmethod
    async def getVerificationResult(self) -> bool:
        """Return True when verifier-side assertions passed."""


@dataclass(frozen=True)
class FlowServerFactoryContext:
    sessionMaker: async_sessionmaker[AsyncSession]
    clusterId: uuid.UUID
    opnetManagerClient: object
    executorControlClient: object
    opnetControllerTarget: str
    sidecarBraftNodeControlTarget: str
    sidecarBraftDataPlaneTarget: str
    sidecarBraftControlTarget: str
    #: The cluster-controlled launch settings, handed over directly rather than
    #: looked up. There is no cluster config service here, and the lookup treats
    #: its absence as "every key is unset", which would fail every launch with
    #: FAILED_PRECONDITION naming a key nothing was ever going to set.
    launchSettings: kubernetes_launch.KubernetesLaunchSettings
    enableCreateLoop: bool
    #: The substrate's redelivery lease, which Flow Server hands every operator
    #: it launches (`operatorDeliveryLeaseMs`).
    operatorDeliveryLeaseMs: int


@dataclass(frozen=True)
class StandaloneGraphRunContext:
    clusterId: uuid.UUID
    jobId: str
    sessionMaker: async_sessionmaker[AsyncSession]
    flowServerStub: flow_server_grpc.FlowServerStub
    opnetManagerClient: object


@dataclass(frozen=True)
class _SubstrateReplicaRuntime:
    process: subprocess.Popen[bytes]
    nodeId: str
    raftPeer: str
    managerTarget: str
    nodeTarget: str
    managerUdsPath: str
    nodeUdsPath: str
    rootDir: str


@dataclass(frozen=True)
class _SubstrateRuntime:
    rootDir: str
    raftPeers: tuple[str, ...]
    managerTargets: tuple[str, ...]
    nodeTargets: tuple[str, ...]
    replicas: tuple[_SubstrateReplicaRuntime, ...]

    @property
    def bootstrapManagerTarget(self) -> str:
        return self.managerTargets[0]

    @property
    def bootstrapNodeTarget(self) -> str:
        return self.nodeTargets[0]


@dataclass(frozen=True)
class _Runtime:
    clusterId: uuid.UUID
    engine: object
    sessionMaker: async_sessionmaker[AsyncSession]
    substrateRuntime: _SubstrateRuntime
    opnetControllerCollection: OpNetControllerCollection
    opnetServer: Server
    opnetUdsPath: str
    opnetManagerServer: Server
    opnetManagerUdsPath: str
    opnetChannel: Channel
    opnetManagerClient: object
    executorController: LocalExecutorController
    executorService: ExecutorControlService
    executorServer: Server
    executorUdsPath: str
    executorChannel: Channel
    otlpCollector: OtlpTestLogCollector
    collectorStopEvent: asyncio.Event
    collectorDumpTasks: tuple[asyncio.Task[None], ...]
    otlpUdsPath: str
    otlpEndpoint: str
    flowServer: FlowServerService
    flowServerServer: Server
    flowServerUdsPath: str
    flowServerChannel: Channel
    flowServerStub: flow_server_grpc.FlowServerStub
    syncClient: OpNetSubstrateSyncClient | None


_BRAFT_GROUP_ID = "opnet-substrate-test"


class _VerifierLoopThread:
    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._stop = threading.Event()

    def start(self) -> None:
        if self._thread is not None:
            return

        def _threadMain() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop
            self._ready.set()
            try:
                loop.run_forever()
            finally:
                pending = asyncio.all_tasks(loop=loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                loop.close()
                self._stop.set()

        self._thread = threading.Thread(target=_threadMain, name="standalone-graph-verifier-loop", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout=5.0):
            raise RuntimeError("Verifier loop thread did not start.")

    async def async_runCoroutine(self, coro):
        if self._loop is None:
            raise RuntimeError("Verifier loop is not started.")
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        wrapped = asyncio.wrap_future(future)
        return await wrapped

    def close(self) -> None:
        loop = self._loop
        if loop is None:
            return
        loop.call_soon_threadsafe(loop.stop)
        if not self._stop.wait(timeout=5.0):
            raise RuntimeError("Verifier loop thread did not stop cleanly.")
        self._loop = None

class StandaloneGraphTestDriver:
    _publishedByClass: set[tuple[str, str]] = set()

    def __init__(
        self,
        *,
        clusterAsyncPgConnFactory: Callable[[], Awaitable[object]],
        clusterDialectUrl: str,
        graphObject: dag_pb2.Dag | Graph | type[Graph] | object,
        publisher: BasePublisher,
        generatorAndVerifier: SyncGeneratorAndVerifier | AsyncGeneratorAndVerifier,
        testClassName: str,
        owner: str = _DEFAULT_OWNER,
        sidecarBinaryPath: str = "",
        localInstanceRoot: str = "",
        statusTimeoutSeconds: float = _DEFAULT_STATUS_TIMEOUT_SECONDS,
        statusPollSeconds: float = _DEFAULT_STATUS_POLL_SECONDS,
        flowServerFactory: Callable[[FlowServerFactoryContext], FlowServerService] | None = None,
        enableCreateLoop: bool = True,
        appId: str | None = None,
        pendingAckMaxDurationMillis: int = _SUBSTRATE_PENDING_ACK_MAX_DURATION_MS,
        substrateArgs: Sequence[str] | None = None,
        operatorInitArgsOverrides: dict[str, dict[str, str]] | None = None,
        dockerApi: DockerApi | None = None,
    ) -> None:
        """Configure one run; nothing starts until `async_run`.

        `dockerApi` is an injection seam for tests, mirroring
        `StandaloneOperatorTestDriver`'s: it is passed straight through to the
        `LocalExecutorController` as its `api`. `None` -- every existing caller
        -- keeps today's behaviour exactly: the controller builds the real
        Docker client on first use.
        """
        if not testClassName.strip():
            raise ValueError("testClassName must be provided")
        if not owner.strip():
            raise ValueError("owner must be provided")
        if int(pendingAckMaxDurationMillis) <= 0:
            raise ValueError("pendingAckMaxDurationMillis must be > 0")
        if not clusterDialectUrl.strip():
            raise ValueError("clusterDialectUrl must be provided")
        self._clusterAsyncPgConnFactory = clusterAsyncPgConnFactory
        # SQLAlchemy dialect selector only; the real connection comes from
        # clusterAsyncPgConnFactory. Both must come from the same in-memory
        # fixture so the driver never names a database engine itself.
        self._clusterDialectUrl = clusterDialectUrl.strip()
        self._graphObject = graphObject
        self._publisher = publisher
        self._generatorAndVerifier = generatorAndVerifier
        self._testClassName = testClassName.strip()
        self._owner = owner.strip()
        # Resolved from runfiles when not supplied. Left as configuration so a
        # caller running against a hand-built sidecar can point at it.
        self._sidecarBinaryPath = (sidecarBinaryPath or "").strip()
        # Anchored under /tmp, never TEST_TMPDIR: the instance directory is
        # bind-mounted into a container, so the **Docker daemon** has to be able
        # to resolve the path, and it does not run inside the Bazel sandbox.
        self._localInstanceRoot = (localInstanceRoot or "").strip()
        self._statusTimeoutSeconds = max(float(statusTimeoutSeconds), 1.0)
        self._statusPollSeconds = max(float(statusPollSeconds), 0.01)
        self._flowServerFactory = flowServerFactory
        self._enableCreateLoop = bool(enableCreateLoop)
        self._appId = (appId or "").strip() or f"standalone-graph-{uuid.uuid4().hex}"
        self._pendingAckMaxDurationMillis = int(pendingAckMaxDurationMillis)
        self._substrateArgs = list(substrateArgs or ())
        # Per-operator init_args overrides forwarded on SubmitJob, so tests can
        # exercise the override path end to end rather than only at authoring.
        self._operatorInitArgsOverrides = {
            operatorName: dict(values)
            for operatorName, values in (operatorInitArgsOverrides or {}).items()
        }
        self._dockerApi = dockerApi

    async def async_run(self) -> None:
        await self._async_publishOncePerTestClass()
        dag = self._materializeDag()
        mode = self._resolveExecutionMode(dag=dag)
        runtime = await self._async_startRuntime(dag=dag, mode=mode)
        syncClient: OpNetSubstrateSyncClient | None = None
        jobId = ""
        try:
            LOG.info("standalone driver submitting job app_id=%s mode=%s", self._appId, mode)
            submitResponse = await runtime.flowServerStub.SubmitJob(
                flow_server_pb2.SubmitJobRequest(
                    owner=self._owner,
                    cluster_id=str(runtime.clusterId),
                    serialized_dag=dag.SerializeToString(),
                    app_id=self._appId,
                    operator_init_args_overrides={
                        operatorName: flow_server_pb2.OperatorInitArgs(values=values)
                        for operatorName, values in self._operatorInitArgsOverrides.items()
                    },
                )
            )
            jobId = submitResponse.job_id
            LOG.info("standalone driver job submitted job_id=%s", jobId)
            LOG.info("standalone driver waiting for CREATED job_id=%s", jobId)
            await self._async_waitForJobStatus(
                flowServerStub=runtime.flowServerStub,
                jobId=jobId,
                expectedStatus=flow_server_pb2.JOB_STATUS_CREATED,
            )
            LOG.info("standalone driver job reached CREATED job_id=%s", jobId)
            LOG.info("standalone driver calling StartJob job_id=%s", jobId)
            await runtime.flowServerStub.StartJob(flow_server_pb2.StartJobRequest(job_id=jobId))
            LOG.info("standalone driver StartJob returned job_id=%s", jobId)
            LOG.info("standalone driver waiting for STARTED job_id=%s", jobId)
            await self._async_waitForJobStatus(
                flowServerStub=runtime.flowServerStub,
                jobId=jobId,
                expectedStatus=flow_server_pb2.JOB_STATUS_STARTED,
            )
            LOG.info("standalone driver job reached STARTED job_id=%s", jobId)
            if mode == "sync":
                LOG.info("standalone driver creating sync client job_id=%s", jobId)
                syncClient = await OpNetSubstrateSyncClient.async_fromFlowServerAndNodeTarget(
                    appId=self._appId,
                    flowServerTarget=self._buildUnixTarget(runtime.flowServerUdsPath),
                    nodeTarget=runtime.substrateRuntime.bootstrapNodeTarget,
                )
                LOG.info("standalone driver sync client ready job_id=%s", jobId)
            await self._async_maybeSetRunContext(
                runContext=StandaloneGraphRunContext(
                    clusterId=runtime.clusterId,
                    jobId=jobId,
                    sessionMaker=runtime.sessionMaker,
                    flowServerStub=runtime.flowServerStub,
                    opnetManagerClient=runtime.opnetManagerClient,
                )
            )
            if mode == "sync":
                await self._async_runSync(
                    dag=dag,
                    syncClient=syncClient,
                    generatorAndVerifier=self._requireSyncGeneratorAndVerifier(),
                )
            else:
                await self._async_runAsync(
                    flowServerStub=runtime.flowServerStub,
                    jobId=jobId,
                    generatorAndVerifier=self._requireAsyncGeneratorAndVerifier(),
                )
        finally:
            if syncClient is not None:
                with contextlib.suppress(Exception):
                    await syncClient.async_close()
            if jobId:
                await self._async_cancelJobBestEffort(
                    flowServerStub=runtime.flowServerStub,
                    jobId=jobId,
                )
            await self._async_stopRuntime(runtime)

    def _materializeDag(self) -> dag_pb2.Dag:
        graphObject = self._graphObject
        if isinstance(graphObject, dag_pb2.Dag):
            copied = dag_pb2.Dag()
            copied.CopyFrom(graphObject)
            return copied

        graphInstance = graphObject
        if isinstance(graphObject, type):
            if not issubclass(graphObject, Graph):
                raise TypeError("graphObject class must derive from Graph.")
            graphInstance = graphObject()

        if isinstance(graphInstance, Graph):
            return graphInstance.materializeDag()

        materializeMethod = getattr(graphInstance, "materializeDag", None)
        if callable(materializeMethod):
            dag = materializeMethod()
            if isinstance(dag, dag_pb2.Dag):
                return dag
            raise TypeError("graphObject.materializeDag() must return dag_pb2.Dag")

        buildDagMethod = getattr(graphInstance, "buildDag", None)
        if callable(buildDagMethod):
            dag = buildDagMethod()
            if isinstance(dag, dag_pb2.Dag):
                return dag
            raise TypeError("graphObject.buildDag() must return dag_pb2.Dag")

        raise TypeError(
            "graphObject must be dag_pb2.Dag, Graph instance/class, or expose materializeDag/buildDag."
        )

    def _resolveExecutionMode(self, *, dag: dag_pb2.Dag) -> str:
        if isinstance(self._generatorAndVerifier, SyncGeneratorAndVerifier):
            if dag.graph_type != dag_pb2.GraphType.SYNC:
                raise ValueError("SyncGeneratorAndVerifier requires a sync graph.")
            return "sync"
        if isinstance(self._generatorAndVerifier, AsyncGeneratorAndVerifier):
            if dag.graph_type != dag_pb2.GraphType.ASYNC:
                raise ValueError("AsyncGeneratorAndVerifier requires an async graph.")
            return "async"
        raise TypeError("generatorAndVerifier must implement SyncGeneratorAndVerifier or AsyncGeneratorAndVerifier")

    def _requireSyncGeneratorAndVerifier(self) -> SyncGeneratorAndVerifier:
        value = self._generatorAndVerifier
        if not isinstance(value, SyncGeneratorAndVerifier):
            raise TypeError("Sync mode requires SyncGeneratorAndVerifier")
        return value

    def _requireAsyncGeneratorAndVerifier(self) -> AsyncGeneratorAndVerifier:
        value = self._generatorAndVerifier
        if not isinstance(value, AsyncGeneratorAndVerifier):
            raise TypeError("Async mode requires AsyncGeneratorAndVerifier")
        return value

    async def _async_maybeSetRunContext(self, *, runContext: StandaloneGraphRunContext) -> None:
        setter = getattr(self._generatorAndVerifier, "setRunContext", None)
        if not callable(setter):
            return
        result = setter(runContext)
        if asyncio.iscoroutine(result):
            await result

    async def _async_publishOncePerTestClass(self) -> None:
        publisherKey = f"{type(self._publisher).__module__}.{type(self._publisher).__qualname__}"
        cacheKey = (self._testClassName, publisherKey)
        if cacheKey in self._publishedByClass:
            return
        await self._publisher.publish()
        self._publishedByClass.add(cacheKey)

    async def _async_startRuntime(self, *, dag: dag_pb2.Dag, mode: str) -> _Runtime:
        clusterId = uuid.uuid4()
        engine = create_async_engine(
            self._clusterDialectUrl,
            async_creator=self._clusterAsyncPgConnFactory,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        sessionMaker = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        async with sessionMaker.begin() as session:
            await session.execute(
                insert(TabClusters).values(
                    id=clusterId,
                    name=f"cluster-{clusterId.hex[:8]}",
                )
            )

        # No CAS server. The local backend packages nothing and uploads nothing:
        # the operator is a Docker image and the sidecar is a binary this process
        # already has.

        otlpCollector = OtlpTestLogCollector()
        otlpUdsPath = self._buildUniqueUdsPath(prefix="otlp-logs")
        otlpEndpoint = f"unix:///{otlpUdsPath.lstrip('/')}"
        await otlpCollector.async_start(endpointTarget=otlpEndpoint)

        # No fluentd collector. The executor streams each container's stdout and
        # stderr into `operator.log` inside its own instance directory.

        collectorStopEvent = asyncio.Event()
        collectorDumpTasks: tuple[asyncio.Task[None], ...] = (
            asyncio.create_task(
                self._async_periodicDumpCollector(
                    stopEvent=collectorStopEvent,
                    collector=otlpCollector,
                    label="standalone-graph-otlp",
                ),
                name="standalone-graph-otlp-dump",
            ),
        )

        substrateRuntime = await self._async_startSubstrateRuntime(otlpEndpoint=otlpEndpoint)
        substrateConfig = SubstrateConfig(
            groupId=_BRAFT_GROUP_ID,
            managerTarget=substrateRuntime.bootstrapManagerTarget,
            nodeTarget=substrateRuntime.bootstrapNodeTarget,
            pendingAckMaxDurationMillis=self._pendingAckMaxDurationMillis,
            managerTargets=substrateRuntime.managerTargets,
            nodeTargets=substrateRuntime.nodeTargets,
        )
        opnetControllerCollection = OpNetControllerCollection(
            cluster_id=clusterId,
            usecase="OPERATORS",
            substrateConfig=substrateConfig,
            node_session_maker=sessionMaker,
            heartbeat_batching_interval_s=0.01,
        )
        opnetManagerService = OpNetManagerService(
            controller_collection=opnetControllerCollection,
            controller_session_maker=sessionMaker,
        )
        opnetControllerService = OpNetControllerService(
            controller_collection=opnetControllerCollection,
            link_collection=opnetControllerCollection.getLinkCollection(),
            node_session_maker=sessionMaker,
            manager_service=opnetManagerService,
        )

        # Two sockets, as `opnet_server_substrate_main` serves two ports: the
        # controller's, which the sidecars are given (world-writable so a
        # container can dial it), and the manager's, which only Flow Server in
        # this process dials and no sidecar is given (substrate design §16).
        opnetUdsPath = self._buildUniqueUdsPath(prefix="opnet-controller")
        opnetServer = Server([opnetControllerService])
        await NetTarget.parseTarget(opnetUdsPath).withUdsMode(0o666).async_bindGrpclibServer(opnetServer)
        opnetManagerUdsPath = self._buildUniqueUdsPath(prefix="opnet-manager")
        opnetManagerServer = Server([opnetManagerService])
        await NetTarget.parseTarget(opnetManagerUdsPath).withUdsMode(0o600).async_bindGrpclibServer(
            opnetManagerServer
        )
        opnetChannel = Channel(path=opnetManagerUdsPath)
        opnetManagerClient = opnet_controller_grpc.OpNetManagerServiceStub(opnetChannel)

        executorController = LocalExecutorController(
            sidecarBinaryPath=self._resolveSidecarBinaryPath(),
            api=self._dockerApi,
            config=LocalExecutorConfig(
                instanceRoot=self._localInstanceRoot or _DEFAULT_LOCAL_INSTANCE_ROOT,
                # Switched on here, deliberately, and nowhere else.
                #
                # The executor's default is off, because a Pod provides no
                # `host.docker.internal` and an operator that resolves it would
                # work locally and fail on a cluster. This harness runs *test
                # fixtures*, and a fixture that legitimately needs to report back
                # to the process that launched it -- the even-odd async evaluator
                # sends its verdicts to a collector on the host -- has no other
                # route to it. Nothing about the operator contract depends on
                # this: the socket path, the argv, and the environment are
                # identical either way.
                hostGatewayAlias=True,
            ),
        )
        executorService = ExecutorControlService(
            executorController,
            session_maker=sessionMaker,
        )
        executorUdsPath = self._buildUniqueUdsPath(prefix="executor-control")
        executorServer = Server([executorService])
        await NetTarget.parseTarget(executorUdsPath).withUdsMode(0o666).async_bindGrpclibServer(executorServer)
        executorChannel = Channel(path=executorUdsPath)
        executorControlClient = executor_control_service_grpc.ExecutorControlServiceStub(executorChannel)

        flowServerFactory = self._flowServerFactory or self._buildDefaultFlowServer
        flowServer = flowServerFactory(
            FlowServerFactoryContext(
                sessionMaker=sessionMaker,
                clusterId=clusterId,
                opnetManagerClient=opnetManagerClient,
                executorControlClient=executorControlClient,
                opnetControllerTarget=self._buildUnixTarget(opnetUdsPath),
                sidecarBraftNodeControlTarget=",".join(substrateRuntime.nodeTargets),
                sidecarBraftDataPlaneTarget=",".join(substrateRuntime.nodeTargets),
                sidecarBraftControlTarget=self._buildUnixTarget(opnetUdsPath),
                launchSettings=_LOCAL_LAUNCH_SETTINGS,
                enableCreateLoop=self._enableCreateLoop,
                operatorDeliveryLeaseMs=self._pendingAckMaxDurationMillis,
            )
        )

        flowServerUdsPath = self._buildUniqueUdsPath(prefix="flow-server")
        flowServerServer = Server([flowServer])
        await NetTarget.parseTarget(flowServerUdsPath).withUdsMode(0o666).async_bindGrpclibServer(flowServerServer)
        flowServerChannel = Channel(path=flowServerUdsPath)
        flowServerStub = flow_server_grpc.FlowServerStub(flowServerChannel)

        return _Runtime(
            clusterId=clusterId,
            engine=engine,
            sessionMaker=sessionMaker,
            substrateRuntime=substrateRuntime,
            opnetControllerCollection=opnetControllerCollection,
            opnetServer=opnetServer,
            opnetUdsPath=opnetUdsPath,
            opnetManagerServer=opnetManagerServer,
            opnetManagerUdsPath=opnetManagerUdsPath,
            opnetChannel=opnetChannel,
            opnetManagerClient=opnetManagerClient,
            executorController=executorController,
            executorService=executorService,
            executorServer=executorServer,
            executorUdsPath=executorUdsPath,
            executorChannel=executorChannel,
            otlpCollector=otlpCollector,
            collectorStopEvent=collectorStopEvent,
            collectorDumpTasks=collectorDumpTasks,
            otlpUdsPath=otlpUdsPath,
            otlpEndpoint=otlpEndpoint,
            flowServer=flowServer,
            flowServerServer=flowServerServer,
            flowServerUdsPath=flowServerUdsPath,
            flowServerChannel=flowServerChannel,
            flowServerStub=flowServerStub,
            syncClient=None,
        )

    def _buildDefaultFlowServer(self, context: FlowServerFactoryContext) -> FlowServerService:
        return FlowServerService(
            session_maker=context.sessionMaker,
            cluster_id=context.clusterId,
            opnet_manager_client=context.opnetManagerClient,
            executor_control_client=context.executorControlClient,
            enableCreateLoop=context.enableCreateLoop,
            opnetControllerTarget=context.opnetControllerTarget,
            sidecarBraftNodeControlTarget=context.sidecarBraftNodeControlTarget,
            sidecarBraftDataPlaneTarget=context.sidecarBraftDataPlaneTarget,
            sidecarBraftControlTarget=context.sidecarBraftControlTarget,
            launchSettings=context.launchSettings,
            operatorDeliveryLeaseMs=context.operatorDeliveryLeaseMs,
        )

    async def _async_runSync(
        self,
        *,
        dag: dag_pb2.Dag,
        syncClient: OpNetSubstrateSyncClient | None,
        generatorAndVerifier: SyncGeneratorAndVerifier,
    ) -> None:
        if syncClient is None:
            raise RuntimeError("Substrate sync client is required for sync execution.")
        responseTypeUrl = self._resolveSyncResponseTypeUrl(dag=dag)
        while True:
            requestAny = await generatorAndVerifier.generate()
            if requestAny is None:
                LOG.info("standalone driver sync generation complete")
                return
            if not requestAny.type_url.strip():
                raise RuntimeError("Sync generate() returned Any without type_url")
            LOG.info("standalone driver sync call begin payload_type=%s", requestAny.type_url)
            responsePayload = await syncClient.async_call(
                payload=requestAny.value,
                payloadTypeUrl=requestAny.type_url,
                payloadSerializationFormat=int(
                    opnet_types_pb2.OpNetPayloadType.SerializationFormat.PROTO
                ),
                deadlineTsUnixMs=int(time.time() * 1000) + _DEFAULT_SYNC_CALL_TIMEOUT_MS,
                timeoutMs=_DEFAULT_SYNC_CALL_TIMEOUT_MS,
            )
            LOG.info("standalone driver sync call returned payload_type=%s", responseTypeUrl)
            responseAny = any_pb2.Any(type_url=responseTypeUrl, value=responsePayload)
            verified = await generatorAndVerifier.verify(responseAny)
            if not verified:
                raise AssertionError("Sync verification failed")

    async def _async_runAsync(
        self,
        *,
        flowServerStub: flow_server_grpc.FlowServerStub,
        jobId: str,
        generatorAndVerifier: AsyncGeneratorAndVerifier,
    ) -> None:
        verifierLoop = _VerifierLoopThread()
        verifierLoop.start()
        try:
            await verifierLoop.async_runCoroutine(generatorAndVerifier.startVerifier())
            while True:
                messageAny = await generatorAndVerifier.generate()
                if messageAny is None:
                    break
                if not messageAny.type_url.strip():
                    raise RuntimeError("Async generate() returned Any without type_url")
                injectResponse = await flowServerStub.InjectMessage(
                    flow_server_pb2.InjectMessageRequest(
                        job_id=jobId,
                        message=opnet_types_pb2.OpNetMessage(
                            message_context=opnet_types_pb2.MessageContext(trace_id=str(uuid.uuid4())),
                            payload_type=opnet_types_pb2.OpNetPayloadType(
                                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                                type_url=messageAny.type_url,
                            ),
                            payload=messageAny.value,
                        ),
                    )
                )
                if not injectResponse.accepted:
                    raise RuntimeError(f"InjectMessage rejected: {injectResponse.details}")
            verified = await verifierLoop.async_runCoroutine(generatorAndVerifier.getVerificationResult())
            if not verified:
                raise AssertionError("Async verification failed")
        finally:
            verifierLoop.close()

    async def _async_waitForJobStatus(
        self,
        *,
        flowServerStub: flow_server_grpc.FlowServerStub,
        jobId: str,
        expectedStatus: int,
        timeoutSeconds: float | None = None,
    ) -> flow_server_pb2.GetJobStatusResponse:
        timeout = self._statusTimeoutSeconds if timeoutSeconds is None else max(float(timeoutSeconds), 0.1)
        deadline = asyncio.get_running_loop().time() + timeout
        lastResponse: flow_server_pb2.GetJobStatusResponse | None = None
        while asyncio.get_running_loop().time() < deadline:
            response = await flowServerStub.GetJobStatus(flow_server_pb2.GetJobStatusRequest(job_id=jobId))
            lastResponse = response
            if response.status == expectedStatus:
                return response
            await asyncio.sleep(self._statusPollSeconds)
        raise TimeoutError(
            f"job_id={jobId} did not reach expected status={expectedStatus}; "
            f"last_status={(lastResponse.status if lastResponse else 'none')}"
        )

    async def _async_cancelJobBestEffort(self, *, flowServerStub: flow_server_grpc.FlowServerStub, jobId: str) -> None:
        """Cancel the job on the way out, and say so in the log when it fails.

        Best-effort by contract: this runs from `async_run`'s `finally`, so it
        must never raise for a cancel that did not work -- doing so would mask
        the test's own failure. It is not, however, allowed to fail silently.
        `CancelJob` -> `Destroy` is the only trigger for local-executor container
        teardown on the happy path, so every giving-up path here leaves operator
        containers and sidecars behind for the crash-reclaim net to find. Each
        outcome gets its own `outcome=` token so a run can be grepped for which
        one happened.

        `asyncio.CancelledError` still propagates: cleanup that swallows the
        cancellation of its own task hangs the caller.
        """
        try:
            await flowServerStub.CancelJob(
                flow_server_pb2.CancelJobRequest(
                    job_id=jobId,
                    reason="StandaloneGraphTestDriver cleanup",
                )
            )
        except GRPCError as exc:
            message = (exc.message or "").strip()
            if (
                exc.status == Status.FAILED_PRECONDITION
                and "Cannot cancel terminal job with status=" in message
            ):
                # Benign, and the common case for a test that ran to completion:
                # the job is already terminal, so the server has torn it down
                # without being asked.
                LOG.info(
                    "standalone driver cancel outcome=already_terminal job_id=%s detail=%s",
                    jobId,
                    message,
                )
                return
            LOG.warning(
                "standalone driver cancel outcome=rejected job_id=%s status=%s detail=%s",
                jobId,
                exc.status,
                message,
            )
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.warning(
                "standalone driver cancel outcome=call_failed job_id=%s",
                jobId,
                exc_info=True,
            )
            return
        try:
            await self._async_waitForJobStatus(
                flowServerStub=flowServerStub,
                jobId=jobId,
                expectedStatus=flow_server_pb2.JOB_STATUS_CANCELLED,
                timeoutSeconds=_CANCEL_WAIT_TIMEOUT_SECONDS,
            )
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            LOG.error(
                "standalone driver cancel outcome=wait_timed_out job_id=%s: job did not reach "
                "CANCELLED within %.1fs, so Destroy may not have run and operator containers "
                "may be leaked",
                jobId,
                _CANCEL_WAIT_TIMEOUT_SECONDS,
            )
            return
        except Exception:
            LOG.warning(
                "standalone driver cancel outcome=wait_failed job_id=%s",
                jobId,
                exc_info=True,
            )
            return
        LOG.info("standalone driver cancel outcome=confirmed job_id=%s", jobId)

    async def _async_stopRuntime(self, runtime: _Runtime) -> None:
        if runtime.syncClient is not None:
            with contextlib.suppress(Exception):
                await runtime.syncClient.async_close()

        runtime.flowServerChannel.close()
        runtime.flowServerServer.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(runtime.flowServerServer.wait_closed(), timeout=5.0)
        self._unlinkBestEffort(runtime.flowServerUdsPath)

        with contextlib.suppress(Exception):
            await runtime.flowServer.async_close()

        with contextlib.suppress(Exception):
            await runtime.executorService.async_close()

        runtime.executorChannel.close()
        runtime.executorServer.close()
        with contextlib.suppress(Exception):
            await runtime.executorServer.wait_closed()
        self._unlinkBestEffort(runtime.executorUdsPath)

        with contextlib.suppress(Exception):
            await runtime.executorController.async_close()

        runtime.opnetChannel.close()
        runtime.opnetServer.close()
        runtime.opnetManagerServer.close()
        with contextlib.suppress(Exception):
            await runtime.opnetServer.wait_closed()
        with contextlib.suppress(Exception):
            await runtime.opnetManagerServer.wait_closed()

        with contextlib.suppress(Exception):
            await runtime.opnetControllerCollection.async_close()

        with contextlib.suppress(Exception):
            await self._async_stopSubstrateRuntime(runtime.substrateRuntime)

        runtime.collectorStopEvent.set()
        for dumpTask in runtime.collectorDumpTasks:
            dumpTask.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await dumpTask

        with contextlib.suppress(Exception):
            await runtime.otlpCollector.async_dumpAndClearCapturedLogsToStdout(label="teardown-final")
        with contextlib.suppress(Exception):
            await runtime.otlpCollector.async_stop()

        self._unlinkBestEffort(runtime.opnetUdsPath)
        self._unlinkBestEffort(runtime.opnetManagerUdsPath)
        self._unlinkBestEffort(runtime.otlpUdsPath)

        with contextlib.suppress(Exception):
            await runtime.engine.dispose()

    async def _async_startSubstrateRuntime(self, *, otlpEndpoint: str) -> _SubstrateRuntime:
        runfiles = Runfiles.Create()
        replicaCount = _getSubstrateReplicaCountFromEnv()
        binaryPath = self._resolveRunfilePath(
            runfiles=runfiles,
            candidateRunfilesPaths=(
                "_main/lumecode/actgraph/runtime/v1/opnet/braft_opnet/braft_substrate_main",
                "lumecode/actgraph/runtime/v1/opnet/braft_opnet/braft_substrate_main",
                "bazel-bin/lumecode/actgraph/runtime/v1/opnet/braft_opnet/braft_substrate_main",
            ),
        )
        rootDir = tempfile.mkdtemp(prefix="standalone-braft-substrate-")
        with contextlib.suppress(Exception):
            os.chmod(rootDir, 0o777)
        raftPeers = [f"127.0.0.1:{self._findFreeTcpPort()}" for _ in range(replicaCount)]
        managerTargets: list[str] = []
        nodeTargets: list[str] = []
        redirectGroup3HintTargets: list[str] = []
        replicaSpecs: list[tuple[str, str, str]] = []
        for index in range(replicaCount):
            replicaRoot = os.path.join(rootDir, f"replica-{index}")
            os.makedirs(replicaRoot, exist_ok=True)
            with contextlib.suppress(Exception):
                os.chmod(replicaRoot, 0o777)
            managerUdsPath = os.path.join(replicaRoot, "manager.sock")
            nodeUdsPath = os.path.join(replicaRoot, "node.sock")
            self._unlinkBestEffort(managerUdsPath)
            self._unlinkBestEffort(nodeUdsPath)
            managerTarget = self._buildUnixTarget(managerUdsPath)
            nodeTarget = self._buildUnixTarget(nodeUdsPath)
            redirectGroup3HintTarget = self._buildUnixTarget(
                os.path.join(replicaRoot, "redirect-group-3-hint.sock")
            )
            managerTargets.append(managerTarget)
            nodeTargets.append(nodeTarget)
            redirectGroup3HintTargets.append(redirectGroup3HintTarget)
            replicaSpecs.append((replicaRoot, managerUdsPath, nodeUdsPath))
        raftPeersCsv = ",".join(raftPeers)
        redirectGroup1PeersCsv = ",".join(managerTargets)
        redirectGroup2PeersCsv = ",".join(nodeTargets)
        redirectGroup3PeersCsv = ",".join(nodeTargets)
        redirectGroup1HintsCsv = redirectGroup1PeersCsv
        redirectGroup2HintsCsv = redirectGroup2PeersCsv
        redirectGroup3HintsCsv = ",".join(redirectGroup3HintTargets)
        replicas: list[_SubstrateReplicaRuntime] = []
        for index in range(replicaCount):
            replicaRoot, managerUdsPath, nodeUdsPath = replicaSpecs[index]
            logDir = os.path.join(replicaRoot, "log")
            metaDir = os.path.join(replicaRoot, "raft_meta")
            snapshotDir = os.path.join(replicaRoot, "snapshot")
            os.makedirs(logDir, exist_ok=True)
            os.makedirs(metaDir, exist_ok=True)
            os.makedirs(snapshotDir, exist_ok=True)
            with contextlib.suppress(Exception):
                os.chmod(logDir, 0o777)
            with contextlib.suppress(Exception):
                os.chmod(metaDir, 0o777)
            with contextlib.suppress(Exception):
                os.chmod(snapshotDir, 0o777)
            nodeId = f"30000000-0000-4000-8000-00000000000{index + 1}"
            args = [
                binaryPath,
                f"--opnet_substrate_replica_count={replicaCount}",
                f"--opnet_substrate_node_id={nodeId}",
                f"--opnet_substrate_raft_peers={raftPeersCsv}",
                f"--opnet_substrate_manager_target={managerTargets[index]}",
                f"--opnet_substrate_node_target={nodeTargets[index]}",
                f"--opnet_substrate_redirect_group_1_peers={redirectGroup1PeersCsv}",
                f"--opnet_substrate_redirect_group_2_peers={redirectGroup2PeersCsv}",
                f"--opnet_substrate_redirect_group_3_peers={redirectGroup3PeersCsv}",
                f"--opnet_substrate_redirect_group_1_hints={redirectGroup1HintsCsv}",
                f"--opnet_substrate_redirect_group_2_hints={redirectGroup2HintsCsv}",
                f"--opnet_substrate_redirect_group_3_hints={redirectGroup3HintsCsv}",
                f"--braft_opnet_substrate_raft_group_id={_BRAFT_GROUP_ID}",
                f"--braft_opnet_substrate_raft_peer_id={raftPeers[index]}",
                f"--braft_opnet_substrate_raft_listen_address={raftPeers[index]}",
                f"--braft_opnet_substrate_raft_log_uri=local://{logDir}",
                f"--braft_opnet_substrate_raft_meta_uri=local://{metaDir}",
                f"--braft_opnet_substrate_raft_snapshot_uri=local://{snapshotDir}",
            ]
            args.extend(self._substrateArgs)
            env = os.environ.copy()
            env["LUMESOF_LOG_LEVEL"] = "INFO"
            env["LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT"] = otlpEndpoint
            env["OTEL_EXPORTER_OTLP_ENDPOINT"] = otlpEndpoint
            process = subprocess.Popen(
                args,
                env=env,
            )
            replicas.append(
                _SubstrateReplicaRuntime(
                    process=process,
                    nodeId=nodeId,
                    raftPeer=raftPeers[index],
                    managerTarget=managerTargets[index],
                    nodeTarget=nodeTargets[index],
                    managerUdsPath=managerUdsPath,
                    nodeUdsPath=nodeUdsPath,
                    rootDir=replicaRoot,
                )
            )
        runtime = _SubstrateRuntime(
            rootDir=rootDir,
            raftPeers=tuple(raftPeers),
            managerTargets=tuple(managerTargets),
            nodeTargets=tuple(nodeTargets),
            replicas=tuple(replicas),
        )
        try:
            await self._async_waitForSubstrateReady(runtime)
        except Exception:
            await self._async_stopSubstrateRuntime(runtime)
            raise
        return runtime

    async def _async_waitForSubstrateReady(self, runtime: _SubstrateRuntime) -> None:
        deadline = asyncio.get_running_loop().time() + 45.0
        while asyncio.get_running_loop().time() < deadline:
            for replica in runtime.replicas:
                exitCode = replica.process.poll()
                if exitCode is not None:
                    raise RuntimeError(
                        f"Substrate replica exited early node_id={replica.nodeId} exit_code={exitCode}"
                    )
            ready = True
            for replica in runtime.replicas:
                if not os.path.exists(replica.managerUdsPath) or not os.path.exists(replica.nodeUdsPath):
                    ready = False
                    break
                with contextlib.suppress(Exception):
                    os.chmod(replica.managerUdsPath, 0o666)
                with contextlib.suppress(Exception):
                    os.chmod(replica.nodeUdsPath, 0o666)
            if not ready:
                await asyncio.sleep(0.1)
                continue
            for managerTarget in runtime.managerTargets:
                managerChannel = _channelFromTarget(managerTarget)
                managerStub = opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(managerChannel)
                try:
                    startupJobId = str(uuid.uuid4())
                    request = opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                        job_id=startupJobId,
                        reachable_address=managerTarget,
                    )
                    response = await managerStub.CreateJobId(request)
                    outcomeCase = response.WhichOneof("outcome")
                    if outcomeCase == "redirect":
                        continue
                    if outcomeCase != "result":
                        continue
                    resultCode = response.result.code
                    if resultCode == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
                        with contextlib.suppress(Exception):
                                await managerStub.DeleteJobId(
                                opnet_substrate_pb2.OpNetSubstrateDeleteJobIdRequest(
                                    job_id=startupJobId,
                                    reachable_address=managerTarget,
                                )
                            )
                        managerChannel.close()
                        return
                except GRPCError as exc:
                    if exc.status not in (Status.UNAVAILABLE, Status.FAILED_PRECONDITION, Status.UNKNOWN):
                        managerChannel.close()
                        raise
                except Exception:
                    managerChannel.close()
                    raise
                managerChannel.close()
            await asyncio.sleep(0.2)
        raise RuntimeError("Timed out waiting for substrate readiness")

    async def _async_stopSubstrateRuntime(self, runtime: _SubstrateRuntime) -> None:
        for replica in runtime.replicas:
            if replica.process.poll() is None:
                with contextlib.suppress(Exception):
                    replica.process.terminate()
        for replica in runtime.replicas:
            if replica.process.poll() is None:
                try:
                    replica.process.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    with contextlib.suppress(Exception):
                        replica.process.kill()
                    with contextlib.suppress(Exception):
                        replica.process.wait(timeout=5.0)
        with contextlib.suppress(Exception):
            shutil.rmtree(runtime.rootDir, ignore_errors=True)

    async def _async_periodicDumpCollector(
        self,
        *,
        stopEvent: asyncio.Event,
        collector,
        label: str,
    ) -> None:
        while not stopEvent.is_set():
            try:
                await asyncio.wait_for(stopEvent.wait(), timeout=_DEFAULT_COLLECTOR_DUMP_SECONDS)
                return
            except asyncio.TimeoutError:
                pass
            try:
                await collector.async_dumpAndClearCapturedLogsToStdout(label=label)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception(
                    "StandaloneGraphTestDriver collector dump failed label=%s",
                    label,
                )

    @staticmethod
    def _resolveSyncResponseTypeUrl(*, dag: dag_pb2.Dag) -> str:
        for link in dag.links:
            if link.link_type != dag_pb2.Link.SYNC_RETRIEVER:
                continue
            payloadTypeUrl = link.payload_type.type_url.strip()
            if not payloadTypeUrl:
                raise ValueError("SYNC_RETRIEVER link payload type_url must be set")
            return StandaloneGraphTestDriver._canonicalizeAnyTypeUrl(payloadTypeUrl)
        raise ValueError("Sync graph must define a SYNC_RETRIEVER link.")

    @staticmethod
    def _canonicalizeAnyTypeUrl(typeUrl: str) -> str:
        normalized = typeUrl.strip()
        if not normalized:
            raise ValueError("type_url must be non-empty")
        if "/" in normalized:
            return normalized
        return f"{_CANONICAL_ANY_TYPE_PREFIX}{normalized}"

    @staticmethod
    def _buildUniqueUdsPath(*, prefix: str) -> str:
        path = os.path.join(tempfile.gettempdir(), f"{prefix}-{uuid.uuid4().hex}.sock")
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)
        return path

    @staticmethod
    def _unlinkBestEffort(path: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)

    @staticmethod
    def _findFreeTcpPort() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    @staticmethod
    def _buildUnixTarget(socketPath: str) -> str:
        return f"unix:///{socketPath}"

    def _resolveSidecarBinaryPath(self) -> str:
        """The `sidecar_main` binary this run launches as a subprocess.

        Resolved once, here, so a test whose `data` is missing the binary fails
        while the harness is starting -- naming the Bazel label -- rather than
        inside the first Launch as a bare `FileNotFoundError` from `Popen`.
        """
        if self._sidecarBinaryPath:
            return self._sidecarBinaryPath
        return self._resolveRunfilePath(
            runfiles=Runfiles.Create(),
            candidateRunfilesPaths=_SIDECAR_MAIN_RUNFILES_PATHS,
            bazelLabel=SIDECAR_BAZEL_LABEL,
        )

    @staticmethod
    def _resolveRunfilePath(
        *,
        runfiles,
        candidateRunfilesPaths: Sequence[str],
        bazelLabel: str = "",
    ) -> str:
        """Resolve a binary from runfiles, naming the label when it is absent.

        `bazelLabel` is what makes the failure actionable. The binary is absent
        precisely when a test forgot it in `data`, and a list of runfiles paths
        that were checked does not tell the reader what to add. The downstream
        validator names the label, but it is never reached in this case: nothing
        resolved, so there is no path to hand it.
        """
        candidates: list[str] = []
        for runfilePath in candidateRunfilesPaths:
            if runfiles is not None:
                resolved = runfiles.Rlocation(runfilePath) or ""
                if resolved:
                    candidates.append(resolved)
            candidates.append(runfilePath)
        for candidate in candidates:
            if os.path.isfile(candidate):
                return candidate
        addToData = (
            f' Add "{bazelLabel}" to the test target\'s `data`.' if bazelLabel else ""
        )
        raise RuntimeError(f"runfile path not found: checked={candidates}.{addToData}")


__all__ = [
    "AsyncGeneratorAndVerifier",
    "BasePublisher",
    "FlowServerFactoryContext",
    "StandaloneGraphRunContext",
    "StandaloneGraphTestDriver",
    "SyncGeneratorAndVerifier",
]
