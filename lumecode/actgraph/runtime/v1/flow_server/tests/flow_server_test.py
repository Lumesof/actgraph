import base64
import asyncio
from collections import defaultdict
import logging
import time
import uuid
import unittest
from datetime import datetime, timedelta
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

import os
import tempfile
from contextlib import contextmanager

import asyncpg
from google.protobuf import timestamp_pb2
from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.server import Server
from sqlalchemy import delete, func, insert, inspect, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.flow.db_orm_models import (
    TabClusters,
    TabControllers,
    TabDagLinkEgressEndpoints,
    TabDagLinkGroups,
    TabDagLinkGroupSublinks,
    TabDagLinks,
    TabDagScatterGatherGroupBindings,
    TabDagOperators,
    TabExecutors,
    TabFlowJobs,
    TabNodeHeartbeats,
    TabNodeLatestHeartbeats,
    TabLinks,
    TabNodes,
    TabPorts,
    TabOperatorInstances,
    t_join_port_link_bindings,
)
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_pb2, flow_server as flow_server_module
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_pb2, opnet_types_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.base.python.net.retry_until_ready import RetryUntilReady, RetryUntilReadyConfig
from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import (
    FlowServerClient,
    FlowServerClientRpcError,
)
from lumecode.actgraph.runtime.v1.flow_server.security_controller_client import (
    Admission,
)
from lumecode.actgraph.runtime.v1.flow_server import kubernetes_launch as flow_kubernetes_launch
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server import (
    ClusterConfigService,
)
from lumecode.actgraph.runtime.v1.config_query_server.snapshot import (
    ConfigKeyMetadata,
    ConfigKeyRecord,
    ConfigSnapshot,
)
from lumecode.actgraph.runtime.v1.executor.executor_control_service import ExecutorControlService
from lumecode.actgraph.runtime.v1.executor import (
    executor_control_service_grpc,
    executor_control_service_pb2,
)
from lumecode.actgraph.runtime.v1.executor.controller import ExecutorController
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.executor import Executor
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    DestroyOutcome as LocalDestroyOutcome,
    LaunchOutcome as LocalLaunchOutcome,
)
from lumecode.actgraph.runtime.v1.executor.local.local_workload_status import (
    LocalWorkloadStatus,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_grpc
from lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate import OpNetLinkCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import OpNetNodeCollection
from lumecode.actgraph.runtime.v1.opnet import opnet_server_substrate as opnet_server_module
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import OpNetManagerService
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig
from lumecode.base.python.net.target_parser import NetTarget

logger = logging.getLogger(__name__)
_TEST_CI: InmemoryDevClusterFlowDb | None = None
_RetryableSerializationError = type(
    "TransactionRetryWithProtoRefreshError",
    (Exception,),
    {"sqlstate": "40001"},
)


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

    async def async_recvMessage(self):
        if self._received:
            return None
        self._received = True
        return self._request

    async def async_sendMessage(self, response):
        self.response = response


class _ReAdmittingSecurityControllerClient:
    """Admits every submission under one token id and records releases.

    This is what the Security Controller answers once it has forgotten a burnt
    `jti`: the same token is admitted again. The real client and service are
    covered in `job_admission_integration_test.py`.
    """

    def __init__(self, capability_token_id: uuid.UUID) -> None:
        self.capability_token_id = capability_token_id
        self.releasedTokenIds: list[uuid.UUID] = []

    async def async_admitJob(self, *, service_principals, capability_token):
        return Admission(capability_token_id=self.capability_token_id, identities=())

    async def async_releaseJob(self, *, capability_token_id: uuid.UUID) -> None:
        self.releasedTokenIds.append(capability_token_id)

    async def async_close(self) -> None:
        return None


class _DelegatingExecutorControlClient:
    def __init__(self, real_client) -> None:
        self._real_client = real_client

    def __getattr__(self, name: str):
        return getattr(self._real_client, name)


class _ParallelCreateTrackingExecutorClient(_DelegatingExecutorControlClient):
    def __init__(
        self,
        real_client,
        *,
        createDelaySeconds: float = 0.0,
        failingExecutorNames: set[str] | None = None,
    ) -> None:
        super().__init__(real_client)
        self._createDelaySeconds = createDelaySeconds
        self._failingExecutorNames = set(failingExecutorNames or ())
        self.createRequests: list[executor_control_service_pb2.CreateRequest] = []
        self.activeCreates = 0
        self.maxActiveCreates = 0

    async def Create(self, request):
        recorded = executor_control_service_pb2.CreateRequest()
        recorded.CopyFrom(request)
        self.createRequests.append(recorded)
        self.activeCreates += 1
        self.maxActiveCreates = max(self.maxActiveCreates, self.activeCreates)
        try:
            if self._createDelaySeconds > 0.0:
                await asyncio.sleep(self._createDelaySeconds)
            if request.executor_name in self._failingExecutorNames:
                raise RuntimeError(f"simulated executor create failure for {request.executor_name}")
            return await self._real_client.Create(request)
        finally:
            self.activeCreates -= 1


class _KubernetesExecutorControlClient:
    """A Kubernetes-backed Executor Control client for Flow Server tests.

    Create and Destroy delegate to the real in-process service, so executor rows
    are really persisted and a Destroy really addresses one. Only the RPCs whose
    answers depend on the backend are answered here, and each returns a real
    protobuf the production client would return:

    * `Launch` records the request and returns a caller-chosen `LaunchStatus`,
      so a spec conflict is expressible;
    * `GetStatus` returns a caller-chosen response including the workload detail,
      so pending scheduling, an image-pull failure, a restart loop, and a
      terminal container failure are all expressible;
    * `Destroy` records the executor id and returns a caller-chosen outcome, so a
      teardown timeout, an already-absent executor, and an incomplete teardown
      that reports `DESTROY_STATUS_FAILED` without raising are all expressible.
      A Destroy that could only succeed would leave the teardown counters
      untestable, which is the same as untested.

    Nothing here answers an attribute it was not asked for: a missing RPC raises
    AttributeError from the real client rather than silently succeeding.
    """

    def __init__(
        self,
        realClient,
        *,
        launchStatus: int = executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        statusResponses: list[executor_control_service_pb2.GetStatusResponse] | None = None,
        lostLaunchResponses: int = 0,
        destroyError: GRPCError | None = None,
        destroyStatus: int = executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
    ) -> None:
        self._realClient = realClient
        self._launchStatus = launchStatus
        self._statusResponses = list(statusResponses or [])
        self._remainingLostLaunchResponses = int(lostLaunchResponses)
        self._destroyError = destroyError
        self._destroyStatus = destroyStatus
        self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []
        self.destroyedExecutorIds: list[str] = []
        self.statusCalls = 0

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def Create(self, request):
        return await self._realClient.Create(request)

    async def Launch(self, request):
        recorded = executor_control_service_pb2.LaunchRequest()
        recorded.CopyFrom(request)
        self.launchRequests.append(recorded)
        if self._remainingLostLaunchResponses > 0:
            self._remainingLostLaunchResponses -= 1
            # What a Kubernetes API timeout looks like from here: the call may or
            # may not have landed, so the executor answers UNAVAILABLE.
            raise GRPCError(Status.UNAVAILABLE, "kubernetes API timed out")
        return executor_control_service_pb2.LaunchResponse(
            job_id=request.executor_id,
            status=self._launchStatus,
        )

    async def GetStatus(self, request):
        self.statusCalls += 1
        if not self._statusResponses:
            return executor_control_service_pb2.GetStatusResponse(
                executor_type=self._executorType,
                status=executor_control_service_pb2.RUNTIME_STATUS_UNKNOWN,
            )
        index = min(self.statusCalls - 1, len(self._statusResponses) - 1)
        response = executor_control_service_pb2.GetStatusResponse()
        response.CopyFrom(self._statusResponses[index])
        return response

    async def Destroy(self, request):
        self.destroyedExecutorIds.append(request.executor_id)
        if self._destroyError is not None:
            raise self._destroyError
        return executor_control_service_pb2.DestroyResponse(
            status=self._destroyStatus,
        )


def _buildKubernetesWorkloadStatus(
    *,
    runtimeStatus: int,
    phase: str = "",
    reason: str = "",
    schedulingReason: str = "",
    operatorRestarts: int = 0,
    sidecarRestarts: int = 0,
    terminationExitCode: int | None = None,
) -> executor_control_service_pb2.GetStatusResponse:
    response = executor_control_service_pb2.GetStatusResponse(
        executor_type=executor_control_service_pb2.KUBERNETES_EXECUTOR,
        status=runtimeStatus,
    )
    detail = response.workload_detail
    detail.workload_phase = phase
    detail.workload_reason = reason
    detail.scheduling_reason = schedulingReason
    detail.operator_restart_count = operatorRestarts
    detail.sidecar_restart_count = sidecarRestarts
    # The mapper prefers `last_state.terminated` and writes it into
    # `last_termination` on *every* restart, not only on a terminal exit. So any
    # status carrying a restart carries a termination too, and a fixture without
    # one is a shape the caller cannot produce.
    if terminationExitCode is None and max(operatorRestarts, sidecarRestarts) > 0:
        terminationExitCode = 1
    if terminationExitCode is not None:
        detail.last_termination.exit_code = terminationExitCode
        detail.last_termination.reason = "Error"
    return response


#: The control namespace a materialized local cluster exports, and the operator
#: namespace derived from it. They are different, which is the whole point: the
#: OpNet Services live in the first and every operator Pod lives in the second,
#: so a Service name that is not qualified with the first does not resolve.
_KUBERNETES_CONTROL_NAMESPACE = "lumeflow-local"

_KUBERNETES_OPERATOR_NAMESPACE = "lumeflow-local-operators"


def _buildKubernetesConfigSnapshot(
    *,
    sidecarImage: str = "registry.example/braft-opnet-sidecar@sha256:" + "b" * 64,
    runtimeClass: str = "",
    operatorResources: bool = True,
    controlNamespace: str = _KUBERNETES_CONTROL_NAMESPACE,
    sidecarVlogLevel: str = "",
    sidecarReconnectAttemptDeadlineMs: str = "",
    operatorNodeClass: str = "operator",
    identityAntiAffinity: str = "false",
) -> ConfigSnapshot:
    """A real config snapshot carrying the cluster-controlled launch settings.

    A real `ClusterConfigService` is served over it rather than patching the
    config reader, so the test exercises the same GetConfig round trip and the
    same NOT_FOUND handling production does.

    `controlNamespace` defaults to the value a materialized cluster exports.
    Passing `""` models a cluster whose export has not reached this Flow Server,
    which the launch path must treat as retryable rather than terminal. The same
    holds for `operatorNodeClass` and `identityAntiAffinity`, which every
    provider exports (`operator`, and `false` on the local simulation, the
    defaults here).
    """
    values: dict[str, str] = {
        flow_kubernetes_launch.SIDECAR_IMAGE_CONFIG_KEY: sidecarImage,
    }
    if controlNamespace:
        values[flow_kubernetes_launch.CONTROL_NAMESPACE_CONFIG_KEY] = controlNamespace
    if runtimeClass:
        values[flow_kubernetes_launch.RUNTIME_CLASS_CONFIG_KEY] = runtimeClass
    # Optional and off by default, exactly as a materialized cluster leaves it:
    # the key is simply absent unless the cluster opted in.
    if sidecarVlogLevel:
        values[flow_kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY] = sidecarVlogLevel
    # The cluster shape's reconnect attempt deadline, under its literal key.
    if sidecarReconnectAttemptDeadlineMs:
        values["executor.kubernetes.sidecar_reconnect_attempt_deadline_ms"] = (
            sidecarReconnectAttemptDeadlineMs
        )
    # Provider placement: the literal key names, as the cluster manifest builder
    # exports them, so a renamed constant cannot rename both sides at once.
    # Exported by every provider, so absent only when a test passes `""`.
    if operatorNodeClass:
        values["executor.kubernetes.operator_node_class"] = operatorNodeClass
    # Exported by every provider, so absent only when a test passes `""`.
    if identityAntiAffinity:
        values["executor.kubernetes.identity_anti_affinity"] = identityAntiAffinity
    if operatorResources:
        values.update(
            {
                flow_kubernetes_launch.OPERATOR_CPU_REQUEST_CONFIG_KEY: "500m",
                flow_kubernetes_launch.OPERATOR_MEMORY_REQUEST_CONFIG_KEY: "1Gi",
                flow_kubernetes_launch.OPERATOR_CPU_LIMIT_CONFIG_KEY: "2",
                flow_kubernetes_launch.OPERATOR_MEMORY_LIMIT_CONFIG_KEY: "4Gi",
            }
        )
    records = [
        ConfigKeyRecord(
            key=key,
            value=value,
            metadata=ConfigKeyMetadata(
                key=key,
                description="kubernetes operator launch setting",
                owner_component="executor",
                value_type="string",
                visibility="internal",
            ),
        )
        for key, value in sorted(values.items())
    ]
    return ConfigSnapshot.fromRecords(records)


class _RecordingOpNetManagerClient:
    def __init__(self, realClient) -> None:
        self._realClient = realClient
        self.createNodeRequests: list[opnet_controller_pb2.OpNetCreateNodesRequest] = []
        self.deleteNodeRequests: list[opnet_controller_pb2.OpNetDeleteNodesRequest] = []

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def CreateNodes(self, request):
        recorded = opnet_controller_pb2.OpNetCreateNodesRequest()
        recorded.CopyFrom(request)
        self.createNodeRequests.append(recorded)
        return await self._realClient.CreateNodes(request)

    async def DeleteNodes(self, request):
        recorded = opnet_controller_pb2.OpNetDeleteNodesRequest()
        recorded.CopyFrom(request)
        self.deleteNodeRequests.append(recorded)
        return await self._realClient.DeleteNodes(request)


def _buildSubstrateConfig(
    *,
    managerTarget: str,
    nodeTarget: str | None = None,
    pendingAckMaxDurationMillis: int = 60_000,
) -> SubstrateConfig:
    resolvedNodeTarget = nodeTarget if nodeTarget is not None else managerTarget
    return SubstrateConfig(
        groupId="flow-server-test-group",
        managerTarget=managerTarget,
        nodeTarget=resolvedNodeTarget,
        pendingAckMaxDurationMillis=pendingAckMaxDurationMillis,
        managerTargets=(managerTarget,),
        nodeTargets=(resolvedNodeTarget,),
    )


class _CallOrderRecordingOpNetManagerClient:
    """The real OpNet manager stub, recording CreateNodes and RegisterCallLinks in `events`.

    `events` may be shared with an executor client that records its Launch
    calls, so a test can assert the order of all three. GetNodeStatuses
    answers every node RUNNING, as `_stubNodeStatusesRunning` does.
    """

    def __init__(self, realClient, events: list[str]) -> None:
        self._realClient = realClient
        self.events = events
        self.registerCallLinksRequests: list[opnet_controller_pb2.OpNetRegisterCallLinksRequest] = []

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def CreateNodes(self, request):
        self.events.append("CreateNodes")
        return await self._realClient.CreateNodes(request)

    async def RegisterCallLinks(self, request):
        recorded = opnet_controller_pb2.OpNetRegisterCallLinksRequest()
        recorded.CopyFrom(request)
        self.registerCallLinksRequests.append(recorded)
        self.events.append("RegisterCallLinks")
        return await self._realClient.RegisterCallLinks(request)

    async def GetNodeStatuses(self, request):
        return _buildNodeStatusResponse(list(request.node_ids))


class _SeedProbeFlowServer(FlowServerService):
    """The real Flow Server, recording whether each creation seed was kept.

    Read right after the seed returns, before creation reaches its next
    mutation-lease check, so the seed's own job re-check is observed apart
    from the drops a lost lease makes later.
    """

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.keptAfterSeed: list[bool] = []

    async def _async_seedSyncConnectionIds(self, *, job_id, connectionIds) -> None:
        await super()._async_seedSyncConnectionIds(job_id=job_id, connectionIds=connectionIds)
        self.keptAfterSeed.append(job_id in self._syncConnectionIds)


class _FailingCreateExecutorControlClient(_DelegatingExecutorControlClient):
    """The real executor control client, except that `Create` fails."""

    async def Create(self, request):
        raise RuntimeError("test: executor create failed")


class _SyncHandleCountingOpNetManagerClient:
    """The real OpNet manager stub, counting `GetOrCreateSyncScatterGatherHandles`.

    A test may hold those calls until it releases them (each is answered by
    the real manager first and its answer held, as a reply delayed on the
    wire is), or fail the next one with any error.
    GetNodeStatuses answers every node RUNNING, as `_stubNodeStatusesRunning`
    does; every other call goes to the real manager unchanged.
    """

    def __init__(self, realClient) -> None:
        self._realClient = realClient
        self.syncHandleCalls = 0
        self._held: asyncio.Event | None = None
        self._nextFailure: Exception | None = None
        self._stallNext = False
        self._stalledCallsRelease = asyncio.Event()
        self.stalledCallsPending = 0

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    def holdSyncHandleCalls(self) -> None:
        self._held = asyncio.Event()

    def releaseSyncHandleCalls(self) -> None:
        if self._held is not None:
            self._held.set()
        self._held = None

    def failNextSyncHandleCall(self, error: Exception) -> None:
        self._nextFailure = error

    def stallNextSyncHandleCall(self) -> None:
        """The next call never answers, as a manager whose reply is lost:
        it neither reaches the real manager nor returns until
        `releaseStalledSyncHandleCalls` (test cleanup) ends it."""
        self._stallNext = True

    def releaseStalledSyncHandleCalls(self) -> None:
        self._stalledCallsRelease.set()

    async def async_waitForSyncHandleCalls(self, count: int, timeoutSeconds: float = 10.0) -> None:
        deadline = time.monotonic() + timeoutSeconds
        while self.syncHandleCalls < count:
            if time.monotonic() > deadline:
                raise AssertionError(f"expected {count} sync handle calls, saw {self.syncHandleCalls}")
            await asyncio.sleep(0.01)

    async def GetOrCreateSyncScatterGatherHandles(self, request):
        self.syncHandleCalls += 1
        if self._stallNext:
            self._stallNext = False
            self.stalledCallsPending += 1
            try:
                await self._stalledCallsRelease.wait()
            finally:
                self.stalledCallsPending -= 1
            raise GRPCError(Status.UNAVAILABLE, "test: stalled call released")
        if self._nextFailure is not None:
            error, self._nextFailure = self._nextFailure, None
            raise error
        response = await self._realClient.GetOrCreateSyncScatterGatherHandles(request)
        if self._held is not None:
            await self._held.wait()
        return response

    async def GetNodeStatuses(self, request):
        return _buildNodeStatusResponse(list(request.node_ids))


class _FakeSubstrateManagerService(opnet_server_module.opnet_substrate_grpc.OpNetSubstrateManagerServiceBase):
    def __init__(self) -> None:
        self._jobIds: set[str] = set()
        self._nodeIds: set[str] = set()
        # The job each node was created under, for `GetNodeBindToken`.
        self._jobIdByNodeId: dict[str, str] = {}
        self._queueKeys: set[tuple[str, str]] = set()
        self._promiseNamespaceByNodeId: dict[str, tuple[str, str]] = {}
        # Every namespace ever created, (job_id, namespace_id); a namespace
        # outlives the deletion of its nodes, as in the substrate.
        self._promiseNamespaces: set[tuple[str, str]] = set()
        # Promise state design §5, RegisterCallLink: the registered call links
        # by (job_id, call_link), and every request received, in order.
        self.callLinks: dict[tuple[str, str], tuple] = {}
        self.registerCallLinkRequests: list = []

    @staticmethod
    def _buildResult(code: int, message: str = "") -> opnet_server_module.opnet_substrate_pb2.OpNetSubstrateResult:
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateResult(code=code, message=message)

    @staticmethod
    def _queueKey(request) -> tuple[str, str]:
        queueKey = request.queue_key
        return (queueKey.job_id, queueKey.queue_id)

    async def _async_handleUnary(self, stream, handler) -> None:
        request = await stream.recv_message()
        response = handler(request)
        await stream.send_message(response)

    def _handleCreateJobId(self, request):
        jobId = request.job_id
        if jobId in self._jobIds:
            return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse(
                result=self._buildResult(
                    opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS
                )
            )
        self._jobIds.add(jobId)
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        )

    def _handleDeleteJobId(self, request):
        jobId = request.job_id
        if jobId not in self._jobIds:
            return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDeleteJobIdResponse(
                result=self._buildResult(
                    opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND
                )
            )
        self._jobIds.remove(jobId)
        self._queueKeys = {key for key in self._queueKeys if key[0] != jobId}
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDeleteJobIdResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        )

    def _handleCreateNodeId(self, request):
        nodeId = request.node_id
        if nodeId in self._nodeIds:
            return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateNodeIdResponse(
                result=self._buildResult(
                    opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS
                )
            )
        self._nodeIds.add(nodeId)
        self._jobIdByNodeId[nodeId] = request.job_id
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateNodeIdResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        )

    def _handleDeleteNodeId(self, request):
        nodeId = request.node_id
        if nodeId not in self._nodeIds:
            return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDeleteNodeIdResponse(
                result=self._buildResult(
                    opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND
                )
            )
        self._nodeIds.remove(nodeId)
        self._jobIdByNodeId.pop(nodeId, None)
        self._promiseNamespaceByNodeId.pop(nodeId, None)
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDeleteNodeIdResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        )

    def _handleCreateQueue(self, request):
        queueKey = self._queueKey(request)
        if queueKey in self._queueKeys:
            return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateQueueResponse(
                result=self._buildResult(
                    opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS
                )
            )
        self._queueKeys.add(queueKey)
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateQueueResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        )

    def _handleDeleteQueue(self, request):
        queueKey = self._queueKey(request)
        if queueKey not in self._queueKeys:
            return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDeleteQueueResponse(
                result=self._buildResult(
                    opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND
                )
            )
        self._queueKeys.remove(queueKey)
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDeleteQueueResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        )

    def _handleCreatePromiseNamespace(self, request):
        """Follows the substrate node rules: nodes exist; a node joins one namespace.

        Like this fake's CreateNodeId, it does not check the job: several
        tests insert controllers into the database without a substrate job.
        """
        pb2 = opnet_server_module.opnet_substrate_pb2
        responseType = pb2.OpNetSubstrateCreatePromiseNamespaceResponse
        if not request.node_ids:
            return responseType(
                result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT, "node_ids")
            )
        namespaceKey = (request.job_id, request.namespace_id)
        for nodeId in request.node_ids:
            if nodeId not in self._nodeIds:
                return responseType(result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND, nodeId))
            if self._promiseNamespaceByNodeId.get(nodeId, namespaceKey) != namespaceKey:
                return responseType(
                    result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION, nodeId)
                )
        for nodeId in request.node_ids:
            self._promiseNamespaceByNodeId[nodeId] = namespaceKey
        self._promiseNamespaces.add(namespaceKey)
        return responseType(
            result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
            task_queue_id=str(uuid.uuid5(uuid.UUID(request.job_id), request.namespace_id)),
        )

    def _handleGetPromiseNamespaceForNode(self, request):
        """The namespace a node of the job is bound to; NOT_FOUND for a node in none."""
        pb2 = opnet_server_module.opnet_substrate_pb2
        namespaceKey = self._promiseNamespaceByNodeId.get(request.node_id)
        if namespaceKey is None or namespaceKey[0] != request.job_id:
            return pb2.OpNetSubstrateGetPromiseNamespaceForNodeResponse(
                result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND, request.node_id)
            )
        return pb2.OpNetSubstrateGetPromiseNamespaceForNodeResponse(
            result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
            namespace_id=namespaceKey[1],
            task_queue_id=str(uuid.uuid5(uuid.UUID(namespaceKey[0]), namespaceKey[1])),
        )

    def _handleRegisterCallLink(self, request):
        """Promise state design §5, `RegisterCallLink`, as the state machine applies it.

        The callee and every producer namespace must exist in the job, else
        FAILED_PRECONDITION. Idempotent on (job_id, call_link): a repeat with the
        same fields is OK and changes nothing, one that differs in any field is
        FAILED_PRECONDITION.
        """
        pb2 = opnet_server_module.opnet_substrate_pb2
        responseType = pb2.OpNetSubstrateRegisterCallLinkResponse
        recorded = pb2.OpNetSubstrateRegisterCallLinkRequest()
        recorded.CopyFrom(request)
        self.registerCallLinkRequests.append(recorded)
        if not request.call_link or not request.service_port or not request.producer_namespace_ids:
            return responseType(
                result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT, "call link fields")
            )
        if request.pending_ack_max_duration_millis <= 0:
            return responseType(
                result=self._buildResult(
                    pb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT, "pending_ack_max_duration_millis"
                )
            )
        for namespaceId in [request.callee_namespace_id, *request.producer_namespace_ids]:
            if (request.job_id, namespaceId) not in self._promiseNamespaces:
                return responseType(
                    result=self._buildResult(
                        pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION,
                        f"unknown namespace {namespaceId}",
                    )
                )
        fields = (
            request.callee_namespace_id,
            request.service_port,
            tuple(sorted(request.producer_namespace_ids)),
            request.pending_ack_max_duration_millis,
        )
        key = (request.job_id, request.call_link)
        existing = self.callLinks.get(key)
        if existing is not None and existing != fields:
            return responseType(
                result=self._buildResult(
                    pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION,
                    f"call link {request.call_link} is registered with different fields",
                )
            )
        self.callLinks[key] = fields
        return responseType(result=self._buildResult(pb2.OPNET_SUBSTRATE_RESULT_CODE_OK))

    def _handleIsQueueEmpty(self, request):
        queueKey = self._queueKey(request)
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateIsQueueEmptyResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
            queue_empty=(queueKey not in self._queueKeys),
        )

    def _handleGetQueueStats(self, request):
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateGetQueueStatsResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        )

    async def CreateJobId(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleCreateJobId)

    async def DeleteJobId(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleDeleteJobId)

    async def CreateNodeId(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleCreateNodeId)

    async def DeleteNodeId(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleDeleteNodeId)

    async def CreateQueue(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleCreateQueue)

    async def DeleteQueue(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleDeleteQueue)

    async def CreatePromiseNamespace(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleCreatePromiseNamespace)

    async def GetPromiseNamespaceForNode(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleGetPromiseNamespaceForNode)

    async def IsQueueEmpty(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleIsQueueEmpty)

    async def GetQueueStats(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleGetQueueStats)

    async def CreateScatterer(self, stream) -> None:  # type: ignore[override]
        await stream.recv_message()
        await stream.send_message(
            opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateScattererResponse(
                result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
            )
        )

    async def CreateGatherer(self, stream) -> None:  # type: ignore[override]
        await stream.recv_message()
        await stream.send_message(
            opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateGathererResponse(
                result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
            )
        )

    # The mutation fence RPCs (substrate design §5.3). No test here reaches
    # the substrate's fence, so the fake answers UNIMPLEMENTED.
    async def SetMutationFence(self, stream) -> None:  # type: ignore[override]
        raise GRPCError(Status.UNIMPLEMENTED, "SetMutationFence is not faked")

    async def ClearMutationFence(self, stream) -> None:  # type: ignore[override]
        raise GRPCError(Status.UNIMPLEMENTED, "ClearMutationFence is not faked")

    # Substrate design §15.1. The substrate serves it from plan PR 12 (U1);
    # this fake follows the Promise state design's §5 rules for it.
    async def RegisterCallLink(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleRegisterCallLink)

    # Node bind tokens (substrate design §16) are defined, not served; nothing
    # here calls them.

    def _handleGetNodeBindToken(self, request):
        """The node bind token of a node this fake created under the request's
        job (substrate design §16; NOT_FOUND otherwise), derived deterministically from the job and node ids; the OpNet
        Manager fetches it in CreateNodes and for its own controller-node
        binds. Not the substrate's key schedule, which is the substrate's."""
        if request.node_id not in self._nodeIds or self._jobIdByNodeId.get(request.node_id) != request.job_id:
            return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse(
                result=self._buildResult(
                    opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND
                )
            )
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse(
            result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
            node_bind_token=f"opnb1_fake-{request.job_id}-{request.node_id}",
        )

    async def GetNodeBindToken(self, stream) -> None:  # type: ignore[override]
        await self._async_handleUnary(stream, self._handleGetNodeBindToken)


class _FakeSubstrateNodeService(opnet_server_module.opnet_substrate_grpc.OpNetSubstrateNodeServiceBase):
    def __init__(self) -> None:
        self._producerHandles: dict[tuple[str, str, str], str] = {}
        self._consumerHandles: dict[tuple[str, str, str, int], str] = {}
        self._scattererHandles: dict[tuple[str, str, str], str] = {}
        self._gathererHandles: dict[tuple[str, str, str, int], str] = {}
        self._connectionIds: set[str] = set()

    @staticmethod
    def _buildResult(code: int, message: str = "") -> opnet_server_module.opnet_substrate_pb2.OpNetSubstrateResult:
        return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateResult(code=code, message=message)

    async def AddProducer(self, stream) -> None:  # type: ignore[override]
        request = await stream.recv_message()
        key = (request.node_id, request.link_ref, request.port_name)
        handle = self._producerHandles.get(key)
        if handle is None:
            handle = f"producer:{request.node_id}:{request.port_name}:{len(self._producerHandles)}"
            self._producerHandles[key] = handle
        await stream.send_message(
            opnet_server_module.opnet_substrate_pb2.OpNetSubstrateAddProducerResponse(
                result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
                producer_handle=handle,
            )
        )

    async def AddConsumer(self, stream) -> None:  # type: ignore[override]
        request = await stream.recv_message()
        key = (request.node_id, request.link_ref, request.port_name, request.max_concurrency)
        handle = self._consumerHandles.get(key)
        if handle is None:
            handle = f"consumer:{request.node_id}:{request.port_name}:{len(self._consumerHandles)}"
            self._consumerHandles[key] = handle
        await stream.send_message(
            opnet_server_module.opnet_substrate_pb2.OpNetSubstrateAddConsumerResponse(
                result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
                consumer_handle=handle,
            )
        )

    async def AddScatterer(self, stream) -> None:  # type: ignore[override]
        request = await stream.recv_message()
        key = (request.node_id, request.scatterer_link_ref, request.port_name)
        handle = self._scattererHandles.get(key)
        if handle is None:
            handle = f"scatterer:{request.node_id}:{request.port_name}:{len(self._scattererHandles)}"
            self._scattererHandles[key] = handle
        await stream.send_message(
            opnet_server_module.opnet_substrate_pb2.OpNetSubstrateAddScattererResponse(
                result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
                connection_id=handle,
            )
        )

    async def AddGatherer(self, stream) -> None:  # type: ignore[override]
        request = await stream.recv_message()
        key = (
            request.node_id,
            request.gatherer_link_ref,
            request.port_name,
            request.max_concurrency,
        )
        handle = self._gathererHandles.get(key)
        if handle is None:
            handle = f"gatherer:{request.node_id}:{request.port_name}:{len(self._gathererHandles)}"
            self._gathererHandles[key] = handle
        await stream.send_message(
            opnet_server_module.opnet_substrate_pb2.OpNetSubstrateAddGathererResponse(
                result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
                consumer_handle=handle,
            )
        )

    async def DeleteConnection(self, stream) -> None:  # type: ignore[override]
        request = await stream.recv_message()
        self._connectionIds.discard(request.connection_id)
        await stream.send_message(
            opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDeleteConnectionResponse(
                result=self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
            )
        )

    # Substrate design §17: the sidecar attaches KV stores; Flow Server never
    # does, so the fake answers UNIMPLEMENTED.
    async def AttachKv(self, stream) -> None:  # type: ignore[override]
        raise GRPCError(Status.UNIMPLEMENTED, "AttachKv is not faked")

    # The replica checkpoint RPCs (substrate design §5.3). No test here
    # checkpoints the substrate, so the fake answers UNIMPLEMENTED.
    async def CheckpointReplica(self, stream) -> None:  # type: ignore[override]
        raise GRPCError(Status.UNIMPLEMENTED, "CheckpointReplica is not faked")

    async def GetReplicaStatus(self, stream) -> None:  # type: ignore[override]
        raise GRPCError(Status.UNIMPLEMENTED, "GetReplicaStatus is not faked")

    async def DataPlaneStream(self, stream) -> None:  # type: ignore[override]
        while True:
            request = await stream.recv_message()
            if request is None:
                break
            response = opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                request_id=request.request_id
            )
            operation = request.WhichOneof("operation")
            if operation == "hello":
                response.hello.CopyFrom(opnet_server_module.opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloResponse())
            elif operation == "dequeue":
                response.result.CopyFrom(
                    self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND)
                )
            else:
                response.result.CopyFrom(
                    self._buildResult(opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
                )
            await stream.send_message(response)


@contextmanager
def _captureFlowServerLogs(level: int = logging.DEBUG):
    flowLogger = logging.getLogger("lumecode.actgraph.runtime.v1.flow_server.flow_server")
    handler = _CaptureHandler()
    originalLevel = flowLogger.level
    flowLogger.addHandler(handler)
    flowLogger.setLevel(level)
    try:
        yield handler
    finally:
        flowLogger.removeHandler(handler)
        flowLogger.setLevel(originalLevel)


def _buildNodeStatusResponse(
    node_ids: list[str],
    *,
    default_status: int = opnet_types_pb2.RUNNING,
    status_by_node: dict[str, int] | None = None,
    has_heartbeat: bool = True,
    has_heartbeat_by_node: dict[str, bool] | None = None,
    message_by_node: dict[str, str] | None = None,
    detail_message_by_node: dict[str, str] | None = None,
    heartbeat_age_ms_by_node: dict[str, int] | None = None,
    status_source_by_node: dict[str, int] | None = None,
) -> opnet_controller_pb2.OpNetGetNodeStatusesResponse:
    response = opnet_controller_pb2.OpNetGetNodeStatusesResponse()
    resolved_status_by_node = status_by_node or {}
    resolved_has_heartbeat_by_node = has_heartbeat_by_node or {}
    resolved_message_by_node = message_by_node or {}
    resolved_detail_message_by_node = detail_message_by_node or {}
    resolved_heartbeat_age_ms_by_node = heartbeat_age_ms_by_node or {}
    resolved_status_source_by_node = status_source_by_node or {}
    for node_id in node_ids:
        response.entries.add(
            node_id=node_id,
            status=resolved_status_by_node.get(node_id, default_status),
            has_heartbeat=resolved_has_heartbeat_by_node.get(node_id, has_heartbeat),
            message=resolved_message_by_node.get(node_id, ""),
            detail_message=resolved_detail_message_by_node.get(node_id, ""),
            heartbeat_age_ms=resolved_heartbeat_age_ms_by_node.get(node_id, 0),
            status_source=resolved_status_source_by_node.get(
                node_id,
                opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PAYLOAD
                if resolved_has_heartbeat_by_node.get(node_id, has_heartbeat)
                else opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_NO_HEARTBEAT,
            ),
        )
    return response


#: Sentinel: "the caller did not say", which is different from "the caller said
#: None". Only the second means "read the settings from the config service".
_UNSET_LAUNCH_SETTINGS = object()

#: The cluster-controlled launch settings these tests run against.
#:
#: Supplied directly rather than through a config service, for the reason
#: `FlowServerService.launchSettings` exists: with no config target every
#: required key reads as absent, and StartJob fails with FAILED_PRECONDITION
#: naming a key nothing was ever going to set. The Kubernetes-specific tests
#: below still stand up a real ClusterConfigService and pass
#: `launchSettings=None`, so the config round trip keeps its own coverage.
_DEFAULT_TEST_LAUNCH_SETTINGS = flow_kubernetes_launch.KubernetesLaunchSettings(
    sidecarImage="registry.example/lumeflow/opnet-sidecar@sha256:" + "b" * 64,
    controlNamespace="lumeflow-test",
    operatorNodeClass="operator",
    operatorResources=flow_kubernetes_launch.ContainerResourceSettings(
        cpuRequest="100m",
        memoryRequest="128Mi",
        cpuLimit="2",
        memoryLimit="2Gi",
    ),
)


class _InMemoryWorkloadExecutor(Executor):
    """An in-memory stand-in for a typed-workload executor.

    These tests are about Flow Server, and they reach a real
    `ExecutorControlService` whose controller has to produce *something* without
    relying on an external execution daemon.

    It is deliberately not a `MagicMock`: it tracks which apps exist, so an
    upload or a status read for an app that was never created raises `KeyError`
    and the service's NOT_FOUND mapping is still exercised.
    """

    NAMESPACE = "local"

    def __init__(self, node_name: str) -> None:
        super().__init__(node_name)
        self.launchCount = 0

    async def async_launchWorkload(self, *, workload, snapshot, stateWriter):
        self.launchCount += 1
        await stateWriter.async_recordIntended(
            namespace=self.NAMESPACE,
            deploymentName=f"lf-op-{self.node_name}",
            canonicalSpecHash="in-memory-hash",
        )
        await stateWriter.async_recordObserved()
        return LocalLaunchOutcome(
            launchStatus=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
            namespace=self.NAMESPACE,
            deploymentName=f"lf-op-{self.node_name}",
            canonicalSpecHash="in-memory-hash",
            message="in-memory launch",
        )

    async def async_getWorkloadStatus(self, *, identity, snapshot):
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
            message="in-memory running",
        )

    async def async_destroyWorkload(self, *, identity, snapshot, stateWriter):
        await stateWriter.async_recordDestroying()
        return LocalDestroyOutcome(completed=True, message="in-memory destroyed")

    async def async_getAppStatus(self, appId):
        raise NotImplementedError("the workload backend has no CAS-shaped status.")


class _InMemoryWorkloadExecutorController(ExecutorController):
    """Hands out `_InMemoryWorkloadExecutor` instances.

    The advertised type is `LOCAL_EXECUTOR` -- the honest one -- and it now
    carries the typed-workload payload mode, so Flow Server renders a workload
    for these tests exactly as it does for a cluster.
    """

    def getExecutorType(self) -> int:
        return executor_control_service_pb2.LOCAL_EXECUTOR

    async def async_createExecutor(self, name, executor_config=None):
        normalizedName = self._normalizeExecutorName(name)
        self._normalizeExecutorConfig(executor_config)
        return _InMemoryWorkloadExecutor(normalizedName)


async def _async_truncatePublicTables(test_ci: InmemoryDevClusterFlowDb) -> None:
    engine = create_async_engine(
        test_ci.getSqlAlchemyDialectUrl(),
        async_creator=test_ci.async_getAsyncPgConn,
        pool_pre_ping=True,
        poolclass=NullPool,
    )
    try:
        async_session = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        async with async_session.begin() as session:
            result = await session.execute(
                text(
                    "SELECT table_name "
                    "FROM information_schema.tables "
                    "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"
                )
            )
            table_names = [row[0] for row in result.all()]
            if not table_names:
                return
            qualified_tables = ", ".join(
                'public."{}"'.format(table_name.replace('"', '""')) for table_name in table_names
            )
            await session.execute(text(f"TRUNCATE TABLE {qualified_tables} CASCADE"))
    finally:
        await engine.dispose()


def _truncatePublicTables(test_ci: InmemoryDevClusterFlowDb) -> None:
    asyncio.run(_async_truncatePublicTables(test_ci))


def setUpModule() -> None:
    global _TEST_CI
    logger.info("Starting in-memory Flow DB")
    _TEST_CI = InmemoryDevClusterFlowDb()
    logger.info("In-memory Flow DB started")


def tearDownModule() -> None:
    global _TEST_CI
    logger.info("Stopping in-memory Flow DB")
    try:
        if _TEST_CI is not None:
            _TEST_CI.tearDown()
    finally:
        _TEST_CI = None
        logger.info("In-memory Flow DB stopped")


class FlowServerDependencyRetryClassifierTests(unittest.TestCase):
    def test_isRetryableDependencyErrorTreatsUnavailableGrpcAsRetryable(self) -> None:
        self.assertTrue(
            flow_server_module._isRetryableDependencyError(
                GRPCError(Status.UNAVAILABLE, "write requires leader")
            )
        )

    def test_isRetryableDependencyErrorTreatsInvalidArgumentAsFatal(self) -> None:
        self.assertFalse(
            flow_server_module._isRetryableDependencyError(
                GRPCError(Status.INVALID_ARGUMENT, "bad request")
            )
        )


class FlowServerSubmitJobTests(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.pool").setLevel(logging.WARNING)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )
        root_logger = logging.getLogger()
        if not root_logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
            root_logger.addHandler(handler)
        root_logger.setLevel(logging.INFO)
        for handler in root_logger.handlers:
            handler.setLevel(logging.INFO)
        logging.getLogger("lumecode.actgraph.runtime.v1.flow_server.flow_server").setLevel(logging.INFO)

        if _TEST_CI is None:
            raise RuntimeError("Test DB was not initialized in setUpModule.")
        cls.test_ci = _TEST_CI
        _truncatePublicTables(cls.test_ci)

    @classmethod
    def tearDownClass(cls):
        _truncatePublicTables(cls.test_ci)

    async def asyncSetUp(self):
        await self.async_setUp()

    async def async_setUp(self):
        self.cluster_id = uuid.uuid4()
        self.engine = create_async_engine(
            self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            async_creator=self.__class__.test_ci.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        self.Session = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabClusters).values(
                    id=self.cluster_id,
                    name=f"cluster-{self.cluster_id.hex[:8]}",
                )
            )
        self._opnet_manager_client = object()
        self._executor_control_client = object()
        self.server = FlowServerService(
            session_maker=self.Session,
            cluster_id=self.cluster_id,
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
            enableCreateLoop=False,
        )

    async def asyncTearDown(self):
        await self.async_tearDown()

    async def async_tearDown(self):
        await self.server.async_close()
        await self.engine.dispose()

    @contextmanager
    def _patchAsyncSessionExecute(self, should_raise):
        original_execute = AsyncSession.execute

        async def _wrapped(session, statement, *args, **kwargs):
            exc = should_raise(statement)
            if exc is not None:
                raise exc
            return await original_execute(session, statement, *args, **kwargs)

        AsyncSession.execute = _wrapped
        try:
            yield
        finally:
            AsyncSession.execute = original_execute

    async def _async_flowJobCount(self) -> int:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count())
                    .select_from(TabFlowJobs)
                    .where(TabFlowJobs.cluster_id == self.cluster_id)
                )
            ).scalar_one()

    def _isInsertInto(self, statement, table) -> bool:
        return (
            getattr(statement, "__visit_name__", "") == "insert"
            and getattr(statement, "table", None) == table.__table__
        )

    def _buildSerializedDag(self) -> str:
        dag = dag_pb2.Dag()
        dag.name = "unit-test"
        return base64.b64encode(dag.SerializeToString()).decode("ascii")

    def _buildValidDag(self) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "unit-test"
        dag.graph_type = dag_pb2.GraphType.SYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        return dag

    def _buildAsyncDag(self) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "async-test"
        dag.graph_type = dag_pb2.GraphType.ASYNC

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )

        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        ingress_port = operator.ports.add()
        ingress_port.name = "in"
        ingress_port.direction = dag_pb2.Port.INGRESS
        ingress_port.payload_type.CopyFrom(payload)

        injector = dag.links.add()
        injector.name = "inject-link"
        injector.link_type = dag_pb2.Link.ASYNC_INJECTOR
        injector.ingress_operator = "entry"
        injector.ingress_port = "in"
        injector.payload_type.CopyFrom(payload)

        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"
        return dag

    def _buildSynchronousDag(self) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "sync-test"
        dag.graph_type = dag_pb2.GraphType.SYNC

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )

        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"

        ingress_bridge = operator.ports.add()
        ingress_bridge.name = "rpc-in"
        ingress_bridge.direction = dag_pb2.Port.INGRESS
        ingress_bridge.payload_type.CopyFrom(payload)

        egress_bridge = operator.ports.add()
        egress_bridge.name = "rpc-out"
        egress_bridge.direction = dag_pb2.Port.EGRESS
        egress_bridge.payload_type.CopyFrom(payload)

        injector = dag.links.add()
        injector.name = "inject-link"
        injector.link_type = dag_pb2.Link.SYNC_INJECTOR
        injector.ingress_operator = "entry"
        injector.ingress_port = "rpc-in"
        injector.payload_type.CopyFrom(payload)

        deadend = dag.links.add()
        deadend.name = "deadend-link"
        deadend.link_type = dag_pb2.Link.SYNC_RETRIEVER
        deadend.egress_endpoints.add(port={"operator": "entry", "port": "rpc-out"})
        deadend.payload_type.CopyFrom(payload)

        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "rpc-in"
        dag.dag_egress.operator = "entry"
        dag.dag_egress.port = "rpc-out"
        return dag

    def _buildDeadendOnlyDag(self) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "deadend-only"
        dag.graph_type = dag_pb2.GraphType.SYNC

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )

        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"

        egress_bridge = operator.ports.add()
        egress_bridge.name = "rpc-out"
        egress_bridge.direction = dag_pb2.Port.EGRESS
        egress_bridge.payload_type.CopyFrom(payload)

        deadend = dag.links.add()
        deadend.name = "deadend-link"
        deadend.link_type = dag_pb2.Link.SYNC_RETRIEVER
        deadend.egress_endpoints.add(port={"operator": "entry", "port": "rpc-out"})
        deadend.payload_type.CopyFrom(payload)
        return dag

    def _buildLoopDag(self) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "loop-test"
        dag.graph_type = dag_pb2.GraphType.SYNC

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )

        operator_a = dag.operators.add()
        operator_a.name = "operator-a"
        operator_a.image_url = "image://operator-a"
        a_in = operator_a.ports.add()
        a_in.name = "in"
        a_in.direction = dag_pb2.Port.INGRESS
        a_in.payload_type.CopyFrom(payload)
        a_out = operator_a.ports.add()
        a_out.name = "out"
        a_out.direction = dag_pb2.Port.EGRESS
        a_out.payload_type.CopyFrom(payload)

        operator_b = dag.operators.add()
        operator_b.name = "operator-b"
        operator_b.image_url = "image://operator-b"
        b_in_a = operator_b.ports.add()
        b_in_a.name = "in-a"
        b_in_a.direction = dag_pb2.Port.INGRESS
        b_in_a.payload_type.CopyFrom(payload)
        b_in_c = operator_b.ports.add()
        b_in_c.name = "in-c"
        b_in_c.direction = dag_pb2.Port.INGRESS
        b_in_c.payload_type.CopyFrom(payload)
        b_out = operator_b.ports.add()
        b_out.name = "out"
        b_out.direction = dag_pb2.Port.EGRESS
        b_out.payload_type.CopyFrom(payload)

        operator_c = dag.operators.add()
        operator_c.name = "operator-c"
        operator_c.image_url = "image://operator-c"
        c_in = operator_c.ports.add()
        c_in.name = "in"
        c_in.direction = dag_pb2.Port.INGRESS
        c_in.payload_type.CopyFrom(payload)
        c_out = operator_c.ports.add()
        c_out.name = "out"
        c_out.direction = dag_pb2.Port.EGRESS
        c_out.payload_type.CopyFrom(payload)

        link_ab = dag.links.add()
        link_ab.name = "link-ab"
        link_ab.egress_endpoints.add(port={"operator": "operator-a", "port": "out"})
        link_ab.ingress_operator = "operator-b"
        link_ab.ingress_port = "in-a"
        link_ab.payload_type.CopyFrom(payload)

        link_bc = dag.links.add()
        link_bc.name = "link-bc"
        link_bc.egress_endpoints.add(port={"operator": "operator-b", "port": "out"})
        link_bc.ingress_operator = "operator-c"
        link_bc.ingress_port = "in"
        link_bc.payload_type.CopyFrom(payload)

        link_cb = dag.links.add()
        link_cb.name = "link-cb"
        link_cb.egress_endpoints.add(port={"operator": "operator-c", "port": "out"})
        link_cb.ingress_operator = "operator-b"
        link_cb.ingress_port = "in-c"
        link_cb.payload_type.CopyFrom(payload)

        injector = dag.links.add()
        injector.name = "inject-link"
        injector.link_type = dag_pb2.Link.ASYNC_INJECTOR
        injector.ingress_operator = "operator-a"
        injector.ingress_port = "in"
        injector.payload_type.CopyFrom(payload)

        dag.graph_type = dag_pb2.GraphType.ASYNC
        dag.dag_ingress.operator = "operator-a"
        dag.dag_ingress.port = "in"
        return dag

    async def test_submitJobPersistsFlowJob(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag()
        dag.name = "unit-test"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        entry_port = operator.ports.add()
        entry_port.name = "in"
        entry_port.direction = dag_pb2.Port.INGRESS
        entry_port.payload_type.CopyFrom(payload)
        link = dag.links.add()
        link.name = "inject-link"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(payload)
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"

        # An app id on an ASYNC_INJECTOR DAG: the links, not the app id, make
        # the job asynchronous (design §9).
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id="async.example",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        await self.server.async_submitJob(submit_stream)
        response = submit_stream.response
        self.assertIsNotNone(response)
        job_id = uuid.UUID(response.job_id)

        status_stream = _Stream(
            flow_server_pb2.GetJobStatusRequest(job_id=str(job_id))
        )
        await self.server.async_getJobStatus(status_stream)
        self.assertEqual(status_stream.response.job_id, str(job_id))
        self.assertEqual(status_stream.response.status, flow_server_pb2.JOB_STATUS_SUBMITTED)
        self.assertTrue(status_stream.response.updated_at.seconds >= 0)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.id,
                        TabFlowJobs.owner,
                        TabFlowJobs.cluster_id,
                        TabFlowJobs.status,
                        TabFlowJobs.app_id,
                        TabFlowJobs.job_type,
                        TabFlowJobs.serialized_dag,
                        TabFlowJobs.controller_id,
                        TabFlowJobs.contains_loops,
                        TabFlowJobs.startup_policy,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()

        (
            fetched_id,
            owner,
            cluster_id,
            status,
            app_id,
            job_type,
            serialized_dag,
            controller_id,
            contains_loops,
            startup_policy,
        ) = row

        self.assertEqual(fetched_id, job_id)
        self.assertEqual(owner, "owner@example.com")
        self.assertEqual(cluster_id, self.cluster_id)
        self.assertEqual(status, "SUBMITTED")
        self.assertEqual(app_id, "async.example")
        self.assertEqual(job_type, "ASYNCHRONOUS")
        self.assertIsNone(controller_id)
        self.assertFalse(contains_loops)
        self.assertEqual(startup_policy, {})
        stored_bytes = base64.b64decode(serialized_dag.encode("ascii"))
        self.assertEqual(stored_bytes, dag.SerializeToString())

    async def test_submitJobPersistsStartupPolicyOverrides(self) -> None:
        startupPolicy = flow_server_pb2.StartupPolicy(
            max_launch_attempts=5,
            launch_timeout_seconds=222,
            readiness_timeout_seconds=333,
            nonresponsive_timeout_seconds=0,
            max_concurrent_launches=44,
            max_concurrent_replacements=55,
            max_concurrent_executor_destroys=66,
            max_concurrent_node_deletes=77,
            replacement_backoff_ms=888,
        )
        submitStream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildAsyncDag().SerializeToString(),
                startup_policy=startupPolicy,
            )
        )

        await self.server.async_submitJob(submitStream)

        jobId = uuid.UUID(submitStream.response.job_id)
        async with self.Session() as session:
            persistedPolicy = (
                await session.execute(
                    select(TabFlowJobs.startup_policy).where(TabFlowJobs.id == jobId)
                )
            ).scalar_one()

        self.assertEqual(
            persistedPolicy,
            {
                "max_launch_attempts": 5,
                "launch_timeout_seconds": 222,
                "readiness_timeout_seconds": 333,
                "nonresponsive_timeout_seconds": 0,
                "max_concurrent_launches": 44,
                "max_concurrent_replacements": 55,
                "max_concurrent_executor_destroys": 66,
                "max_concurrent_node_deletes": 77,
                "replacement_backoff_ms": 888,
            },
        )

    def test_jobMessagesCarryNoNodePool(self) -> None:
        """A job names no node pool (cluster shapes design §9), on the wire.

        Fields 4 and 11 are reserved rather than reused, so an old client's
        `node_pool` can never be read as some later field. A request round-trips
        without it, and `ActiveJob`, which `List` answers with, has none to
        report.
        """
        for message, number in (
            (flow_server_pb2.SubmitJobRequest, 4),
            (flow_server_pb2.ActiveJob, 11),
        ):
            with self.subTest(message=message.DESCRIPTOR.name):
                self.assertNotIn("node_pool", message.DESCRIPTOR.fields_by_name)
                self.assertNotIn(number, message.DESCRIPTOR.fields_by_number)

        request = flow_server_pb2.SubmitJobRequest(
            app_id="ingest",
            owner="owner@example.com",
            cluster_id=str(self.cluster_id),
            serialized_dag=b"dag-bytes",
        )
        self.assertEqual(
            flow_server_pb2.SubmitJobRequest.FromString(request.SerializeToString()),
            request,
        )

    async def test_submitJobFromAnOldClientNamingAPoolStoresNoPool(self) -> None:
        """An old client's `node_pool` is dropped, and nothing of it is stored.

        The request is built the way a client compiled before the field was
        removed sends it: field 4, length-delimited, on the wire. proto3 keeps
        it only as an unknown field, so the job is created as if no pool had
        been named, and no column of the stored row carries the pool's name.
        The row is read through the ORM's own column list rather than by naming
        a pool column, so the claim holds however the schema evolves.
        """
        poolName = "team-a"
        encodedPool = poolName.encode("utf-8")
        legacyPoolField = bytes([(4 << 3) | 2, len(encodedPool)]) + encodedPool
        baseRequest = flow_server_pb2.SubmitJobRequest(
            app_id=f"app-{uuid.uuid4().hex[:8]}",
            owner="owner@example.com",
            cluster_id=str(self.cluster_id),
            serialized_dag=self._buildAsyncDag().SerializeToString(),
        )
        legacyRequest = flow_server_pb2.SubmitJobRequest.FromString(
            baseRequest.SerializeToString() + legacyPoolField
        )
        submitStream = _UnaryStream(legacyRequest)

        await self.server.async_submitJob(submitStream)

        jobId = uuid.UUID(submitStream.response.job_id)
        async with self.Session() as session:
            storedJob = (
                await session.execute(select(TabFlowJobs).where(TabFlowJobs.id == jobId))
            ).scalar_one()
        storedValues = {
            attribute.key: getattr(storedJob, attribute.key)
            for attribute in inspect(TabFlowJobs).column_attrs
        }
        for column, value in storedValues.items():
            with self.subTest(column=column):
                if isinstance(value, (bytes, bytearray, memoryview)):
                    self.assertNotIn(encodedPool, bytes(value))
                else:
                    self.assertNotIn(poolName, str(value))

        listStream = _UnaryStream(flow_server_pb2.ListRequest())
        await self.server.async_listJobs(listStream)
        listed = {job.job_id: job for job in listStream.response.jobs}
        self.assertIn(str(jobId), listed)
        self.assertNotIn(encodedPool, listed[str(jobId)].SerializeToString())

    async def test_submitJobMergesOperatorInitArgsOverridesPerKey(self) -> None:
        dag = self._buildAsyncDag()
        entryOperator = next(op for op in dag.operators if op.name == "entry")
        entryOperator.init_args["threshold"] = "0"
        entryOperator.init_args["mode"] = "fast"

        submitStream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
                operator_init_args_overrides={
                    "entry": flow_server_pb2.OperatorInitArgs(values={"threshold": "50"}),
                },
            )
        )

        await self.server.async_submitJob(submitStream)

        jobId = uuid.UUID(submitStream.response.job_id)
        async with self.Session() as session:
            serializedDag = (
                await session.execute(
                    select(TabFlowJobs.serialized_dag).where(TabFlowJobs.id == jobId)
                )
            ).scalar_one()

        storedDag = dag_pb2.Dag()
        storedDag.ParseFromString(base64.b64decode(serializedDag.encode("ascii")))
        storedEntry = next(op for op in storedDag.operators if op.name == "entry")
        # Overridden key replaced; authored key the override did not name survives.
        self.assertEqual(dict(storedEntry.init_args), {"threshold": "50", "mode": "fast"})

    async def test_submitJobOverrideAddsInitArgToOperatorWithNone(self) -> None:
        submitStream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildAsyncDag().SerializeToString(),
                operator_init_args_overrides={
                    "entry": flow_server_pb2.OperatorInitArgs(values={"threshold": "7"}),
                },
            )
        )

        await self.server.async_submitJob(submitStream)

        jobId = uuid.UUID(submitStream.response.job_id)
        async with self.Session() as session:
            serializedDag = (
                await session.execute(
                    select(TabFlowJobs.serialized_dag).where(TabFlowJobs.id == jobId)
                )
            ).scalar_one()

        storedDag = dag_pb2.Dag()
        storedDag.ParseFromString(base64.b64decode(serializedDag.encode("ascii")))
        storedEntry = next(op for op in storedDag.operators if op.name == "entry")
        self.assertEqual(dict(storedEntry.init_args), {"threshold": "7"})

    async def test_submitJobRejectsOverrideForUnknownOperator(self) -> None:
        submitStream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildAsyncDag().SerializeToString(),
                operator_init_args_overrides={
                    "nope": flow_server_pb2.OperatorInitArgs(values={"threshold": "5"}),
                },
            )
        )

        with self.assertRaises(GRPCError) as caught:
            await self.server.async_submitJob(submitStream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("nope", caught.exception.message)
        self.assertIn("entry", caught.exception.message)

    async def test_submitJobRejectsOverrideWithReservedInitArgKey(self) -> None:
        submitStream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildAsyncDag().SerializeToString(),
                operator_init_args_overrides={
                    "entry": flow_server_pb2.OperatorInitArgs(
                        values={"sidecar-uri": "unix:///tmp/evil.sock"}
                    ),
                },
            )
        )

        with self.assertRaises(GRPCError) as caught:
            await self.server.async_submitJob(submitStream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("reserved", caught.exception.message)

    async def test_submitJobRejectsInvalidStartupPolicy(self) -> None:
        submitStream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildAsyncDag().SerializeToString(),
                startup_policy=flow_server_pb2.StartupPolicy(max_launch_attempts=0),
            )
        )

        with self.assertRaises(GRPCError) as caught:
            await self.server.async_submitJob(submitStream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "startup_policy.max_launch_attempts must be > 0.",
        )

    async def test_resolveStartupPolicyFillsMissingValuesFromDefaults(self) -> None:
        submitStream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildAsyncDag().SerializeToString(),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_launch_attempts=5,
                    replacement_backoff_ms=17,
                ),
            )
        )

        await self.server.async_submitJob(submitStream)

        with (
            patch.object(
                self.server,
                "_async_getDefaultStartJobMaxLaunchAttempts",
                AsyncMock(return_value=3),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobLaunchTimeoutSeconds",
                AsyncMock(return_value=111.0),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobReadinessTimeoutSeconds",
                AsyncMock(return_value=222.0),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobNonresponsiveTimeoutSeconds",
                AsyncMock(return_value=0.0),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobMaxConcurrentLaunches",
                AsyncMock(return_value=11),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobMaxConcurrentReplacements",
                AsyncMock(return_value=12),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobMaxConcurrentExecutorDestroys",
                AsyncMock(return_value=13),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobMaxConcurrentNodeDeletes",
                AsyncMock(return_value=14),
            ),
            patch.object(
                self.server,
                "_async_getDefaultStartJobReplacementBackoffMs",
                AsyncMock(return_value=15),
            ),
        ):
            resolvedPolicy = await self.server._async_resolveStartupPolicy(
                uuid.UUID(submitStream.response.job_id)
            )

        self.assertEqual(resolvedPolicy.maxLaunchAttempts, 5)
        self.assertEqual(resolvedPolicy.launchTimeoutSeconds, 111.0)
        self.assertEqual(resolvedPolicy.readinessTimeoutSeconds, 222.0)
        self.assertEqual(resolvedPolicy.nonresponsiveTimeoutSeconds, 0.0)
        self.assertEqual(resolvedPolicy.maxConcurrentLaunches, 11)
        self.assertEqual(resolvedPolicy.maxConcurrentReplacements, 12)
        self.assertEqual(resolvedPolicy.maxConcurrentExecutorDestroys, 13)
        self.assertEqual(resolvedPolicy.maxConcurrentNodeDeletes, 14)
        self.assertEqual(resolvedPolicy.replacementBackoffMs, 17)

    async def test_submitJobPersistsAppId(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = self._buildSynchronousDag()
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
                app_id="app.example",
            )
        )
        await self.server.async_submitJob(submit_stream)
        response = submit_stream.response
        self.assertIsNotNone(response)
        job_id = uuid.UUID(response.job_id)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.app_id, TabFlowJobs.job_type).where(TabFlowJobs.id == job_id)
                )
            ).one()
        app_id, job_type = row
        self.assertEqual(app_id, "app.example")
        self.assertEqual(job_type, "SYNCHRONOUS")

    async def test_submitJobInfersAsynchronousForADagWithNoInjector(self) -> None:
        # No links at all: the graph's one valid shape without an injector.
        dag = dag_pb2.Dag(name="no-injector", graph_type=dag_pb2.GraphType.ASYNC)
        operator = dag.operators.add(name="entry", image_url="image://entry")
        port = operator.ports.add(name="in", direction=dag_pb2.Port.INGRESS)
        port.payload_type.serialization_format = opnet_types_pb2.OpNetPayloadType.PROTO
        port.payload_type.type_url = "lumecode.test.Message"
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"
        submit_stream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
                app_id="no-injector.example",
            )
        )

        await self.server.async_submitJob(submit_stream)
        job_id = uuid.UUID(submit_stream.response.job_id)
        async with self.Session() as session:
            app_id, job_type = (
                await session.execute(
                    select(TabFlowJobs.app_id, TabFlowJobs.job_type).where(TabFlowJobs.id == job_id)
                )
            ).one()
        self.assertEqual(app_id, "no-injector.example")
        self.assertEqual(job_type, "ASYNCHRONOUS")

    async def test_submitJobRejectsSyncAndAsyncInjectorsTogether(self) -> None:
        dag = self._buildSynchronousDag()
        asyncPort = dag.operators[0].ports.add()
        asyncPort.name = "async-in"
        asyncPort.direction = dag_pb2.Port.INGRESS
        asyncPort.payload_type.CopyFrom(dag.links[0].payload_type)
        asyncInjector = dag.links.add()
        asyncInjector.name = "async-inject-link"
        asyncInjector.link_type = dag_pb2.Link.ASYNC_INJECTOR
        asyncInjector.ingress_operator = "entry"
        asyncInjector.ingress_port = "async-in"
        asyncInjector.payload_type.CopyFrom(dag.links[0].payload_type)
        submit_stream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
                app_id="mixed.example",
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        # FlowGraph.validate, which runs before job-type inference, refuses
        # the second injector.
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            ctx.exception.message,
            "Exactly one INJECTOR link (SYNC_INJECTOR or ASYNC_INJECTOR) with a single "
            "consumer is required (found 2).",
        )
        self.assertEqual(await self._async_flowJobCount(), 0)

    def _withCallEdge(self, dag: dag_pb2.Dag) -> dag_pb2.Dag:
        """Add a tool operator serving calls from entry's CALL port (dataflow model §7.1)."""
        payload = dag.links[0].payload_type
        entry = dag.operators[0]
        entry.ports.add(name="lookup", direction=dag_pb2.Port.CALL, payload_type=payload, response_payload_type=payload)
        tool = dag.operators.add(name="tool", image_url="image://tool")
        tool.ports.add(name="serve", direction=dag_pb2.Port.SERVICE, payload_type=payload, response_payload_type=payload)
        callLink = dag.links.add(name="call-tool-serve", link_type=dag_pb2.Link.CALL, payload_type=payload)
        callLink.egress_endpoints.add(port={"operator": "entry", "port": "lookup"})
        callLink.ingress_operator = "tool"
        callLink.ingress_port = "serve"
        callLink.ingress_endpoint.port.operator = "tool"
        callLink.ingress_endpoint.port.port = "serve"
        return dag

    def _withTwoProducerLink(self, dag: dag_pb2.Dag) -> dag_pb2.Dag:
        """Add link "merge" with two producers, entry.fan_a and entry.fan_b, into sink.in (dataflow model §2)."""
        payload = dag.links[0].payload_type
        entry = dag.operators[0]
        for portName in ("fan_a", "fan_b"):
            entry.ports.add(name=portName, direction=dag_pb2.Port.EGRESS, payload_type=payload)
        sink = dag.operators.add(name="sink", image_url="image://sink")
        sink.ports.add(name="in", direction=dag_pb2.Port.INGRESS, payload_type=payload)
        merge = dag.links.add(name="merge", link_type=dag_pb2.Link.REGULAR, payload_type=payload)
        merge.egress_endpoints.add(port={"operator": "entry", "port": "fan_a"})
        merge.egress_endpoints.add(port={"operator": "entry", "port": "fan_b"})
        merge.ingress_operator = "sink"
        merge.ingress_port = "in"
        return dag

    async def test_submitJobAdmitsCallEdgesAndLinksWithSeveralProducers(self) -> None:
        for index, addShape in enumerate((self._withCallEdge, self._withTwoProducerLink)):
            with self.subTest(shape=addShape.__name__):
                dag = addShape(self._buildSynchronousDag())
                submit_stream = _UnaryStream(
                    flow_server_pb2.SubmitJobRequest(
                        owner="owner@example.com",
                        cluster_id=str(self.cluster_id),
                        serialized_dag=dag.SerializeToString(),
                        app_id=f"shape-{index}.example",
                    )
                )

                await self.server.async_submitJob(submit_stream)

                self.assertEqual(await self._async_flowJobCount(), index + 1)

    async def test_submitJobRefusesAServicePortWithNoCallEdge(self) -> None:
        dag = self._buildSynchronousDag()
        payload = dag.links[0].payload_type
        tool = dag.operators.add(name="tool", image_url="image://tool")
        tool.ports.add(name="serve", direction=dag_pb2.Port.SERVICE, payload_type=payload, response_payload_type=payload)
        submit_stream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
                app_id="uncalled-service.example",
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)

        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            ctx.exception.message, 'SERVICE port "tool.serve" has no call edge; connect a CALL port to it.'
        )
        self.assertEqual(await self._async_flowJobCount(), 0)

    async def test_submitJobRefusesAnInvalidOrRepeatedKvStoreName(self) -> None:
        # Dataflow model section 6.1: a name no sidecar could attach is refused at submit.
        for names, expected in (
            (["threads", "threads"], 'declares KV store "threads" more than once'),
            (["not a name"], "declares KV store 'not a name'"),
        ):
            with self.subTest(names=names):
                dag = self._buildSynchronousDag()
                dag.operators[0].kv_stores.extend(names)
                submit_stream = _UnaryStream(
                    flow_server_pb2.SubmitJobRequest(
                        owner="owner@example.com",
                        cluster_id=str(self.cluster_id),
                        serialized_dag=dag.SerializeToString(),
                        app_id="kv-stores.example",
                    )
                )

                with self.assertRaises(GRPCError) as ctx:
                    await self.server.async_submitJob(submit_stream)

                self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
                self.assertIn(expected, ctx.exception.message)
                self.assertEqual(await self._async_flowJobCount(), 0)

    async def test_submitJobRejectsASyncInjectorWithoutASyncRetriever(self) -> None:
        dag = self._buildSynchronousDag()
        del dag.links[1]
        self.assertEqual(
            [link.link_type for link in dag.links], [dag_pb2.Link.SYNC_INJECTOR]
        )
        submit_stream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
                app_id="no-retriever.example",
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn(
            "1 SYNC_INJECTOR, 0 ASYNC_INJECTOR and 0 SYNC_RETRIEVER", ctx.exception.message
        )
        self.assertEqual(await self._async_flowJobCount(), 0)

    async def test_submitJobRejectsAnAsyncInjectorWithASyncRetriever(self) -> None:
        dag = self._buildSynchronousDag()
        dag.links[0].link_type = dag_pb2.Link.ASYNC_INJECTOR
        dag.graph_type = dag_pb2.GraphType.ASYNC
        dag.ClearField("dag_egress")
        submit_stream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
                app_id="async-retriever.example",
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn(
            "0 SYNC_INJECTOR, 1 ASYNC_INJECTOR and 1 SYNC_RETRIEVER", ctx.exception.message
        )
        self.assertEqual(await self._async_flowJobCount(), 0)

    async def test_submitJobRejectsAMissingOrMalformedAppId(self) -> None:
        cases = {
            "": "app_id is required",
            "   ": "app_id is required",
            "has space": "app_id must be",
            "slash/app": "app_id must be",
            "a" * 129: "app_id must be",
        }
        for appId, expected in cases.items():
            with self.subTest(appId=appId):
                stream = _UnaryStream(
                    flow_server_pb2.SubmitJobRequest(
                        owner="owner@example.com",
                        cluster_id=str(self.cluster_id),
                        serialized_dag=self._buildAsyncDag().SerializeToString(),
                        app_id=appId,
                    )
                )
                with self.assertRaises(GRPCError) as ctx:
                    await self.server.async_submitJob(stream)
                self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)
                self.assertIn(expected, ctx.exception.message)
        self.assertEqual(await self._async_flowJobCount(), 0)

    async def test_submitJobAcceptsAnAppIdOfTheFullPattern(self) -> None:
        appId = "Az09._-" + "x" * 121
        self.assertEqual(len(appId), 128)
        stream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildAsyncDag().SerializeToString(),
                # Surrounding whitespace is stripped, as before.
                app_id=f"  {appId} ",
            )
        )
        await self.server.async_submitJob(stream)
        job_id = uuid.UUID(stream.response.job_id)
        async with self.Session() as session:
            storedAppId = (
                await session.execute(select(TabFlowJobs.app_id).where(TabFlowJobs.id == job_id))
            ).scalar_one()
        self.assertEqual(storedAppId, appId)

    async def test_submitJobRejectsAsynchronousJobWithDeadend(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildDeadendOnlyDag().SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobRejectsMismatchedInstancePolicy(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = self._buildValidDag()
        dag.operators[0].instance_policy.num_min_instances = 1
        dag.operators[0].instance_policy.num_max_instances = 2
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_getBridgeIngressLinkRefByAppIdReturnsActiveJob(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = self._buildValidDag()
        # The job's OpNet controller: its id is the substrate's job id, and a
        # different uuid from the Flow job's own id.
        controller_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabControllers).values(
                    id=controller_id,
                    cluster_id=self.cluster_id,
                    usecase="OPERATORS",
                    name=f"controller-{controller_id}",
                )
            )
            row = (
                await session.execute(
                    insert(TabFlowJobs)
                    .values(
                        serialized_dag=base64.b64encode(dag.SerializeToString()).decode("ascii"),
                        owner="owner@example.com",
                        cluster_id=self.cluster_id,
                        status="STARTED",
                        app_id="app.example",
                        bridge_ingress_link_ref="link://ingress",
                        controller_id=controller_id,
                    )
                    .returning(TabFlowJobs.id)
                )
            ).one()
        (job_id,) = row
        self.assertNotEqual(job_id, controller_id)

        stream = _Stream(
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(
                app_id="app.example",
            )
        )
        await self.server.async_getJobIngressLinkRefByAppId(stream)
        self.assertIsNotNone(stream.response)
        self.assertEqual(stream.response.app_id, "app.example")
        self.assertEqual(stream.response.job_id, str(job_id))
        self.assertEqual(stream.response.bridge_ingress_link_ref, "link://ingress")
        # Not a synchronous job: its injector link ref is its producer handle.
        self.assertEqual(stream.response.producer_handle, "link://ingress")
        self.assertEqual(stream.response.return_consumer_handle, "")
        # Keyed sync calls derive the ingress Promise namespace from it.
        self.assertEqual(stream.response.controller_id, str(controller_id))

    async def test_getBridgeIngressLinkRefByAppIdRejectsMissingAppId(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        stream = _Stream(flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(app_id=""))
        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_getJobIngressLinkRefByAppId(stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_getSyncClientWiringReportsSyncRpcMode(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        stream = _Stream(flow_server_pb2.GetSyncClientWiringRequest())
        await self.server.async_getSyncClientWiring(stream)
        self.assertEqual(stream.response.sync_rpc_mode, "substrate_only")
        self.assertFalse(stream.response.compat_bridge_enabled)

    async def test_submitJobRejectsLoopByDefault(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=self._buildLoopDag().SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobAllowsLoopWhenRequested(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = self._buildLoopDag()
        dag.allow_loops = True
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        await self.server.async_submitJob(submit_stream)
        response = submit_stream.response
        self.assertIsNotNone(response)
        job_id = uuid.UUID(response.job_id)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.serialized_dag,
                        TabFlowJobs.contains_loops,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()

        serialized_dag, contains_loops = row
        self.assertTrue(contains_loops)
        stored_bytes = base64.b64decode(serialized_dag.encode("ascii"))
        self.assertEqual(stored_bytes, dag.SerializeToString())

    async def test_submitJobRejectsUnspecifiedGraphType(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = dag_pb2.Dag()
        dag.name = "unspecified-graph-type"
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobRejectsAsyncInjectorInSyncGraph(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag()
        dag.name = "sync-with-async-injector"
        dag.graph_type = dag_pb2.GraphType.SYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        port = operator.ports.add()
        port.name = "rpc-in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(payload)
        link = dag.links.add()
        link.name = "inject-link"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "rpc-in"
        link.payload_type.CopyFrom(payload)
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobRejectsSyncInjectorInAsyncGraph(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag()
        dag.name = "async-with-sync-injector"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        port = operator.ports.add()
        port.name = "rpc-in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(payload)
        link = dag.links.add()
        link.name = "inject-link"
        link.link_type = dag_pb2.Link.SYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "rpc-in"
        link.payload_type.CopyFrom(payload)
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobAcceptsSyncInjectorInSyncGraph(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = self._buildSynchronousDag()
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                app_id="app.example",
                serialized_dag=dag.SerializeToString(),
            )
        )

        await self.server.async_submitJob(submit_stream)
        self.assertIsNotNone(submit_stream.response)
        self.assertTrue(submit_stream.response.job_id)

    async def test_submitJobAcceptsAsyncInjectorInAsyncGraph(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag()
        dag.name = "async-injector-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        port = operator.ports.add()
        port.name = "rpc-in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(payload)
        link = dag.links.add()
        link.name = "inject-link"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "rpc-in"
        link.payload_type.CopyFrom(payload)
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "rpc-in"
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        await self.server.async_submitJob(submit_stream)
        self.assertIsNotNone(submit_stream.response)
        self.assertTrue(submit_stream.response.job_id)

    async def test_submitJobRejectsMissingDagIngress(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag()
        dag.name = "missing-ingress-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        port = operator.ports.add()
        port.name = "in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(payload)
        link = dag.links.add()
        link.name = "inject-link"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(payload)
        # Intentionally omit dag.dag_ingress
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobRejectsSyncDagWithoutDagEgress(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag()
        dag.name = "sync-missing-egress-dag"
        dag.graph_type = dag_pb2.GraphType.SYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        port = operator.ports.add()
        port.name = "in"
        port.direction = dag_pb2.Port.INGRESS
        port.payload_type.CopyFrom(payload)
        link = dag.links.add()
        link.name = "inject-link"
        link.link_type = dag_pb2.Link.SYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(payload)
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"
        # Intentionally omit dag.dag_egress for a SYNC dag
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobRejectsAsyncDagWithDagEgress(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag()
        dag.name = "async-with-egress-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        operator = dag.operators.add()
        operator.name = "entry"
        operator.image_url = "image://entry"
        in_port = operator.ports.add()
        in_port.name = "in"
        in_port.direction = dag_pb2.Port.INGRESS
        in_port.payload_type.CopyFrom(payload)
        out_port = operator.ports.add()
        out_port.name = "out"
        out_port.direction = dag_pb2.Port.EGRESS
        out_port.payload_type.CopyFrom(payload)
        link = dag.links.add()
        link.name = "inject-link"
        link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        link.ingress_operator = "entry"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(payload)
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"
        dag.dag_egress.operator = "entry"
        dag.dag_egress.port = "out"
        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_getJobStatusUnknownJobReturnsNotFound(self) -> None:
        unknown_id = uuid.uuid4()
        missing_stream = _UnaryStream(
            flow_server_pb2.GetJobStatusRequest(job_id=str(unknown_id))
        )
        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_getJobStatus(missing_stream)
        self.assertEqual(ctx.exception.status, Status.NOT_FOUND)

    async def test_deleteJobUnknownJobReturnsNotFound(self) -> None:
        unknown_id = uuid.uuid4()
        stream = _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(unknown_id)))

        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_deleteJob(stream)

        self.assertEqual(ctx.exception.status, Status.NOT_FOUND)

    async def test_deleteJobRejectsActiveStatuses(self) -> None:
        active_statuses = ("SUBMITTED", "CREATED", "READY", "STARTED")

        for status in active_statuses:
            with self.subTest(status=status):
                job_id = uuid.uuid4()
                async with self.Session.begin() as session:
                    await session.execute(
                        insert(TabFlowJobs).values(
                            id=job_id,
                            serialized_dag=self._buildSerializedDag(),
                            owner="owner@example.com",
                            cluster_id=self.cluster_id,
                            status=status,
                            last_action_ts=func.now(),
                        )
                    )

                stream = _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(job_id)))
                with self.assertRaises(GRPCError) as ctx:
                    await self.server.async_deleteJob(stream)

                self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
                self.assertIn("Cancel the job first", ctx.exception.message)

                async with self.Session() as session:
                    row = (
                        await session.execute(
                            select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                        )
                    ).one()
                (persisted_status,) = row
                self.assertEqual(persisted_status, status)

    async def _asyncSeedCreatedJob(self, job_id: uuid.UUID) -> None:
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabFlowJobs).values(
                    id=job_id,
                    serialized_dag=self._buildSerializedDag(),
                    owner="lease-retry-owner",
                    cluster_id=self.cluster_id,
                    status="CREATED",
                    last_action_ts=func.now(),
                )
            )

    def _makeSerializationError(self) -> DBAPIError:
        """A DBAPIError that isRetryableSerializationError classifies as retryable."""

        class SerializationError(Exception):
            pass

        orig = SerializationError("could not serialize access due to concurrent update")
        orig.sqlstate = "40001"  # type: ignore[attr-defined]
        return DBAPIError("UPDATE tab_flow_jobs", {}, orig)

    async def test_startJobLeasePathsRetrySerializationConflicts(self) -> None:
        # Two concurrent StartJob RPCs touching one job row make PostgreSQL
        # abort one with SQLSTATE 40001 under SERIALIZABLE. CockroachDB absorbed
        # these internally, so the lease paths never retried and the job went
        # straight to FAILED. Each path must now survive one conflict.
        for methodName in (
            "_async_tryClaimStartJob",
            "_async_refreshStartJobLease",
            "_async_markJobStarted",
        ):
            with self.subTest(method=methodName):
                job_id = uuid.uuid4()
                starter_id = uuid.uuid4()
                await self._asyncSeedCreatedJob(job_id)
                if methodName != "_async_tryClaimStartJob":
                    # The refresh and mark paths require an existing claim.
                    self.assertTrue(
                        await self.server._async_tryClaimStartJob(
                            job_id=job_id, starterId=starter_id, debugHoldSeconds=None
                        )
                    )

                realMaker = self.server._session_maker
                calls = {"n": 0}

                def _flakyMaker():
                    calls["n"] += 1
                    if calls["n"] == 1:
                        raise self._makeSerializationError()
                    return realMaker()

                self.server._session_maker = _flakyMaker
                try:
                    methodKwargs = {"job_id": job_id, "starterId": starter_id}
                    if methodName == "_async_tryClaimStartJob":
                        # Only the claim path records the debug choice.
                        methodKwargs["debugHoldSeconds"] = None
                    ok = await getattr(self.server, methodName)(**methodKwargs)
                finally:
                    self.server._session_maker = realMaker

                self.assertTrue(ok, f"{methodName} did not retry past a 40001 conflict")
                self.assertGreaterEqual(calls["n"], 2, "expected a second attempt")

    async def test_deleteJobDeletesTerminalStatuses(self) -> None:
        active_job_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabFlowJobs).values(
                    id=active_job_id,
                    serialized_dag=self._buildSerializedDag(),
                    owner="active-owner",
                    cluster_id=self.cluster_id,
                    status="STARTED",
                    last_action_ts=func.now(),
                )
            )

        for status in ("FINISHED", "FAILED", "CANCELLED", "CANCEL_PENDING"):
            with self.subTest(status=status):
                job_id = uuid.uuid4()
                async with self.Session.begin() as session:
                    await session.execute(
                        insert(TabFlowJobs).values(
                            id=job_id,
                            serialized_dag=self._buildSerializedDag(),
                            owner="owner@example.com",
                            cluster_id=self.cluster_id,
                            status=status,
                            last_action_ts=func.now(),
                        )
                    )

                delete_stream = _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(job_id)))
                await self.server.async_deleteJob(delete_stream)
                self.assertEqual(
                    delete_stream.response,
                    flow_server_pb2.DeleteJobResponse(job_id=str(job_id)),
                )

                status_stream = _UnaryStream(
                    flow_server_pb2.GetJobStatusRequest(job_id=str(job_id))
                )
                with self.assertRaises(GRPCError) as ctx:
                    await self.server.async_getJobStatus(status_stream)
                self.assertEqual(ctx.exception.status, Status.NOT_FOUND)

        list_stream = _UnaryStream(flow_server_pb2.ListRequest())
        await self.server.async_listJobs(list_stream)
        self.assertEqual([job.job_id for job in list_stream.response.jobs], [str(active_job_id)])

    async def test_listReturnsOnlyActiveJobs(self) -> None:
        dag = self._buildValidDag()
        serialized = base64.b64encode(dag.SerializeToString()).decode("ascii")
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabFlowJobs).values(
                    serialized_dag=serialized,
                    owner="active-owner",
                    cluster_id=self.cluster_id,
                    status="STARTED",
                    job_type="ASYNCHRONOUS",
                    bridge_ingress_link_ref="injector-ref-1",
                )
            )
            await session.execute(
                insert(TabFlowJobs).values(
                    serialized_dag=serialized,
                    owner="terminal-owner",
                    cluster_id=self.cluster_id,
                    status="FAILED",
                    job_type="ASYNCHRONOUS",
                    )
                )

        stream = _UnaryStream(flow_server_pb2.ListRequest(include_terminal=False))
        await self.server.async_listJobs(stream)
        self.assertIsNotNone(stream.response)
        self.assertEqual(len(stream.response.jobs), 1)
        self.assertEqual(stream.response.jobs[0].owner, "active-owner")
        self.assertEqual(stream.response.jobs[0].status, flow_server_pb2.JOB_STATUS_STARTED)
        self.assertEqual(stream.response.jobs[0].injector_link_ref, "injector-ref-1")

    async def test_listIncludesTerminalJobsWhenRequested(self) -> None:
        dag = self._buildValidDag()
        serialized = base64.b64encode(dag.SerializeToString()).decode("ascii")
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabFlowJobs).values(
                    serialized_dag=serialized,
                    owner="active-owner",
                    cluster_id=self.cluster_id,
                    status="STARTED",
                    job_type="ASYNCHRONOUS",
                    bridge_ingress_link_ref="injector-ref-1",
                )
            )
            await session.execute(
                insert(TabFlowJobs).values(
                    serialized_dag=serialized,
                    owner="terminal-owner",
                    cluster_id=self.cluster_id,
                    status="FAILED",
                    job_type="ASYNCHRONOUS",
                )
            )

        stream = _UnaryStream(flow_server_pb2.ListRequest(include_terminal=True))
        await self.server.async_listJobs(stream)
        self.assertIsNotNone(stream.response)
        self.assertEqual(len(stream.response.jobs), 2)
        owners = {job.owner for job in stream.response.jobs}
        self.assertEqual(owners, {"active-owner", "terminal-owner"})

    async def test_injectMessageRejectsNonStartedJob(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = self._buildValidDag()
        async with self.Session.begin() as session:
            row = (
                await session.execute(
                    insert(TabFlowJobs)
                    .values(
                        serialized_dag=base64.b64encode(dag.SerializeToString()).decode("ascii"),
                        owner="owner@example.com",
                        cluster_id=self.cluster_id,
                        status="CREATED",
                        job_type="ASYNCHRONOUS",
                        bridge_ingress_link_ref="injector-ref",
                    )
                    .returning(TabFlowJobs.id)
                )
            ).one()
        (job_id,) = row
        request = flow_server_pb2.InjectMessageRequest(job_id=str(job_id))
        request.message.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="type.googleapis.com/test.Message",
            )
        )
        request.message.payload = b"abc"

        stream = _Stream(request)
        with self.assertRaises(GRPCError) as caught:
            await self.server.async_injectMessage(stream)
        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)

    async def test_injectMessageRejectsSynchronousJob(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        dag = self._buildValidDag()
        async with self.Session.begin() as session:
            row = (
                await session.execute(
                    insert(TabFlowJobs)
                    .values(
                        serialized_dag=base64.b64encode(dag.SerializeToString()).decode("ascii"),
                        owner="owner@example.com",
                        cluster_id=self.cluster_id,
                        status="STARTED",
                        job_type="SYNCHRONOUS",
                        bridge_ingress_link_ref="injector-ref",
                    )
                    .returning(TabFlowJobs.id)
                )
            ).one()
        (job_id,) = row
        request = flow_server_pb2.InjectMessageRequest(job_id=str(job_id))
        request.message.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="type.googleapis.com/test.Message",
            )
        )
        request.message.payload = b"abc"

        stream = _Stream(request)
        with self.assertRaises(GRPCError) as caught:
            await self.server.async_injectMessage(stream)
        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)

    async def test_injectMessageCallsOpnetManagerForStartedAsyncJob(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        opnet_manager = AsyncMock()
        opnet_manager.InjectMessageIntoLink.return_value = opnet_controller_pb2.OpNetInjectMessageIntoLinkResponse(
            result=opnet_types_pb2.Result(ok=True, message="injected")
        )
        service = FlowServerService(
            session_maker=self.Session,
            cluster_id=self.cluster_id,
            opnet_manager_client=opnet_manager,
            executor_control_client=self._executor_control_client,
            enableCreateLoop=False,
        )
        try:
            dag = self._buildValidDag()
            async with self.Session.begin() as session:
                row = (
                    await session.execute(
                        insert(TabFlowJobs)
                        .values(
                            serialized_dag=base64.b64encode(dag.SerializeToString()).decode("ascii"),
                            owner="owner@example.com",
                            cluster_id=self.cluster_id,
                            status="STARTED",
                            job_type="ASYNCHRONOUS",
                            bridge_ingress_link_ref="prod://injector-link-ref",
                        )
                        .returning(TabFlowJobs.id)
                    )
                ).one()
            (job_id,) = row

            request = flow_server_pb2.InjectMessageRequest(job_id=str(job_id))
            request.message.payload_type.CopyFrom(
                opnet_types_pb2.OpNetPayloadType(
                    serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                    type_url="type.googleapis.com/test.Message",
                )
            )
            request.message.payload = b"hello"
            stream = _Stream(request)

            await service.async_injectMessage(stream)
            self.assertTrue(stream.response.accepted)
            self.assertEqual(stream.response.details, "injected")
            opnet_manager.InjectMessageIntoLink.assert_awaited_once()
            called_request = opnet_manager.InjectMessageIntoLink.await_args.args[0]
            self.assertEqual(called_request.producer_handle, "prod://injector-link-ref")
            self.assertEqual(called_request.cluster_id, str(self.cluster_id))
            # Flow Server chooses the message's id, a canonical UUID string
            # OpNet Manager accepts and enqueues under.
            self.assertEqual(str(uuid.UUID(called_request.message_id)), called_request.message_id)
        finally:
            await service.async_close()

    async def _async_insertInjectionJob(
        self,
        *,
        status: str,
        jobType: str | None,
        producerHandle: str | None,
        appId: str | None,
        clusterId: uuid.UUID | None = None,
    ) -> uuid.UUID:
        dag = self._buildValidDag()
        async with self.Session.begin() as session:
            (jobId,) = (
                await session.execute(
                    insert(TabFlowJobs)
                    .values(
                        serialized_dag=base64.b64encode(dag.SerializeToString()).decode("ascii"),
                        owner="owner@example.com",
                        cluster_id=clusterId or self.cluster_id,
                        status=status,
                        job_type=jobType,
                        app_id=appId,
                        bridge_ingress_link_ref=producerHandle,
                    )
                    .returning(TabFlowJobs.id)
                )
            ).one()
        return jobId

    async def _async_getJobInjectionMetadata(
        self, jobId: str
    ) -> flow_server_pb2.GetJobInjectionMetadataResponse:
        stream = _UnaryStream(flow_server_pb2.GetJobInjectionMetadataRequest(job_id=jobId))
        await self.server.async_getJobInjectionMetadata(stream)
        self.assertIsNotNone(stream.response)
        return stream.response

    async def test_getJobInjectionMetadataReturnsStartedAsyncJobOverGrpc(self) -> None:
        # Through the real client, a real grpclib server over UDS and the real
        # service, so the RPC name, adapter and client method are all proven.
        appId = f"app-{uuid.uuid4().hex[:8]}"
        jobId = await self._async_insertInjectionJob(
            status="STARTED",
            jobType="ASYNCHRONOUS",
            producerHandle="prod://injector-link-ref",
            appId=appId,
        )
        udsPath = os.path.join(tempfile.gettempdir(), f"flow-server-inject-meta-{uuid.uuid4().hex}.sock")
        grpcServer = Server([self.server])
        await NetTarget.parseTarget(udsPath).withUdsMode(0o666).async_bindGrpclibServer(grpcServer)
        try:
            client = FlowServerClient(target=f"unix://{udsPath}")
            response = await client.async_getJobInjectionMetadata(
                flow_server_pb2.GetJobInjectionMetadataRequest(job_id=str(jobId))
            )
            with self.assertRaises(FlowServerClientRpcError) as caught:
                await client.async_getJobInjectionMetadata(
                    flow_server_pb2.GetJobInjectionMetadataRequest(job_id=str(uuid.uuid4()))
                )
        finally:
            grpcServer.close()
            await grpcServer.wait_closed()
            try:
                os.unlink(udsPath)
            except FileNotFoundError:
                pass
        self.assertEqual(response.job_id, str(jobId))
        self.assertEqual(response.job_type, "ASYNCHRONOUS")
        self.assertEqual(response.cluster_id, str(self.cluster_id))
        self.assertEqual(response.producer_handle, "prod://injector-link-ref")
        self.assertEqual(response.status, "STARTED")
        self.assertEqual(response.app_id, appId)
        self.assertEqual(caught.exception.rpcName, "GetJobInjectionMetadata")
        self.assertEqual(caught.exception.status, str(Status.NOT_FOUND))

    async def test_getJobInjectionMetadataReturnsSynchronousJobWithItsType(self) -> None:
        appId = f"app-{uuid.uuid4().hex[:8]}"
        jobId = await self._async_insertInjectionJob(
            status="STARTED",
            jobType="SYNCHRONOUS",
            producerHandle="prod://sync-ingress",
            appId=appId,
        )
        response = await self._async_getJobInjectionMetadata(str(jobId))
        self.assertEqual(response.job_id, str(jobId))
        self.assertEqual(response.job_type, "SYNCHRONOUS")
        self.assertEqual(response.status, "STARTED")
        self.assertEqual(response.producer_handle, "prod://sync-ingress")
        self.assertEqual(response.app_id, appId)
        self.assertEqual(response.cluster_id, str(self.cluster_id))

    async def test_getJobInjectionMetadataReturnsJobWithoutHandleAsStored(self) -> None:
        # Status and handle are not checked: a CREATED job with no handle and
        # no app id is answered with both empty, not refused.
        jobId = await self._async_insertInjectionJob(
            status="CREATED",
            jobType="ASYNCHRONOUS",
            producerHandle=None,
            appId=None,
        )
        response = await self._async_getJobInjectionMetadata(str(jobId))
        self.assertEqual(response.job_id, str(jobId))
        self.assertEqual(response.job_type, "ASYNCHRONOUS")
        self.assertEqual(response.status, "CREATED")
        self.assertEqual(response.producer_handle, "")
        self.assertEqual(response.app_id, "")

    async def test_getJobInjectionMetadataRejectsAbsentJob(self) -> None:
        with self.assertRaises(GRPCError) as caught:
            await self._async_getJobInjectionMetadata(str(uuid.uuid4()))
        self.assertEqual(caught.exception.status, Status.NOT_FOUND)

    async def test_getJobInjectionMetadataRejectsMalformedJobId(self) -> None:
        for rawJobId in ("", "not-a-uuid"):
            with self.subTest(rawJobId=rawJobId):
                with self.assertRaises(GRPCError) as caught:
                    await self._async_getJobInjectionMetadata(rawJobId)
                self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)

    async def test_getJobInjectionMetadataRejectsJobOfAnotherCluster(self) -> None:
        otherClusterId = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabClusters).values(
                    id=otherClusterId,
                    name=f"cluster-{otherClusterId.hex[:8]}",
                )
            )
        jobId = await self._async_insertInjectionJob(
            status="STARTED",
            jobType="ASYNCHRONOUS",
            producerHandle="prod://other-cluster",
            appId=None,
            clusterId=otherClusterId,
        )
        with self.assertRaises(GRPCError) as caught:
            await self._async_getJobInjectionMetadata(str(jobId))
        self.assertEqual(caught.exception.status, Status.NOT_FOUND)

    async def test_getJobInjectionMetadataMapsDatabaseErrorToInternal(self) -> None:
        jobId = await self._async_insertInjectionJob(
            status="STARTED",
            jobType="ASYNCHRONOUS",
            producerHandle="prod://injector-link-ref",
            appId=None,
        )

        def _shouldRaise(statement):
            if getattr(statement, "__visit_name__", "") == "select":
                return DBAPIError("stmt", {}, Exception("boom"), False, False)
            return None

        with self._patchAsyncSessionExecute(_shouldRaise):
            with self.assertRaises(GRPCError) as caught:
                await self._async_getJobInjectionMetadata(str(jobId))
        self.assertEqual(caught.exception.status, Status.INTERNAL)

    async def test_submitJobRejectsInvalidArguments(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        requests = [
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag_pb2.Dag().SerializeToString(),
            ),
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id="",
                serialized_dag=dag_pb2.Dag().SerializeToString(),
            ),
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id="not-a-uuid",
                serialized_dag=dag_pb2.Dag().SerializeToString(),
            ),
        ]
        for request in requests:
            with self.subTest(request=request):
                submit_stream = _Stream(request)
                with self.assertRaises(GRPCError) as ctx:
                    await self.server.async_submitJob(submit_stream)
                self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_submitJobHandlesDbapiError(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                app_id="app.example",
                serialized_dag=self._buildSynchronousDag().SerializeToString(),
            )
        )

        def _should_raise(statement):
            if self._isInsertInto(statement, TabFlowJobs):
                return DBAPIError("stmt", {}, Exception("boom"), False, False)
            return None

        with self._patchAsyncSessionExecute(_should_raise):
            with self.assertRaises(GRPCError) as ctx:
                await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INTERNAL)

    async def test_submitJobHandlesIntegrityError(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        submit_stream = _Stream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                app_id="app.example",
                serialized_dag=self._buildSynchronousDag().SerializeToString(),
            )
        )

        def _should_raise(statement):
            if self._isInsertInto(statement, TabFlowJobs):
                return IntegrityError("stmt", {}, Exception("boom"))
            return None

        with self._patchAsyncSessionExecute(_should_raise):
            with self.assertRaises(GRPCError) as ctx:
                await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)

    async def test_submitJobNamesNoJobWhenTheAppIdIsInUse(self) -> None:
        def _request() -> flow_server_pb2.SubmitJobRequest:
            return flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                app_id="app.example",
                serialized_dag=self._buildSynchronousDag().SerializeToString(),
            )

        firstStream = _UnaryStream(_request())
        await self.server.async_submitJob(firstStream)
        firstJobId = firstStream.response.job_id

        # The error text is what the fallback reads, so the index name goes in
        # the inner exception, the way PostgreSQL reports it.
        def _should_raise(statement):
            if self._isInsertInto(statement, TabFlowJobs):
                return IntegrityError(
                    "stmt",
                    {},
                    Exception(
                        "duplicate key value violates unique constraint "
                        '"tab_flow_jobs_cluster_id_app_id_non_terminal_uk"'
                    ),
                )
            return None

        with self._patchAsyncSessionExecute(_should_raise):
            with self.assertRaises(GRPCError) as ctx:
                await self.server.async_submitJob(_UnaryStream(_request()))
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(
            ctx.exception.message,
            "app id 'app.example' already has an active job in this cluster",
        )
        self.assertNotIn(firstJobId, ctx.exception.message)

    async def test_submitJobFindsTheAppIdIndexThroughTheAsyncpgCause(self) -> None:
        def _request() -> flow_server_pb2.SubmitJobRequest:
            return flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                app_id="app.example",
                serialized_dag=self._buildSynchronousDag().SerializeToString(),
            )

        firstStream = _UnaryStream(_request())
        await self.server.async_submitJob(firstStream)
        firstJobId = firstStream.response.job_id

        # The shape SQLAlchemy's asyncpg adapter produces: its exception is
        # `exc.orig`, and asyncpg's `UniqueViolationError` is its cause. The
        # text names no index, so only `constraint_name` can match.
        def _should_raise(statement):
            if self._isInsertInto(statement, TabFlowJobs):
                cause = asyncpg.exceptions.UniqueViolationError(
                    "duplicate key value violates unique constraint"
                )
                cause.constraint_name = (
                    "tab_flow_jobs_cluster_id_app_id_non_terminal_uk"
                )
                adapterError = Exception(
                    "duplicate key value violates unique constraint"
                )
                adapterError.__cause__ = cause
                return IntegrityError("stmt", {}, adapterError)
            return None

        with self._patchAsyncSessionExecute(_should_raise):
            with self.assertRaises(GRPCError) as ctx:
                await self.server.async_submitJob(_UnaryStream(_request()))
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(
            ctx.exception.message,
            "app id 'app.example' already has an active job in this cluster",
        )
        self.assertNotIn(firstJobId, ctx.exception.message)

    async def test_submitJobReturnsTheJobWhenItsTokenHoldsTheAppId(self) -> None:
        tokenId = uuid.uuid4()
        securityController = _ReAdmittingSecurityControllerClient(tokenId)
        server = FlowServerService(
            session_maker=self.Session,
            cluster_id=self.cluster_id,
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
            enableCreateLoop=False,
            securityControllerClient=securityController,
            clusterDefaultWorkloadIdentity=(
                f"service:default@{uuid.uuid4()}-workloads.lumesof.dev"
            ),
        )
        self.addAsyncCleanup(server.async_close)

        def _request() -> flow_server_pb2.SubmitJobRequest:
            return flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                app_id="app.example",
                serialized_dag=self._buildSynchronousDag().SerializeToString(),
                capability_token="opaque-token",
            )

        firstStream = _UnaryStream(_request())
        await server.async_submitJob(firstStream)
        firstJobId = firstStream.response.job_id

        def _should_raise(statement):
            if self._isInsertInto(statement, TabFlowJobs):
                return IntegrityError(
                    "stmt",
                    {},
                    Exception(
                        "duplicate key value violates unique constraint "
                        '"tab_flow_jobs_cluster_id_app_id_non_terminal_uk"'
                    ),
                )
            return None

        secondStream = _UnaryStream(_request())
        with self._patchAsyncSessionExecute(_should_raise):
            await server.async_submitJob(secondStream)
        self.assertEqual(secondStream.response.job_id, firstJobId)
        self.assertEqual(securityController.releasedTokenIds, [])

    async def test_submitJobReleasesNothingWhenTheTokenLookupFails(self) -> None:
        tokenId = uuid.uuid4()
        securityController = _ReAdmittingSecurityControllerClient(tokenId)
        server = FlowServerService(
            session_maker=self.Session,
            cluster_id=self.cluster_id,
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
            enableCreateLoop=False,
            securityControllerClient=securityController,
            clusterDefaultWorkloadIdentity=(
                f"service:default@{uuid.uuid4()}-workloads.lumesof.dev"
            ),
        )
        self.addAsyncCleanup(server.async_close)

        # The insert reports the app id index, and the lookup of the token's
        # own row then fails. The token may have a job, so nothing is released.
        def _should_raise(statement):
            if self._isInsertInto(statement, TabFlowJobs):
                return IntegrityError(
                    "stmt",
                    {},
                    Exception(
                        "duplicate key value violates unique constraint "
                        '"tab_flow_jobs_cluster_id_app_id_non_terminal_uk"'
                    ),
                )
            if getattr(statement, "__visit_name__", "") == "select" and (
                "tab_flow_jobs.capability_token_id =" in str(statement)
            ):
                return OperationalError("stmt", {}, Exception("connection lost"))
            return None

        stream = _UnaryStream(
            flow_server_pb2.SubmitJobRequest(
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                app_id="app.example",
                serialized_dag=self._buildSynchronousDag().SerializeToString(),
                capability_token="opaque-token",
            )
        )
        with self._patchAsyncSessionExecute(_should_raise):
            with self.assertRaises(GRPCError) as ctx:
                await server.async_submitJob(stream)
        self.assertEqual(ctx.exception.status, Status.UNAVAILABLE)
        self.assertEqual(securityController.releasedTokenIds, [])

    async def test_submitJobRejectsMissingPayload(self) -> None:
        class _Stream:
            def __init__(self):
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return None

            async def async_sendMessage(self, response):
                self.response = response

        submit_stream = _Stream()
        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_submitJob(submit_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_getJobStatusRejectsInvalidJobId(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        bad_stream = _Stream(
            flow_server_pb2.GetJobStatusRequest(job_id="not-a-uuid")
        )
        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_getJobStatus(bad_stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_getJobStatusReturnsStoredStatus(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        status_map = {
            "SUBMITTED": flow_server_pb2.JOB_STATUS_SUBMITTED,
            "CREATED": flow_server_pb2.JOB_STATUS_CREATED,
            "READY": flow_server_pb2.JOB_STATUS_CREATED,
            "STARTED": flow_server_pb2.JOB_STATUS_STARTED,
            "FINISHED": flow_server_pb2.JOB_STATUS_FINISHED,
            "FAILED": flow_server_pb2.JOB_STATUS_FAILED,
            "CANCEL_PENDING": flow_server_pb2.JOB_STATUS_CANCEL_PENDING,
            "CANCELLED": flow_server_pb2.JOB_STATUS_CANCELLED,
        }
        job_ids: dict[str, uuid.UUID] = {}
        async with self.Session.begin() as session:
            for status in status_map:
                job_id = uuid.uuid4()
                job_ids[status] = job_id
                await session.execute(
                    insert(TabFlowJobs).values(
                        id=job_id,
                        serialized_dag=self._buildSerializedDag(),
                        owner="owner@example.com",
                        cluster_id=self.cluster_id,
                        status=status,
                        last_action_ts=func.now(),
                    )
                )

        for status, expected in status_map.items():
            job_id = job_ids[status]
            status_stream = _Stream(
                flow_server_pb2.GetJobStatusRequest(job_id=str(job_id))
            )
            await self.server.async_getJobStatus(status_stream)
            self.assertEqual(status_stream.response.job_id, str(job_id))
            self.assertEqual(status_stream.response.status, expected)
            self.assertTrue(status_stream.response.updated_at.seconds > 0)

    async def test_getJobStatusReturnsMessageAndUpdatedAt(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        job_id = uuid.uuid4()
        updated_at = datetime.utcnow().replace(microsecond=0)
        message = "Cancelled by user request"
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabFlowJobs).values(
                    id=job_id,
                    serialized_dag=self._buildSerializedDag(),
                    owner="owner@example.com",
                    cluster_id=self.cluster_id,
                    status="CANCELLED",
                    last_action_ts=updated_at,
                    job_termination_reason=message,
                )
            )

        status_stream = _Stream(
            flow_server_pb2.GetJobStatusRequest(job_id=str(job_id))
        )
        await self.server.async_getJobStatus(status_stream)

        expected_timestamp = timestamp_pb2.Timestamp()
        expected_timestamp.FromDatetime(updated_at)
        self.assertEqual(
            status_stream.response,
            flow_server_pb2.GetJobStatusResponse(
                job_id=str(job_id),
                status=flow_server_pb2.JOB_STATUS_CANCELLED,
                message=message,
                updated_at=expected_timestamp,
            ),
        )

    async def test_getJobStatusHandlesDbapiError(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        job_id = uuid.uuid4()
        status_stream = _Stream(
            flow_server_pb2.GetJobStatusRequest(job_id=str(job_id))
        )

        def _should_raise(statement):
            if getattr(statement, "__visit_name__", "") == "select":
                return DBAPIError("stmt", {}, Exception("boom"), False, False)
            return None

        with self._patchAsyncSessionExecute(_should_raise):
            with self.assertRaises(GRPCError) as ctx:
                await self.server.async_getJobStatus(status_stream)
        self.assertEqual(ctx.exception.status, Status.INTERNAL)

    async def test_startJobRejectsMissingJobId(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        stream = _Stream(flow_server_pb2.StartJobRequest())
        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_startJob(stream)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

    async def test_cancelJobAndMaintainRespond(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        job_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabFlowJobs).values(
                    id=job_id,
                    serialized_dag=self._buildSerializedDag(),
                    owner="owner@example.com",
                    cluster_id=self.cluster_id,
                    status="SUBMITTED",
                    last_action_ts=func.now(),
                )
            )
        cancel_stream = _Stream(
            flow_server_pb2.CancelJobRequest(job_id=str(job_id), reason="user requested cancellation")
        )
        await self.server.async_cancelJob(cancel_stream)
        self.assertEqual(
            cancel_stream.response,
            flow_server_pb2.CancelJobResponse(job_id=str(job_id)),
        )

        maintain_stream = _Stream(flow_server_pb2.MaintainRequest())
        await self.server.async_maintain(maintain_stream)
        self.assertEqual(
            maintain_stream.response,
            flow_server_pb2.MaintainResponse(
                accepted=False,
                details="reconcile=false is not supported",
            ),
        )

    async def test_cancelJobRejectsTerminalStates(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        for status in ("FINISHED", "FAILED"):
            with self.subTest(status=status):
                job_id = uuid.uuid4()
                async with self.Session.begin() as session:
                    await session.execute(
                        insert(TabFlowJobs).values(
                            id=job_id,
                            serialized_dag=self._buildSerializedDag(),
                            owner="owner@example.com",
                            cluster_id=self.cluster_id,
                            status=status,
                            last_action_ts=func.now(),
                        )
                    )
                stream = _Stream(flow_server_pb2.CancelJobRequest(job_id=str(job_id), reason="cancel"))
                with self.assertRaises(GRPCError) as ctx:
                    await self.server.async_cancelJob(stream)
                self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)

    async def test_cancelJobNotFound(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        stream = _Stream(flow_server_pb2.CancelJobRequest(job_id=str(uuid.uuid4()), reason="cancel"))
        with self.assertRaises(GRPCError) as ctx:
            await self.server.async_cancelJob(stream)
        self.assertEqual(ctx.exception.status, Status.NOT_FOUND)

    async def test_cancelJobIdempotentForCancelledAndPending(self) -> None:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        for status in ("CANCELLED", "CANCEL_PENDING"):
            with self.subTest(status=status):
                job_id = uuid.uuid4()
                async with self.Session.begin() as session:
                    await session.execute(
                        insert(TabFlowJobs).values(
                            id=job_id,
                            serialized_dag=self._buildSerializedDag(),
                            owner="owner@example.com",
                            cluster_id=self.cluster_id,
                            status=status,
                            last_action_ts=func.now(),
                        )
                    )
                stream = _Stream(flow_server_pb2.CancelJobRequest(job_id=str(job_id), reason="cancel"))
                await self.server.async_cancelJob(stream)
                self.assertEqual(stream.response, flow_server_pb2.CancelJobResponse(job_id=str(job_id)))

    async def test_createLoopEnabledByDefault(self) -> None:
        service = FlowServerService(
            session_maker=self.Session,
            cluster_id=self.cluster_id,
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
        )
        self.addAsyncCleanup(service.async_close)
        self.assertIsNotNone(service._createLoopTask)

    async def test_requestRpcLogsIncludeStructuredFields(self) -> None:
        jobId = uuid.uuid4()
        updatedAt = timestamp_pb2.Timestamp()
        updatedAt.GetCurrentTime()
        injectRequest = flow_server_pb2.InjectMessageRequest(job_id=str(jobId))
        injectRequest.message.payload_type.type_url = "lumecode.test.Message"
        injectRequest.message.payload = b"payload"
        injectRequest.message.message_context.trace_id = "trace-123"

        with _captureFlowServerLogs() as captureHandler:
            with patch.object(
                self.server,
                "_async_submitJob",
                AsyncMock(return_value=str(jobId)),
            ):
                submitStream = _UnaryStream(
                    flow_server_pb2.SubmitJobRequest(
                        app_id=f"app-{uuid.uuid4().hex[:8]}",
                        owner="owner@example.com",
                        cluster_id=str(self.cluster_id),
                    )
                )
                await self.server.async_submitJob(submitStream)

            with patch.object(
                self.server,
                "_async_startJob",
                AsyncMock(return_value=None),
            ):
                startStream = _UnaryStream(flow_server_pb2.StartJobRequest(job_id=str(jobId)))
                await self.server.async_startJob(startStream)

            with patch.object(
                self.server,
                "_async_markCancelRequested",
                AsyncMock(return_value=str(jobId)),
            ):
                cancelStream = _UnaryStream(
                    flow_server_pb2.CancelJobRequest(job_id=str(jobId), reason="cancel")
                )
                await self.server.async_cancelJob(cancelStream)

            with patch.object(
                self.server,
                "_async_getJobStatus",
                AsyncMock(return_value=(flow_server_pb2.JOB_STATUS_CREATED, "", updatedAt)),
            ):
                statusStream = _UnaryStream(
                    flow_server_pb2.GetJobStatusRequest(job_id=str(jobId))
                )
                await self.server.async_getJobStatus(statusStream)

            with patch.object(
                self.server,
                "_async_injectMessage",
                AsyncMock(
                    return_value=flow_server_pb2.InjectMessageResponse(
                        accepted=True,
                        details="ok",
                    )
                ),
            ):
                injectStream = _UnaryStream(injectRequest)
                await self.server.async_injectMessage(injectStream)

        recordsByEvent = {
            record.__dict__.get(lumesof_logging.EVENT): record
            for record in captureHandler.records
            if lumesof_logging.EVENT in record.__dict__
        }

        submitReceivedRecord = recordsByEvent["lumeflow.flow.submit_job.received"]
        self.assertEqual(
            submitReceivedRecord.__dict__[lumesof_logging.RPC_METHOD],
            "SubmitJob",
        )
        self.assertEqual(
            submitReceivedRecord.__dict__[lumesof_logging.LUMESOF_CLUSTER_ID],
            str(self.cluster_id),
        )
        self.assertEqual(
            submitReceivedRecord.__dict__[lumesof_logging.LUMESOF_OWNER],
            "owner@example.com",
        )

        submitCompletedRecord = recordsByEvent["lumeflow.flow.submit_job.completed"]
        self.assertEqual(
            submitCompletedRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(jobId),
        )

        startCompletedRecord = recordsByEvent["lumeflow.flow.start_job.completed"]
        self.assertEqual(startCompletedRecord.__dict__[lumesof_logging.RPC_METHOD], "StartJob")
        self.assertEqual(
            startCompletedRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(jobId),
        )
        self.assertEqual(
            startCompletedRecord.__dict__[lumesof_logging.LUMESOF_CLUSTER_ID],
            str(self.cluster_id),
        )

        cancelCompletedRecord = recordsByEvent["lumeflow.flow.cancel_job.completed"]
        self.assertEqual(cancelCompletedRecord.__dict__[lumesof_logging.RPC_METHOD], "CancelJob")
        self.assertEqual(
            cancelCompletedRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(jobId),
        )

        statusCompletedRecord = recordsByEvent["lumeflow.flow.get_job_status.completed"]
        self.assertEqual(
            statusCompletedRecord.__dict__[lumesof_logging.RPC_METHOD],
            "GetJobStatus",
        )
        self.assertEqual(
            statusCompletedRecord.__dict__[lumesof_logging.LUMESOF_JOB_STATUS],
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        injectCompletedRecord = recordsByEvent["lumeflow.flow.inject_message.completed"]
        self.assertEqual(
            injectCompletedRecord.__dict__[lumesof_logging.RPC_METHOD],
            "InjectMessage",
        )
        self.assertEqual(
            injectCompletedRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(jobId),
        )
        self.assertEqual(
            injectCompletedRecord.__dict__[lumesof_logging.TRACE_ID],
            "trace-123",
        )


class FlowServerCreateFlowJobTests(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.pool").setLevel(logging.WARNING)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )
        root_logger = logging.getLogger()
        if not root_logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
            root_logger.addHandler(handler)
        root_logger.setLevel(logging.INFO)
        for handler in root_logger.handlers:
            handler.setLevel(logging.INFO)
        logging.getLogger("lumecode.actgraph.runtime.v1.flow_server.flow_server").setLevel(logging.INFO)

        if _TEST_CI is None:
            raise RuntimeError("Test DB was not initialized in setUpModule.")
        cls.test_ci = _TEST_CI
        _truncatePublicTables(cls.test_ci)

    @classmethod
    def tearDownClass(cls):
        _truncatePublicTables(cls.test_ci)

    async def asyncSetUp(self):
        await self.async_setUp()

    async def async_setUp(self):
        self.cluster_id = uuid.uuid4()
        self.engine = create_async_engine(
            self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            async_creator=self.__class__.test_ci.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        self.Session = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabClusters).values(
                    id=self.cluster_id,
                    name=f"cluster-{self.cluster_id.hex[:8]}",
                )
            )
        substrate_manager_uds_path = os.path.join(
            tempfile.gettempdir(), f"flow-server-substrate-manager-{uuid.uuid4().hex}.sock"
        )
        self._substrate_manager_uds_path = substrate_manager_uds_path
        try:
            os.unlink(substrate_manager_uds_path)
        except FileNotFoundError:
            pass
        self._substrate_manager_service = _FakeSubstrateManagerService()
        self._substrate_manager_server = Server([self._substrate_manager_service])
        await NetTarget.parseTarget(substrate_manager_uds_path).withUdsMode(0o666).async_bindGrpclibServer(
            self._substrate_manager_server
        )
        substrate_node_uds_path = os.path.join(
            tempfile.gettempdir(), f"flow-server-substrate-node-{uuid.uuid4().hex}.sock"
        )
        self._substrate_node_uds_path = substrate_node_uds_path
        try:
            os.unlink(substrate_node_uds_path)
        except FileNotFoundError:
            pass
        self._substrate_node_service = _FakeSubstrateNodeService()
        self._substrate_node_server = Server([self._substrate_node_service])
        await NetTarget.parseTarget(substrate_node_uds_path).withUdsMode(0o666).async_bindGrpclibServer(
            self._substrate_node_server
        )
        substrateConfig = _buildSubstrateConfig(
            managerTarget=f"unix://{substrate_manager_uds_path}",
            nodeTarget=f"unix://{substrate_node_uds_path}",
            pendingAckMaxDurationMillis=60_000,
        )
        self._opnet_node_collection = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase="OPERATORS",
            substrateConfig=substrateConfig,
        )
        self._opnet_link_collection = OpNetLinkCollection(
            cluster_id=self.cluster_id,
            usecase="OPERATORS",
            substrateConfig=substrateConfig,
        )
        self._opnet_controller_collection = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase="OPERATORS",
            substrateConfig=substrateConfig,
            node_collection=self._opnet_node_collection,
            link_collection=self._opnet_link_collection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        self._opnet_manager_service = OpNetManagerService(
            controller_collection=self._opnet_controller_collection,
            controller_session_maker=self.Session,
        )
        uds_path = os.path.join(tempfile.gettempdir(), f"opnet-manager-{uuid.uuid4().hex}.sock")
        self._opnet_uds_path = uds_path
        try:
            os.unlink(uds_path)
        except FileNotFoundError:
            pass
        self._opnet_server = Server([self._opnet_manager_service])
        await NetTarget.parseTarget(uds_path).withUdsMode(0o666).async_bindGrpclibServer(
            self._opnet_server
        )
        self._opnet_channel = Channel(path=uds_path)
        # The real manager: CreateNodes answers each node's bind token and
        # GetNodeBindToken serves it again (substrate design §16), both from the
        # substrate manager below it; every launch needs a token.
        self._opnet_manager_client = opnet_controller_grpc.OpNetManagerServiceStub(self._opnet_channel)
        self._executor_service = ExecutorControlService(
            _InMemoryWorkloadExecutorController(),
            session_maker=self.Session,
        )
        exec_uds_path = os.path.join(tempfile.gettempdir(), f"executor-control-{uuid.uuid4().hex}.sock")
        self._executor_uds_path = exec_uds_path
        try:
            os.unlink(exec_uds_path)
        except FileNotFoundError:
            pass
        self._executor_server = Server([self._executor_service])
        await NetTarget.parseTarget(exec_uds_path).withUdsMode(0o666).async_bindGrpclibServer(
            self._executor_server
        )
        self._executor_channel = Channel(path=exec_uds_path)
        self._executor_control_client = executor_control_service_grpc.ExecutorControlServiceStub(
            self._executor_channel
        )

    async def asyncTearDown(self):
        await self.async_tearDown()

    async def async_tearDown(self):
        if hasattr(self, "_substrate_manager_server"):
            self._substrate_manager_server.close()
            await self._substrate_manager_server.wait_closed()
        if hasattr(self, "_substrate_manager_uds_path") and os.path.exists(
            self._substrate_manager_uds_path
        ):
            try:
                os.unlink(self._substrate_manager_uds_path)
            except Exception:
                pass
        if hasattr(self, "_substrate_node_server"):
            self._substrate_node_server.close()
            await self._substrate_node_server.wait_closed()
        if hasattr(self, "_substrate_node_uds_path") and os.path.exists(self._substrate_node_uds_path):
            try:
                os.unlink(self._substrate_node_uds_path)
            except Exception:
                pass
        if hasattr(self, "_executor_service"):
            await self._executor_service.async_close()
        if hasattr(self, "_opnet_channel"):
            self._opnet_channel.close()
        if hasattr(self, "_opnet_server"):
            self._opnet_server.close()
            await self._opnet_server.wait_closed()
        if hasattr(self, "_opnet_uds_path") and os.path.exists(self._opnet_uds_path):
            try:
                os.unlink(self._opnet_uds_path)
            except Exception:
                pass
        if hasattr(self, "_executor_channel"):
            self._executor_channel.close()
        if hasattr(self, "_executor_server"):
            self._executor_server.close()
            await self._executor_server.wait_closed()
        if hasattr(self, "_executor_uds_path") and os.path.exists(self._executor_uds_path):
            try:
                os.unlink(self._executor_uds_path)
            except Exception:
                pass
        await self._opnet_controller_collection.async_close()
        await self.engine.dispose()

    def _buildDag(
        self,
        *,
        operator_name: str = "operator-1",
        image_url: str = "image://operator-1",
        include_operator: bool = True,
    ) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "create-job-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        if include_operator:
            payload_type = opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="lumecode.test.Message",
            )
            operator = dag.operators.add()
            operator.name = operator_name
            operator.image_url = image_url
            ingress_port = operator.ports.add()
            ingress_port.name = "in"
            ingress_port.direction = dag_pb2.Port.INGRESS
            ingress_port.payload_type.CopyFrom(payload_type)
            inject_link = dag.links.add()
            inject_link.name = "inject-link"
            inject_link.link_type = dag_pb2.Link.ASYNC_INJECTOR
            inject_link.ingress_operator = operator_name
            inject_link.ingress_port = "in"
            inject_link.payload_type.CopyFrom(payload_type)
            dag.dag_ingress.operator = operator_name
            dag.dag_ingress.port = "in"
        return dag

    def _buildSerializedDag(self, **kwargs) -> str:
        dag = self._buildDag(**kwargs)
        return base64.b64encode(dag.SerializeToString()).decode("ascii")

    def _buildSerializedDagWithLink(
        self,
        *,
        link_name: str = "link-1",
        egress_operator: str = "producer",
        ingress_operator: str = "consumer",
        egress_port: str = "out",
        ingress_port: str = "in",
        include_payload_type: bool = True,
        link_type: int = dag_pb2.Link.REGULAR,
    ) -> str:
        dag = dag_pb2.Dag()
        dag.name = "create-job-dag"
        payload_type = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )

        _injector_types = (dag_pb2.Link.SYNC_INJECTOR, dag_pb2.Link.ASYNC_INJECTOR)
        if link_type not in _injector_types:
            producer = dag.operators.add()
            producer.name = egress_operator
            producer.image_url = f"image://{egress_operator}"
            if link_type == dag_pb2.Link.REGULAR:
                # Add an INGRESS port so the ASYNC_INJECTOR below has a port to connect to.
                inject_port = producer.ports.add()
                inject_port.name = "inject-in"
                inject_port.direction = dag_pb2.Port.INGRESS
                inject_port.payload_type.CopyFrom(payload_type)
            producer_port = producer.ports.add()
            producer_port.name = egress_port
            producer_port.direction = dag_pb2.Port.EGRESS
            producer_port.payload_type.CopyFrom(payload_type)

        if link_type != dag_pb2.Link.SYNC_RETRIEVER:
            consumer = dag.operators.add()
            consumer.name = ingress_operator
            consumer.image_url = f"image://{ingress_operator}"
            consumer_port = consumer.ports.add()
            consumer_port.name = ingress_port
            consumer_port.direction = dag_pb2.Port.INGRESS
            consumer_port.payload_type.CopyFrom(payload_type)

        link = dag.links.add()
        link.name = link_name
        link.link_type = link_type
        if link_type not in _injector_types:
            link.egress_endpoints.add(port={"operator": egress_operator, "port": egress_port})
        if link_type != dag_pb2.Link.SYNC_RETRIEVER:
            link.ingress_operator = ingress_operator
            link.ingress_port = ingress_port
        if include_payload_type:
            link.payload_type.CopyFrom(payload_type)

        if link_type == dag_pb2.Link.REGULAR:
            # REGULAR dags need an ASYNC_INJECTOR to satisfy validate() and provide dag_ingress.
            inject_link = dag.links.add()
            inject_link.name = "inject-link"
            inject_link.link_type = dag_pb2.Link.ASYNC_INJECTOR
            inject_link.ingress_operator = egress_operator
            inject_link.ingress_port = "inject-in"
            inject_link.payload_type.CopyFrom(payload_type)
            dag.graph_type = dag_pb2.GraphType.ASYNC
            dag.dag_ingress.operator = egress_operator
            dag.dag_ingress.port = "inject-in"
        elif link_type in _injector_types:
            dag.graph_type = (
                dag_pb2.GraphType.ASYNC
                if link_type == dag_pb2.Link.ASYNC_INJECTOR
                else dag_pb2.GraphType.SYNC
            )
            dag.dag_ingress.operator = ingress_operator
            dag.dag_ingress.port = ingress_port
        else:
            # SYNC_RETRIEVER: intentionally no dag_ingress (used in rejection tests).
            dag.graph_type = dag_pb2.GraphType.SYNC

        return base64.b64encode(dag.SerializeToString()).decode("ascii")

    def _buildSerializedSynchronousDag(self) -> str:
        dag = dag_pb2.Dag()
        dag.name = "create-job-sync-dag"
        dag.graph_type = dag_pb2.GraphType.SYNC
        payload_type = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )

        operator = dag.operators.add()
        operator.name = "rpc-operator"
        operator.image_url = "image://rpc-operator"

        ingress_bridge = operator.ports.add()
        ingress_bridge.name = "rpc-in"
        ingress_bridge.direction = dag_pb2.Port.INGRESS
        ingress_bridge.payload_type.CopyFrom(payload_type)

        egress_bridge = operator.ports.add()
        egress_bridge.name = "rpc-out"
        egress_bridge.direction = dag_pb2.Port.EGRESS
        egress_bridge.payload_type.CopyFrom(payload_type)

        injector = dag.links.add()
        injector.name = "inject-link"
        injector.link_type = dag_pb2.Link.SYNC_INJECTOR
        injector.ingress_operator = operator.name
        injector.ingress_port = ingress_bridge.name
        injector.payload_type.CopyFrom(payload_type)

        deadend = dag.links.add()
        deadend.name = "deadend-link"
        deadend.link_type = dag_pb2.Link.SYNC_RETRIEVER
        deadend.egress_endpoints.add(port={"operator": operator.name, "port": egress_bridge.name})
        deadend.payload_type.CopyFrom(payload_type)

        dag.dag_ingress.operator = operator.name
        dag.dag_ingress.port = ingress_bridge.name
        dag.dag_egress.operator = operator.name
        dag.dag_egress.port = egress_bridge.name
        return base64.b64encode(dag.SerializeToString()).decode("ascii")

    def _buildSerializedScatterGatherDagWithGathererSublink(self) -> str:
        dag = dag_pb2.Dag()
        dag.name = "create-job-scatter-gather-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        payload_type = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.ScatterGatherMessage",
        )

        scatterer = dag.operators.add()
        scatterer.name = "Scatterer"
        scatterer.image_url = "image://scatterer"
        scatterer_ingress = scatterer.ports.add()
        scatterer_ingress.name = "in"
        scatterer_ingress.direction = dag_pb2.Port.INGRESS
        scatterer_ingress.payload_type.CopyFrom(payload_type)
        scatterer_port = scatterer.scatter_ports.add()
        scatterer_port.name = "fanout"
        scatterer_subport = scatterer_port.egress_subports.add()
        scatterer_subport.name = "left"
        scatterer_subport.payload_type.CopyFrom(payload_type)

        bridge = dag.operators.add()
        bridge.name = "Bridge"
        bridge.image_url = "image://bridge"
        bridge_ingress = bridge.ports.add()
        bridge_ingress.name = "left_in"
        bridge_ingress.direction = dag_pb2.Port.INGRESS
        bridge_ingress.payload_type.CopyFrom(payload_type)
        bridge_egress = bridge.ports.add()
        bridge_egress.name = "left_out"
        bridge_egress.direction = dag_pb2.Port.EGRESS
        bridge_egress.payload_type.CopyFrom(payload_type)

        gatherer = dag.operators.add()
        gatherer.name = "Gatherer"
        gatherer.image_url = "image://gatherer"
        gatherer_root_ingress = gatherer.ports.add()
        gatherer_root_ingress.name = "gather_in"
        gatherer_root_ingress.direction = dag_pb2.Port.INGRESS
        gatherer_root_ingress.payload_type.CopyFrom(payload_type)
        gatherer_port = gatherer.gather_ports.add()
        gatherer_port.name = "fanin"
        gatherer_subport = gatherer_port.ingress_subports.add()
        gatherer_subport.name = "left"
        gatherer_subport.payload_type.CopyFrom(payload_type)

        scatter_gather_binding = dag.scatter_gather_bindings.add()
        scatter_gather_binding.scatter_port.operator = "Scatterer"
        scatter_gather_binding.scatter_port.port = "fanout"
        scatter_gather_binding.gather_port.operator = "Gatherer"
        scatter_gather_binding.gather_port.port = "fanin"

        inject = dag.links.add()
        inject.name = "inject-link"
        inject.link_type = dag_pb2.Link.ASYNC_INJECTOR
        inject.ingress_operator = "Scatterer"
        inject.ingress_port = "in"
        inject.payload_type.CopyFrom(payload_type)

        scatter_link = dag.links.add()
        scatter_link.name = "scatter-left"
        scatter_link.link_type = dag_pb2.Link.REGULAR
        scatter_link.ingress_operator = "Bridge"
        scatter_link.ingress_port = "left_in"
        scatter_link.payload_type.CopyFrom(payload_type)
        scatter_link.egress_endpoints.add(
            subport={"operator": "Scatterer", "port": "fanout", "subport": "left"}
        )
        scatter_link.ingress_endpoint.port.operator = "Bridge"
        scatter_link.ingress_endpoint.port.port = "left_in"
        scatter_link.link_group = "scatterer-group"
        scatter_link.group_subport = "left"

        gatherer_root = dag.links.add()
        gatherer_root.name = "gatherer-root"
        gatherer_root.link_type = dag_pb2.Link.REGULAR
        gatherer_root.ingress_operator = "Gatherer"
        gatherer_root.ingress_port = "gather_in"
        gatherer_root.payload_type.CopyFrom(payload_type)
        gatherer_root.egress_endpoints.add(port={"operator": "Bridge", "port": "left_out"})
        gatherer_root.ingress_endpoint.port.operator = "Gatherer"
        gatherer_root.ingress_endpoint.port.port = "gather_in"

        gatherer_sublink = dag.links.add()
        gatherer_sublink.name = "gatherer-root/left"
        gatherer_sublink.link_type = dag_pb2.Link.GATHERER_SUBLINK
        gatherer_sublink.ingress_operator = "Gatherer"
        gatherer_sublink.ingress_port = "fanin/left"
        gatherer_sublink.payload_type.CopyFrom(payload_type)
        gatherer_sublink.parent_link = "gatherer-root"
        gatherer_sublink.link_group = "gatherer-group"
        gatherer_sublink.group_subport = "left"
        gatherer_sublink.egress_endpoints.add(port={"operator": "Bridge", "port": "left_out"})
        gatherer_sublink.ingress_endpoint.subport.operator = "Gatherer"
        gatherer_sublink.ingress_endpoint.subport.port = "fanin"
        gatherer_sublink.ingress_endpoint.subport.subport = "left"

        scatterer_group = dag.link_groups.add()
        scatterer_group.name = "scatterer-group"
        scatterer_group.group_type = dag_pb2.LinkGroup.SCATTERER
        scatterer_group.anchor_port.operator = "Scatterer"
        scatterer_group.anchor_port.port = "fanout"
        scatterer_group_left = scatterer_group.sublinks.add()
        scatterer_group_left.subport = "left"
        scatterer_group_left.link_name = "scatter-left"

        gatherer_group = dag.link_groups.add()
        gatherer_group.name = "gatherer-group"
        gatherer_group.group_type = dag_pb2.LinkGroup.GATHERER
        gatherer_group.anchor_port.operator = "Gatherer"
        gatherer_group.anchor_port.port = "fanin"
        gatherer_group.root_link = "gatherer-root"
        gatherer_group_left = gatherer_group.sublinks.add()
        gatherer_group_left.subport = "left"
        gatherer_group_left.link_name = "gatherer-root/left"

        group_binding = dag.scatter_gather_group_bindings.add()
        group_binding.scatterer_group = "scatterer-group"
        group_binding.gatherer_group = "gatherer-group"

        dag.dag_ingress.operator = "Scatterer"
        dag.dag_ingress.port = "in"
        return base64.b64encode(dag.SerializeToString()).decode("ascii")

    def _buildOperatorRow(self, *, job_id: uuid.UUID, operator: dag_pb2.Operator) -> dict:
        if operator.HasField("instance_policy"):
            policy = dag_pb2.OperatorInstancePolicy(
                num_min_instances=operator.instance_policy.num_min_instances,
                num_max_instances=operator.instance_policy.num_max_instances,
            )
        else:
            policy = dag_pb2.OperatorInstancePolicy(
                num_min_instances=1,
                num_max_instances=1,
            )
        return {
            "flow_job_id": job_id,
            "name": operator.name,
            "image_url": operator.image_url,
            "is_entry_point": False,  # dag_ingress on Dag is the source of truth; column retained for schema compat
            "info": {},
            "serialized_operator": operator.SerializeToString(),
            "policy": policy.SerializeToString(),
        }

    async def _async_loadJobDag(self, job_id: uuid.UUID) -> dag_pb2.Dag:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.serialized_dag).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (serialized_dag,) = row
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
        return dag

    async def _async_insertJob(
        self,
        *,
        status: str,
        last_action_ts,
        controller_id=None,
        serialized_dag: str | None = None,
        insert_controller: bool = True,
        app_id: str | None = None,
        job_type: str | None = None,
        startup_policy: dict[str, object] | None = None,
    ) -> uuid.UUID:
        job_id = uuid.uuid4()
        async with self.Session.begin() as session:
            if controller_id is not None and insert_controller:
                await session.execute(
                    insert(TabControllers).values(
                        id=controller_id,
                        cluster_id=self.cluster_id,
                        usecase="OPERATORS",
                        name=f"controller-{controller_id}",
                    )
                )
            await session.execute(
                insert(TabFlowJobs).values(
                    id=job_id,
                    serialized_dag=serialized_dag or self._buildSerializedDag(),
                    owner="owner@example.com",
                    cluster_id=self.cluster_id,
                    status=status,
                    last_action_ts=last_action_ts,
                    controller_id=controller_id,
                    app_id=app_id,
                    job_type=job_type,
                    startup_policy=startup_policy or {},
                )
            )
        return job_id

    async def _async_getStatus(self, job_id: uuid.UUID) -> str:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        return status

    async def _async_getTerminationReason(self, job_id: uuid.UUID) -> str | None:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.job_termination_reason).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (reason,) = row
        return reason

    async def _async_getJobStarter(self, job_id: uuid.UUID) -> tuple[uuid.UUID | None, object | None]:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.job_starter_id,
                        TabFlowJobs.job_starter_ts,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        starter_id, starter_ts = row
        return starter_id, starter_ts

    async def _async_getMutationLease(
        self,
        job_id: uuid.UUID,
    ) -> tuple[uuid.UUID | None, uuid.UUID | None, object | None]:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.mutation_lease_owner_id,
                        TabFlowJobs.mutation_lease_token,
                        TabFlowJobs.mutation_lease_expires_ts,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        owner_id, lease_token, expires_ts = row
        return owner_id, lease_token, expires_ts

    async def _async_callStartJob(
        self,
        *,
        server: FlowServerService,
        jobId: uuid.UUID,
        enableDebug: bool = False,
        debugHoldSeconds: int | None = None,
    ) -> flow_server_pb2.StartJobResponse:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        stream = _Stream(
            flow_server_pb2.StartJobRequest(
                job_id=str(jobId),
                enable_debug=enableDebug,
                # Unset is distinct from 0 on the wire, so it is only passed
                # when the test names a hold.
                **(
                    {}
                    if debugHoldSeconds is None
                    else {"debug_hold_seconds": debugHoldSeconds}
                ),
            )
        )
        await server.async_startJob(stream)
        return stream.response

    async def _async_callMaintain(
        self,
        *,
        server: FlowServerService,
        reconcile: bool,
    ) -> flow_server_pb2.MaintainResponse:
        class _Stream:
            def __init__(self, request):
                self._request = request
                self._received = False
                self.response = None

            async def async_recvMessage(self):
                if self._received:
                    return None
                self._received = True
                return self._request

            async def async_sendMessage(self, response):
                self.response = response

        stream = _Stream(flow_server_pb2.MaintainRequest(reconcile=reconcile))
        await server.async_maintain(stream)
        return stream.response

    async def _async_markJobStale(self, job_id: uuid.UUID) -> None:
        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == job_id)
                .values(
                    last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
                    mutation_lease_owner_id=None,
                    mutation_lease_token=None,
                    mutation_lease_expires_ts=None,
                )
            )

    async def _async_assertDagMaterializedCounts(
        self,
        job_id: uuid.UUID,
        *,
        operatorCount: int = 2,
        linkCount: int = 2,
        instanceCount: int = 2,
    ) -> None:
        async with self.Session() as session:
            operator_count_row = (
                await session.execute(
                    select(func.count()).select_from(TabDagOperators).where(TabDagOperators.flow_job_id == job_id)
                )
            ).one()
            link_count_row = (
                await session.execute(
                    select(func.count()).select_from(TabDagLinks).where(TabDagLinks.flow_job_id == job_id)
                )
            ).one()
            instance_count_row = (
                await session.execute(
                    select(func.count()).select_from(TabOperatorInstances).join(
                        TabDagOperators,
                        TabOperatorInstances.operator_id == TabDagOperators.id,
                    ).where(TabDagOperators.flow_job_id == job_id)
                )
            ).one()

        (operator_count,) = operator_count_row
        (link_count,) = link_count_row
        (instance_count,) = instance_count_row
        self.assertEqual(operator_count, operatorCount)
        self.assertEqual(link_count, linkCount)
        self.assertEqual(instance_count, instanceCount)

    async def _async_assertControllerAndExecutorCounts(
        self,
        job_id: uuid.UUID,
        *,
        executorCount: int = 2,
    ) -> None:
        async with self.Session() as session:
            controller_row = (
                await session.execute(
                    select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id)
                )
            ).one()
            (controller_id,) = controller_row
            self.assertIsNotNone(controller_id)

            controller_count_row = (
                await session.execute(
                    select(func.count()).select_from(TabControllers).where(TabControllers.id == controller_id)
                )
            ).one()
            executor_count_row = (
                await session.execute(
                    select(func.count()).select_from(TabExecutors).where(TabExecutors.flow_job_id == job_id)
                )
            ).one()

        (controller_count,) = controller_count_row
        (executor_count,) = executor_count_row
        self.assertEqual(controller_count, 1)
        self.assertEqual(executor_count, executorCount)

    async def _async_assertCreateFlowJobRecoversAfterInjectedCrash(
        self,
        *,
        methodName: str,
        expectFailClosed: bool = False,
    ) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        original_method = getattr(server, methodName)
        crashed = False

        async def _async_crashOnce(*args, **kwargs):
            nonlocal crashed
            if not crashed:
                crashed = True
                raise RuntimeError(f"simulated crash in {methodName}")
            return await original_method(*args, **kwargs)

        setattr(server, methodName, _async_crashOnce)

        if expectFailClosed:
            firstResult = await server.async_createFlowJob(job_id)
            self.assertEqual(firstResult, flow_server_pb2.JOB_STATUS_FAILED)
            self.assertEqual(await self._async_getStatus(job_id), "FAILED")
            return

        with self.assertRaises(RuntimeError):
            await server.async_createFlowJob(job_id)

        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")
        await self._async_markJobStale(job_id)
        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)
        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def _async_insertDagOperators(
        self,
        *,
        job_id: uuid.UUID,
        dag: dag_pb2.Dag,
    ) -> dict[str, uuid.UUID]:
        operator_ids: dict[str, uuid.UUID] = {}
        async with self.Session.begin() as session:
            for operator in dag.operators:
                operator_id = uuid.uuid4()
                row = self._buildOperatorRow(job_id=job_id, operator=operator)
                row["id"] = operator_id
                await session.execute(insert(TabDagOperators).values(**row))
                operator_ids[operator.name] = operator_id
        return operator_ids

    async def _async_insertDagLink(
        self,
        *,
        job_id: uuid.UUID,
        controller_id: uuid.UUID,
        link: dag_pb2.Link,
        operator_ids: dict[str, uuid.UUID],
        payload_bytes: bytes | None = None,
        link_id: uuid.UUID | None = None,
    ) -> uuid.UUID:
        payload = payload_bytes or link.payload_type.SerializeToString()
        link_uuid = link_id or uuid.uuid4()
        if link.link_type in (dag_pb2.Link.LINK_TYPE_UNSPECIFIED, dag_pb2.Link.REGULAR):
            link_type = "REGULAR"
        elif link.link_type == dag_pb2.Link.GATHERER_SUBLINK:
            link_type = "GATHERER_SUBLINK"
        elif link.link_type == dag_pb2.Link.SYNC_INJECTOR:
            link_type = "SYNC_INJECTOR"
        elif link.link_type == dag_pb2.Link.ASYNC_INJECTOR:
            link_type = "ASYNC_INJECTOR"
        elif link.link_type == dag_pb2.Link.SYNC_RETRIEVER:
            link_type = "SYNC_RETRIEVER"
        elif link.link_type == dag_pb2.Link.CALL:
            link_type = "CALL"
        else:
            raise ValueError(f"Unsupported link_type for test insert: {link.link_type}")

        # As Flow Server persists a link: one endpoints row per producer, no
        # singular egress columns (dataflow model §2).
        egressEndpoints = flow_server_module._egressOperatorsAndPorts(link)
        ingress_operator = link.ingress_operator or None
        ingress_port = link.ingress_port or None

        async with self.Session.begin() as session:
            await session.execute(
                insert(TabLinks).values(
                    id=link_uuid,
                    controller_id=controller_id,
                    link_name=link.name,
                    payload_type=payload,
                )
            )
            await session.execute(
                insert(TabDagLinks).values(
                    flow_job_id=job_id,
                    name=link.name,
                    link_type=link_type,
                    ingress_operator_id=operator_ids.get(ingress_operator) if ingress_operator else None,
                    ingress_port=ingress_port,
                    payload_type=payload,
                    link_id=link_uuid,
                    parent_link=(link.parent_link or None),
                    link_group=(link.link_group or None),
                    group_subport=(
                        link.group_subport or None
                        if link.link_type == dag_pb2.Link.GATHERER_SUBLINK
                        else None
                    ),
                )
            )
            for egressOperator, egressPort in egressEndpoints:
                await session.execute(
                    insert(TabDagLinkEgressEndpoints).values(
                        flow_job_id=job_id,
                        link_name=link.name,
                        egress_operator_id=operator_ids[egressOperator],
                        egress_port=egressPort,
                    )
                )
        return link_uuid

    async def _async_insertDagLinkGroupsAndBindings(
        self,
        *,
        job_id: uuid.UUID,
        dag: dag_pb2.Dag,
        operator_ids: dict[str, uuid.UUID],
    ) -> None:
        async with self.Session.begin() as session:
            for group in dag.link_groups:
                group_name = (group.name or "").strip()
                if not group_name:
                    continue
                anchor_operator_name = (group.anchor_port.operator or "").strip()
                anchor_operator_id = operator_ids.get(anchor_operator_name)
                await session.execute(
                    insert(TabDagLinkGroups).values(
                        flow_job_id=job_id,
                        name=group_name,
                        anchor_operator_id=anchor_operator_id,
                        anchor_port=(group.anchor_port.port or None),
                        root_link=(group.root_link or None),
                    )
                )
            for binding in dag.scatter_gather_group_bindings:
                await session.execute(
                    insert(TabDagScatterGatherGroupBindings).values(
                        flow_job_id=job_id,
                        scatterer_group=(binding.scatterer_group or None),
                        gatherer_group=(binding.gatherer_group or None),
                    )
                )

    async def _async_insertDagLinkGroupSublinks(
        self,
        *,
        job_id: uuid.UUID,
        dag: dag_pb2.Dag,
    ) -> None:
        async with self.Session.begin() as session:
            for group in dag.link_groups:
                group_name = (group.name or "").strip()
                if not group_name:
                    continue
                for sublink in group.sublinks:
                    await session.execute(
                        insert(TabDagLinkGroupSublinks).values(
                            flow_job_id=job_id,
                            link_group=group_name,
                            subport=(sublink.subport or None),
                            link_name=(sublink.link_name or None),
                        )
                    )

    async def _async_prepareOperatorInstancesJob(
        self,
        *,
        serialized_dag: str | None = None,
        insert_links: bool = False,
        app_id: str | None = None,
    ) -> tuple[uuid.UUID, uuid.UUID, dag_pb2.Dag, dict[str, uuid.UUID]]:
        controller_id = uuid.uuid4()
        serialized = serialized_dag or self._buildSerializedDagWithLink()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized,
            controller_id=controller_id,
            app_id=app_id,
        )
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(serialized.encode("ascii")))
        operator_ids = await self._async_insertDagOperators(job_id=job_id, dag=dag)
        if insert_links:
            if dag.link_groups or dag.scatter_gather_group_bindings:
                await self._async_insertDagLinkGroupsAndBindings(
                    job_id=job_id,
                    dag=dag,
                    operator_ids=operator_ids,
                )
            for link in dag.links:
                await self._async_insertDagLink(
                    job_id=job_id,
                    controller_id=controller_id,
                    link=link,
                    operator_ids=operator_ids,
                )
            if dag.link_groups:
                await self._async_insertDagLinkGroupSublinks(job_id=job_id, dag=dag)
        return job_id, controller_id, dag, operator_ids

    def _isSelectFrom(self, statement, table) -> bool:
        if getattr(statement, "__visit_name__", "") != "select":
            return False
        table_name = table.__table__.name
        for from_ in statement.get_final_froms():
            if getattr(from_, "name", None) == table_name:
                return True
            if table_name in str(from_):
                return True
        return False

    @contextmanager
    def _patchAsyncSessionExecute(self, should_raise):
        original_execute = AsyncSession.execute

        async def _wrapped(session, statement, *args, **kwargs):
            raised = should_raise(statement)
            if isinstance(raised, BaseException):
                raise raised
            if raised:
                raise DBAPIError("stmt", {}, Exception("boom"), False, False)
            return await original_execute(session, statement, *args, **kwargs)

        AsyncSession.execute = _wrapped
        try:
            yield
        finally:
            AsyncSession.execute = original_execute

    def _buildFlowServer(
        self,
        *,
        opnet_manager_client: object | None = None,
        executor_control_client: object | None = None,
        enableCreateLoop: bool = False,
        createLoopIntervalSeconds: float = 1.0,
        createLoopBatchSize: int | None = None,
        mutationLeaseSeconds: float = flow_server_module.DEFAULT_MUTATION_LEASE_SECONDS,
        opnetControllerTarget: str | None = None,
        sidecarBraftSubstrateTarget: str | None = None,
        startJobLeaseSeconds: float = 180.0,
        startJobOperatorReadyTimeoutSeconds: float | None = None,
        startJobOperatorReadyPollIntervalSeconds: float | None = None,
        startJobOperatorReadyHeartbeatRecencySeconds: float | None = None,
        startJobCleanupMaxAttempts: int | None = None,
        startJobCleanupBackoffMs: int | None = None,
        cleanupCancellationDeferralSeconds: float | None = None,
        configServiceTarget: str = "",
        launchSettings: object | None = _UNSET_LAUNCH_SETTINGS,
        securityControllerClient: object | None = None,
        clusterDefaultWorkloadIdentity: str = "",
        identityReadyTimeoutSeconds: float | None = None,
        identityReadyPollIntervalSeconds: float | None = None,
        releasedJobIdCapacity: int | None = None,
        debugHoldGcIntervalSeconds: float | None = None,
        monotonic=None,
        async_sleep=None,
        session_maker=None,
        serviceClass: type[FlowServerService] = FlowServerService,
        syncHandleAttemptTimeoutSeconds: float | None = None,
    ) -> FlowServerService:
        # A configured config service means the test is about the config round
        # trip, so the settings must come from it. Supplying them directly would
        # short-circuit the very lookup those tests exist to exercise -- and it
        # would do so silently, leaving them green while testing nothing.
        resolvedLaunchSettings = (
            launchSettings
            if launchSettings is not _UNSET_LAUNCH_SETTINGS
            else (None if configServiceTarget else _DEFAULT_TEST_LAUNCH_SETTINGS)
        )
        resolvedOpnetControllerTarget = (
            opnetControllerTarget
            if opnetControllerTarget is not None
            else f"unix://{self._opnet_uds_path}"
        )
        kwargs = dict(
            # Overridable so a test can hold one session open, or fail one, at a
            # chosen point in a call; the default is the suite's real maker over
            # the flow schema's own in-memory PostgreSQL.
            session_maker=self.Session if session_maker is None else session_maker,
            cluster_id=self.cluster_id,
            launchSettings=resolvedLaunchSettings,
            opnet_manager_client=self._opnet_manager_client
            if opnet_manager_client is None
            else opnet_manager_client,
            executor_control_client=self._executor_control_client
            if executor_control_client is None
            else executor_control_client,
            enableCreateLoop=enableCreateLoop,
            createLoopIntervalSeconds=createLoopIntervalSeconds,
            mutationLeaseSeconds=mutationLeaseSeconds,
            opnetControllerTarget=resolvedOpnetControllerTarget,
            sidecarBraftSubstrateTarget=(
                sidecarBraftSubstrateTarget
                if sidecarBraftSubstrateTarget is not None
                else resolvedOpnetControllerTarget
            ),
            startJobLeaseSeconds=startJobLeaseSeconds,
            configServiceTarget=configServiceTarget,
            securityControllerClient=securityControllerClient,
            clusterDefaultWorkloadIdentity=clusterDefaultWorkloadIdentity,
        )
        if identityReadyTimeoutSeconds is not None:
            kwargs["identityReadyTimeoutSeconds"] = identityReadyTimeoutSeconds
        if identityReadyPollIntervalSeconds is not None:
            kwargs["identityReadyPollIntervalSeconds"] = (
                identityReadyPollIntervalSeconds
            )
        if releasedJobIdCapacity is not None:
            kwargs["releasedJobIdCapacity"] = releasedJobIdCapacity
        if debugHoldGcIntervalSeconds is not None:
            kwargs["debugHoldGcIntervalSeconds"] = debugHoldGcIntervalSeconds
        if monotonic is not None:
            kwargs["monotonic"] = monotonic
        if async_sleep is not None:
            kwargs["async_sleep"] = async_sleep
        if startJobOperatorReadyTimeoutSeconds is not None:
            kwargs["startJobOperatorReadyTimeoutSeconds"] = startJobOperatorReadyTimeoutSeconds
        if startJobOperatorReadyPollIntervalSeconds is not None:
            kwargs["startJobOperatorReadyPollIntervalSeconds"] = startJobOperatorReadyPollIntervalSeconds
        if startJobOperatorReadyHeartbeatRecencySeconds is not None:
            kwargs["startJobOperatorReadyHeartbeatRecencySeconds"] = (
                startJobOperatorReadyHeartbeatRecencySeconds
            )
        if startJobCleanupMaxAttempts is not None:
            kwargs["startJobCleanupMaxAttempts"] = startJobCleanupMaxAttempts
        if startJobCleanupBackoffMs is not None:
            kwargs["startJobCleanupBackoffMs"] = startJobCleanupBackoffMs
        if cleanupCancellationDeferralSeconds is not None:
            kwargs["cleanupCancellationDeferralSeconds"] = (
                cleanupCancellationDeferralSeconds
            )
        if syncHandleAttemptTimeoutSeconds is not None:
            kwargs["syncHandleAttemptTimeoutSeconds"] = syncHandleAttemptTimeoutSeconds
        if createLoopBatchSize is not None:
            kwargs["createLoopBatchSize"] = createLoopBatchSize
        return serviceClass(**kwargs)

    async def test_createFlowJobLogsStructuredStageFields(self) -> None:
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        with _captureFlowServerLogs() as captureHandler:
            with patch.object(
                server,
                "_async_createFlowJobController",
                AsyncMock(return_value=flow_server_pb2.JOB_STATUS_FAILED),
            ):
                result = await server.async_createFlowJob(jobId)

        self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)
        recordsByEvent: dict[str, list[logging.LogRecord]] = {}
        for record in captureHandler.records:
            event = record.__dict__.get(lumesof_logging.EVENT)
            if event is None:
                continue
            recordsByEvent.setdefault(event, []).append(record)

        claimedRecord = recordsByEvent["lumeflow.flow.create_flow_job.claimed"][0]
        self.assertEqual(claimedRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID], str(jobId))
        self.assertEqual(
            claimedRecord.__dict__[lumesof_logging.EVENT_OUTCOME],
            "success",
        )

        dagValidatedRecord = recordsByEvent["lumeflow.flow.create_flow_job.dag_validated"][0]
        self.assertEqual(
            dagValidatedRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID],
            str(jobId),
        )
        self.assertEqual(
            dagValidatedRecord.__dict__[lumesof_logging.EVENT_OUTCOME],
            "success",
        )
        self.assertNotIn("operator_count", dagValidatedRecord.__dict__)
        self.assertNotIn("link_count", dagValidatedRecord.__dict__)
        self.assertNotIn("contains_loops", dagValidatedRecord.__dict__)

        stageBeginRecord = recordsByEvent["lumeflow.flow.create_flow_job.stage.begin"][0]
        self.assertEqual(stageBeginRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID], str(jobId))
        self.assertEqual(
            stageBeginRecord.__dict__[lumesof_logging.LUMESOF_STAGE],
            "CreateFlowJobController",
        )
        self.assertEqual(
            stageBeginRecord.__dict__[lumesof_logging.EVENT_OUTCOME],
            "start",
        )

        stageFailedRecord = recordsByEvent["lumeflow.flow.create_flow_job.stage.failed"][0]
        self.assertEqual(stageFailedRecord.__dict__[lumesof_logging.LUMESOF_JOB_ID], str(jobId))
        self.assertEqual(
            stageFailedRecord.__dict__[lumesof_logging.LUMESOF_STAGE],
            "CreateFlowJobController",
        )
        self.assertEqual(
            stageFailedRecord.__dict__[lumesof_logging.EVENT_OUTCOME],
            "failure",
        )

    def _stubNodeStatusesRunning(self, *, server: FlowServerService) -> None:
        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(list(request.node_ids))

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

    async def _async_createPersistedExecutorId(
        self,
        *,
        job_id: uuid.UUID,
        executor_name: str,
    ) -> uuid.UUID:
        response = await self._executor_control_client.Create(
            executor_control_service_pb2.CreateRequest(
                executor_name=executor_name,
                job_id=str(job_id),
            )
        )
        return uuid.UUID(response.executor_id)

    async def _async_createManagedNodes(self, *, nodeCount: int) -> list[uuid.UUID]:
        create_controller_response = await self._opnet_manager_client.CreateController(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.cluster_id),
                usecase="OPERATORS",
                name=f"heartbeat-controller-{uuid.uuid4().hex[:8]}",
            )
        )
        create_nodes_request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(self.cluster_id),
            usecase="OPERATORS",
        )
        for idx in range(nodeCount):
            create_nodes_request.nodes.add(
                controller_id=create_controller_response.controller_id,
                name=f"heartbeat-node-{idx}",
            )
        create_nodes_response = await self._opnet_manager_client.CreateNodes(create_nodes_request)
        return [uuid.UUID(node_id) for node_id in create_nodes_response.node_ids]

    async def test_getHeartbeatCountCountsAllPersistedHeartbeats(self) -> None:
        node_ids = await self._async_createManagedNodes(nodeCount=2)
        now = datetime.utcnow()
        old_ts = now - timedelta(minutes=15)
        recent_ts = now - timedelta(seconds=30)
        hb_payload = opnet_types_pb2.OpNetNodeToCtlHeartbeat().SerializeToString()

        async with self.Session.begin() as session:
            await session.execute(
                insert(TabNodeHeartbeats).values(
                    node_id=node_ids[0],
                    ts=old_ts,
                    heartbeat=hb_payload,
                )
            )
            await session.execute(
                insert(TabNodeHeartbeats).values(
                    node_id=node_ids[0],
                    ts=recent_ts,
                    heartbeat=hb_payload,
                )
            )
            await session.execute(
                insert(TabNodeHeartbeats).values(
                    node_id=node_ids[1],
                    ts=recent_ts,
                    heartbeat=hb_payload,
                )
            )

        response = await self._opnet_manager_client.GetHeartbeatCount(
            opnet_controller_pb2.OpNetGetHeartbeatCountRequest(
                node_ids=[str(node_id) for node_id in node_ids],
            )
        )
        counts = {uuid.UUID(entry.node_id): entry.heartbeat_count for entry in response.entries}
        self.assertEqual(counts[node_ids[0]], 2)
        self.assertEqual(counts[node_ids[1]], 1)

    async def test_getNodesWithoutHeartbeatsReturnsMissingNodes(self) -> None:
        node_ids = await self._async_createManagedNodes(nodeCount=3)
        now = datetime.utcnow()
        stale_ts = now - timedelta(minutes=20)
        fresh_ts = now - timedelta(seconds=15)
        hb_payload = opnet_types_pb2.OpNetNodeToCtlHeartbeat().SerializeToString()

        async with self.Session.begin() as session:
            await session.execute(
                insert(TabNodeLatestHeartbeats).values(
                    node_id=node_ids[0],
                    ts=fresh_ts,
                    heartbeat=hb_payload,
                )
            )
            await session.execute(
                insert(TabNodeLatestHeartbeats).values(
                    node_id=node_ids[1],
                    ts=stale_ts,
                    heartbeat=hb_payload,
                )
            )

        response = await self._opnet_manager_client.GetNodesWithoutHeartbeats(
            opnet_controller_pb2.OpNetGetNodesWithoutHeartbeatsRequest()
        )
        missing_ids = {uuid.UUID(node_id) for node_id in response.node_ids}
        self.assertNotIn(node_ids[0], missing_ids)
        self.assertIn(node_ids[1], missing_ids)
        self.assertIn(node_ids[2], missing_ids)

    async def test_createLoopOnceProcessesSubmittedJob(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        server = self._buildFlowServer(enableCreateLoop=False)

        processed = await server._async_createLoopOnce()
        await server._async_awaitCreateLoopJobs()
        self.assertEqual(processed, 1)
        status = await self._async_getStatus(job_id)
        self.assertEqual(status, "CREATED")

    async def test_createLoopKeepsAtMostOneBatchOfCreatesInFlight(self) -> None:
        # A pass does not wait for its jobs, so while earlier creates are
        # stuck the next passes would keep starting more: the create loop
        # keeps at most `createLoopBatchSize` creates running and leaves the
        # rest for a later pass.
        jobIds = [
            await self._async_insertJob(
                status="SUBMITTED",
                last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
                serialized_dag=self._buildSerializedDagWithLink(),
            )
            for _ in range(3)
        ]
        server = self._buildFlowServer(enableCreateLoop=False, createLoopBatchSize=2)
        self.addAsyncCleanup(server.async_close)
        release = asyncio.Event()
        self.addCleanup(release.set)
        stuck: list[uuid.UUID] = []
        bothStuck = asyncio.Event()

        async def _async_stuckCreate(*, job_id: uuid.UUID, mutationLeaseToken: uuid.UUID):
            stuck.append(job_id)
            if len(stuck) == 2:
                bothStuck.set()
            await release.wait()
            return flow_server_module._CreateFlowResult(
                outcome=flow_server_module._CreateFlowOutcome.RETRYABLE_ERROR,
                jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
            )

        server._async_runClaimedCreateFlowJob = _async_stuckCreate  # type: ignore[method-assign]

        self.assertEqual(await server._async_createLoopOnce(), 2)
        self.assertEqual(len(server._createLoopJobTasks), 2)
        await asyncio.wait_for(bothStuck.wait(), timeout=60.0)
        # The two creates hold their leases, so the next pass reads the third
        # job; it is not started while both still run.
        self.assertEqual(await server._async_createLoopOnce(), 0)
        self.assertEqual(len(server._createLoopJobTasks), 2)

        release.set()
        await server._async_awaitCreateLoopJobs()
        self.assertEqual(len(set(stuck)), 2)
        self.assertEqual(len(set(jobIds) - set(stuck)), 1)

    async def test_createLoopOnceIgnoresJobsFromOtherClusters(self) -> None:
        local_job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        foreign_cluster_id = uuid.uuid4()
        foreign_job_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabClusters).values(
                    id=foreign_cluster_id,
                    name=f"cluster-{foreign_cluster_id.hex[:8]}",
                )
            )
            await session.execute(
                insert(TabFlowJobs).values(
                    id=foreign_job_id,
                    serialized_dag=self._buildSerializedDagWithLink(),
                    owner="owner@example.com",
                    cluster_id=foreign_cluster_id,
                    status="SUBMITTED",
                    last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
                )
            )

        server = self._buildFlowServer(enableCreateLoop=False)
        processed = await server._async_createLoopOnce()
        await server._async_awaitCreateLoopJobs()
        self.assertEqual(processed, 1)
        self.assertEqual(await self._async_getStatus(local_job_id), "CREATED")

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == foreign_job_id)
                )
            ).one()
        (foreign_status,) = row
        self.assertEqual(foreign_status, "SUBMITTED")

    async def test_createLoopOnceFinalizesCancelPendingJob(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        executor_ids_by_operator: dict[uuid.UUID, uuid.UUID] = {}
        for operator_id in operator_ids.values():
            executor_ids_by_operator[operator_id] = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == job_id)
                .values(
                    status="CANCEL_PENDING",
                    last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
                )
            )
            for operator_name, operator_id in operator_ids.items():
                node_id = uuid.uuid4()
                await session.execute(
                    insert(TabNodes).values(
                        id=node_id,
                        controller_id=controller_id,
                        name=f"{operator_name}-0",
                    )
                )
                await session.execute(
                    insert(TabExecutors).values(
                        id=executor_ids_by_operator[operator_id],
                        flow_job_id=job_id,
                        name=f"{operator_name}-0",
                        executor_type="LOCAL_EXECUTOR",
                        serialized_executor=b"{}",
                    )
                )
                await session.execute(
                    insert(TabOperatorInstances).values(
                        operator_id=operator_id,
                        slot_index=0,
                        node_id=node_id,
                        executor_id=executor_ids_by_operator[operator_id],
                    )
                )

        destroy_executor = AsyncMock(
            return_value=executor_control_service_pb2.DestroyResponse(
                status=executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
            )
        )
        destroy_controller_resources = AsyncMock(
            return_value=opnet_controller_pb2.OpNetDestroyControllerResourcesResponse()
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=type("_ExecutorControlClient", (), {})(),
            opnet_manager_client=type("_OpnetManagerClient", (), {})(),
        )
        server._executor_control_client.Destroy = destroy_executor
        server._opnet_manager_client.DestroyControllerResources = destroy_controller_resources

        processed = await server._async_createLoopOnce()
        await server._async_awaitCreateLoopJobs()
        self.assertEqual(processed, 1)

        async with self.Session() as session:
            job_row = (
                await session.execute(
                    select(
                        TabFlowJobs.status,
                        TabFlowJobs.controller_id,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
            operator_count = (
                await session.execute(
                    select(func.count()).select_from(TabDagOperators).where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
            link_count = (
                await session.execute(
                    select(func.count()).select_from(TabDagLinks).where(TabDagLinks.flow_job_id == job_id)
                )
            ).scalar_one()
            instance_count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabOperatorInstances)
                    .join(TabDagOperators, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()

        status, flow_controller_id = job_row
        self.assertEqual(status, "CANCELLED")
        self.assertIsNone(flow_controller_id)
        self.assertEqual(operator_count, 0)
        self.assertEqual(link_count, 0)
        self.assertEqual(instance_count, 0)
        self.assertEqual(destroy_executor.await_count, len(operator_ids))
        destroy_controller_resources.assert_awaited_once()

    async def test_createLoopAutoRunsWhenEnabled(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        server = self._buildFlowServer(
            enableCreateLoop=True,
            createLoopIntervalSeconds=0.05,
        )
        self.addAsyncCleanup(server.async_close)

        for _ in range(200):
            status = await self._async_getStatus(job_id)
            if status == "CREATED":
                break
            await asyncio.sleep(0.05)

        self.assertEqual(await self._async_getStatus(job_id), "CREATED")

    async def test_deleteJobRemovesPersistedFlowResourcesForTerminalJob(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        create_status = await server.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            controller_row = (
                await session.execute(
                    select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (controller_id,) = controller_row
        self.assertIsNotNone(controller_id)

        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == job_id)
                .values(
                    status="FAILED",
                    last_action_ts=func.now(),
                    job_termination_reason="test failure",
                )
            )

        delete_stream = _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(job_id)))
        await server.async_deleteJob(delete_stream)
        self.assertEqual(
            delete_stream.response,
            flow_server_pb2.DeleteJobResponse(job_id=str(job_id)),
        )

        async with self.Session() as session:
            job_count = (
                await session.execute(
                    select(func.count()).select_from(TabFlowJobs).where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()
            operator_count = (
                await session.execute(
                    select(func.count()).select_from(TabDagOperators).where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
            link_count = (
                await session.execute(
                    select(func.count()).select_from(TabDagLinks).where(TabDagLinks.flow_job_id == job_id)
                )
            ).scalar_one()
            instance_count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabOperatorInstances)
                    .join(TabDagOperators, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
            executor_count = (
                await session.execute(
                    select(func.count()).select_from(TabExecutors).where(TabExecutors.flow_job_id == job_id)
                )
            ).scalar_one()
            controller_count = (
                await session.execute(
                    select(func.count()).select_from(TabControllers).where(TabControllers.id == controller_id)
                )
            ).scalar_one()
            node_count = (
                await session.execute(
                    select(func.count()).select_from(TabNodes).where(TabNodes.controller_id == controller_id)
                )
            ).scalar_one()
            runtime_link_count = (
                await session.execute(
                    select(func.count()).select_from(TabLinks).where(TabLinks.controller_id == controller_id)
                )
            ).scalar_one()

        self.assertEqual(job_count, 0)
        self.assertEqual(operator_count, 0)
        self.assertEqual(link_count, 0)
        self.assertEqual(instance_count, 0)
        self.assertEqual(executor_count, 0)
        self.assertEqual(controller_count, 0)
        self.assertEqual(node_count, 0)
        self.assertEqual(runtime_link_count, 0)

    async def test_createLoopRetriesAfterTransientFailure(self) -> None:
        server = self._buildFlowServer(
            enableCreateLoop=True,
            createLoopIntervalSeconds=0.05,
        )
        self.addAsyncCleanup(server.async_close)
        await server.async_stopCreateLoop()

        original_create_loop_once = server._async_createLoopOnce
        state = {"failed_once": False}

        async def _async_flakyCreateLoopOnce() -> int:
            if not state["failed_once"]:
                state["failed_once"] = True
                raise ConnectionRefusedError("transient startup dependency failure")
            return await original_create_loop_once()

        server._async_createLoopOnce = _async_flakyCreateLoopOnce  # type: ignore[method-assign]
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        await server.async_startCreateLoop()

        deadline = time.monotonic() + 15.0
        finalStatus = await self._async_getStatus(job_id)
        while time.monotonic() < deadline:
            if finalStatus == "CREATED":
                break
            await asyncio.sleep(0.05)
            finalStatus = await self._async_getStatus(job_id)

        self.assertTrue(state["failed_once"])
        self.assertEqual(
            finalStatus,
            "CREATED",
            f"job did not recover before deadline; finalStatus={finalStatus}",
        )

    async def test_startJobMarksStarted(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

            def __init__(self, real_client):
                self._real_client = real_client

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        create_status = await server.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _SuccessfulLaunchClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
        )
        self._stubNodeStatusesRunning(server=server)
        response = await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertEqual(await self._async_getStatus(job_id), "STARTED")
        starter_id, starter_ts = await self._async_getJobStarter(job_id)
        self.assertIsNotNone(starter_id)
        self.assertIsNotNone(starter_ts)

    async def test_startJobAcceptsPendingLaunchStatus(self) -> None:
        class _PendingLaunchClient:
            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_PENDING,
                )

            def __init__(self, real_client):
                self._real_client = real_client

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        create_status = await server.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _PendingLaunchClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
        )
        self._stubNodeStatusesRunning(server=server)
        response = await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertEqual(await self._async_getStatus(job_id), "STARTED")

    async def test_startJobLaunchesAllOperatorReplicas(self) -> None:
        class _RecordingLaunchClient:
            def __init__(self, real_client):
                self._real_client = real_client
                self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                recorded = executor_control_service_pb2.LaunchRequest()
                recorded.CopyFrom(request)
                self.launchRequests.append(recorded)
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(self._buildSerializedDagWithLink().encode("ascii")))
        for operator in dag.operators:
            operator.instance_policy.num_min_instances = 2
            operator.instance_policy.num_max_instances = 2
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )

        create_server = self._buildFlowServer(enableCreateLoop=False)
        create_status = await create_server.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _RecordingLaunchClient(self._executor_control_client)
        start_server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
        )
        self._stubNodeStatusesRunning(server=start_server)
        response = await self._async_callStartJob(server=start_server, jobId=job_id)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertEqual(await self._async_getStatus(job_id), "STARTED")
        self.assertEqual(len(launch_client.launchRequests), 4)

    async def test_startJobLaunchesAcrossLevelsWithoutReadinessGating(self) -> None:
        class _RecordingLaunchClient:
            def __init__(self, real_client, executorToOperator: dict[str, str], consumerLaunched: asyncio.Event):
                self._real_client = real_client
                self._executorToOperator = executorToOperator
                self._consumerLaunched = consumerLaunched

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                operatorName = self._executorToOperator.get(request.executor_id, "")
                if operatorName == "consumer":
                    self._consumerLaunched.set()
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(TabDagOperators.name, TabOperatorInstances.node_id, TabOperatorInstances.executor_id)
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        nodeIdByOperator = {operator_name: str(node_id) for operator_name, node_id, _ in rows}
        executorToOperator = {str(executor_id): operator_name for operator_name, _, executor_id in rows}
        consumerLaunched = asyncio.Event()

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_RecordingLaunchClient(
                self._executor_control_client,
                executorToOperator,
                consumerLaunched,
            ),
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            response = opnet_controller_pb2.OpNetGetNodeStatusesResponse()
            for nodeId in request.node_ids:
                status = opnet_types_pb2.RUNNING
                if nodeId == nodeIdByOperator["producer"] and not consumerLaunched.is_set():
                    status = opnet_types_pb2.NOT_STARTED
                response.entries.add(node_id=nodeId, status=status, has_heartbeat=True)
            return response

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        response = await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertTrue(consumerLaunched.is_set())

    async def test_startJobHonorsMaxConcurrentLaunchesOverride(self) -> None:
        class _ConcurrentLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client
                self.activeLaunches = 0
                self.maxActiveLaunches = 0
                self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                recorded = executor_control_service_pb2.LaunchRequest()
                recorded.CopyFrom(request)
                self.launchRequests.append(recorded)
                self.activeLaunches += 1
                self.maxActiveLaunches = max(self.maxActiveLaunches, self.activeLaunches)
                try:
                    await asyncio.sleep(0.05)
                finally:
                    self.activeLaunches -= 1
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(self._buildSerializedDagWithLink().encode("ascii")))
        for operator in dag.operators:
            operator.instance_policy.num_min_instances = 2
            operator.instance_policy.num_max_instances = 2
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            startup_policy={"max_concurrent_launches": 1},
        )

        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        launchClient = _ConcurrentLaunchClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
        )
        self._stubNodeStatusesRunning(server=server)

        response = await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertEqual(len(launchClient.launchRequests), 4)
        self.assertEqual(launchClient.maxActiveLaunches, 1)

    async def test_startJobReplacesFailedLogicalInstanceAndRetries(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={
                "max_launch_attempts": 2,
                "replacement_backoff_ms": 0,
            },
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.name,
                        TabOperatorInstances.node_id,
                    )
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        initialNodeByOperator = {operator_name: str(node_id) for operator_name, node_id in rows}
        failedNodeId = initialNodeByOperator["producer"]
        failedOnce = False

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
        )

        async def _async_getNodeStatuses(request):
            nonlocal failedOnce
            response = opnet_controller_pb2.OpNetGetNodeStatusesResponse()
            for nodeId in request.node_ids:
                status = opnet_types_pb2.RUNNING
                if nodeId == failedNodeId and not failedOnce:
                    status = opnet_types_pb2.LAUNCH_FAILED
                    failedOnce = True
                response.entries.add(node_id=nodeId, status=status, has_heartbeat=True)
            return response

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        response = await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertTrue(failedOnce)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.name,
                        TabOperatorInstances.attempt,
                        TabNodes.name,
                    )
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .join(TabNodes, TabNodes.id == TabOperatorInstances.node_id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        rowsByOperator = {operator_name: (attempt, node_name) for operator_name, attempt, node_name in rows}
        self.assertEqual(rowsByOperator["producer"], (2, "producer-0-attempt-2"))
        self.assertEqual(rowsByOperator["consumer"], (1, "consumer-0-attempt-1"))

    async def test_startJobStopsAfterMaxLaunchAttempts(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={
                "max_launch_attempts": 2,
                "replacement_backoff_ms": 0,
            },
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
        )

        async def _async_getNodeStatusesBound(request):
            async with self.Session() as session:
                rows = (
                    await session.execute(
                        select(TabDagOperators.name, TabOperatorInstances.node_id)
                        .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                        .where(TabDagOperators.flow_job_id == job_id)
                        .where(TabOperatorInstances.node_id.in_([uuid.UUID(node_id) for node_id in request.node_ids]))
                    )
                ).all()
            operatorByNode = {str(node_id): operator_name for operator_name, node_id in rows}
            response = opnet_controller_pb2.OpNetGetNodeStatusesResponse()
            for nodeId in request.node_ids:
                status = (
                    opnet_types_pb2.PROCESS_CRASHED
                    if operatorByNode.get(nodeId) == "producer"
                    else opnet_types_pb2.RUNNING
                )
                response.entries.add(
                    node_id=nodeId,
                    status=status,
                    has_heartbeat=True,
                    detail_message="operator crashed during startup" if status == opnet_types_pb2.PROCESS_CRASHED else "",
                )
            return response

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatusesBound)

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("slot_index=0", ctx.exception.message)
        self.assertIn("attempt=2", ctx.exception.message)
        self.assertIn("reason_code=sidecar_status:PROCESS_CRASHED", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_startJobWaitsForOperatorReadiness(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

            def __init__(self, real_client):
                self._real_client = real_client

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        create_status = await creator.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _SuccessfulLaunchClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        calls = 0

        async def _async_getNodeStatuses(request):
            nonlocal calls
            calls += 1
            status = opnet_types_pb2.NOT_STARTED if calls < 2 else opnet_types_pb2.RUNNING
            return _buildNodeStatusResponse(list(request.node_ids), default_status=status)

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        response = await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertGreaterEqual(calls, 2)

    async def test_startJobFailsOnOperatorDownloadFailure(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

            def __init__(self, real_client):
                self._real_client = real_client

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        create_status = await creator.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _SuccessfulLaunchClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.DOWNLOAD_FAILED,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

        async with self.Session() as session:
            instance_count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabOperatorInstances)
                    .join(TabDagOperators, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
            controller_id = (
                await session.execute(
                    select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()
        self.assertEqual(instance_count, 0)
        self.assertIsNone(controller_id)

    async def test_startJobFailsOnOperatorReadinessTimeout(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

            def __init__(self, real_client):
                self._real_client = real_client

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        create_status = await creator.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _SuccessfulLaunchClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
            startJobOperatorReadyTimeoutSeconds=0.05,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.NOT_STARTED,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.DEADLINE_EXCEEDED)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_startJobFailsFastWhenExecutorRuntimeFailsBeforeHeartbeat(self) -> None:
        class _LaunchWithStatusClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

            async def GetStatus(self, request):
                _ = request
                return executor_control_service_pb2.GetStatusResponse(
                    status=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                    message="runtime failed",
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        create_status = await creator.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _LaunchWithStatusClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
            startJobOperatorReadyTimeoutSeconds=10.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.NOT_STARTED,
                has_heartbeat=False,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("source=executor_fallback", ctx.exception.message)
        self.assertIn("status=RUNTIME_STATUS_FAILED", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_startJobFailsFastOnStaleHeartbeat(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
            startJobOperatorReadyHeartbeatRecencySeconds=0.05,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.RUNNING,
                heartbeat_age_ms_by_node={node_id: 500 for node_id in request.node_ids},
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("source=heartbeat_stale", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_startJobFailsFastOnOperatorNotResponsive(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.NOT_RESPONSIVE,
                detail_message_by_node={node_id: "operator heartbeat stopped advancing" for node_id in request.node_ids},
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("status=NOT_RESPONSIVE", ctx.exception.message)
        self.assertIn("operator heartbeat stopped advancing", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_startJobFailsFastOnOperatorProcessExited(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.PROCESS_EXITED,
                detail_message_by_node={node_id: "operator container stopped status=exited exit_code=0" for node_id in request.node_ids},
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("status=PROCESS_EXITED", ctx.exception.message)
        self.assertIn("detail=operator container stopped status=exited exit_code=0", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_startJobFailureSummaryIncludesOperatorIdentityAndCrashDetail(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.PROCESS_CRASHED,
                detail_message_by_node={node_id: "operator container stopped status=exited exit_code=137" for node_id in request.node_ids},
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertTrue(
            "operator=producer" in ctx.exception.message
            or "operator=consumer" in ctx.exception.message
        )
        self.assertIn("status=PROCESS_CRASHED", ctx.exception.message)
        self.assertIn("exit_code=137", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_startJobFailsFastOnHeartbeatParseFailure(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.OPERATOR_STATUS_UNSPECIFIED,
                status_source_by_node={
                    node_id: opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PARSE_FAILURE
                    for node_id in request.node_ids
                },
                detail_message_by_node={
                    node_id: "failed to parse heartbeat payload" for node_id in request.node_ids
                },
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("source=heartbeat_parse_failure", ctx.exception.message)
        self.assertIn("failed to parse heartbeat payload", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_maintainReconcileAcceptsHealthyStartedJob(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
        )
        self._stubNodeStatusesRunning(server=server)
        await self._async_callStartJob(server=server, jobId=job_id)

        response = await self._async_callMaintain(server=server, reconcile=True)
        self.assertEqual(
            response,
            flow_server_pb2.MaintainResponse(
                accepted=True,
                details="reconciled_jobs=1 failed_jobs=0",
            ),
        )
        self.assertEqual(await self._async_getStatus(job_id), "STARTED")

    async def test_maintainReconcileMarksStartedJobFailedAfterOperatorDeath(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
        )
        self._stubNodeStatusesRunning(server=server)
        await self._async_callStartJob(server=server, jobId=job_id)

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.PROCESS_CRASHED,
                detail_message_by_node={
                    node_id: "operator container stopped status=exited exit_code=137"
                    for node_id in request.node_ids
                },
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)

        response = await self._async_callMaintain(server=server, reconcile=True)
        self.assertEqual(
            response,
            flow_server_pb2.MaintainResponse(
                accepted=True,
                details="reconciled_jobs=1 failed_jobs=1",
            ),
        )
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        terminationReason = await self._async_getTerminationReason(job_id)
        self.assertIsNotNone(terminationReason)
        self.assertIn("status=PROCESS_CRASHED", terminationReason)
        self.assertTrue(
            "operator=producer" in terminationReason
            or "operator=consumer" in terminationReason
        )

    async def test_maintainReconcileIsIdempotentForFailedJob(self) -> None:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(await creator.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
        )
        self._stubNodeStatusesRunning(server=server)
        await self._async_callStartJob(server=server, jobId=job_id)

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.PROCESS_CRASHED,
                detail_message_by_node={
                    node_id: "operator container stopped status=exited exit_code=137"
                    for node_id in request.node_ids
                },
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(side_effect=_async_getNodeStatuses)
        await self._async_callMaintain(server=server, reconcile=True)
        firstReason = await self._async_getTerminationReason(job_id)

        response = await self._async_callMaintain(server=server, reconcile=True)
        self.assertEqual(
            response,
            flow_server_pb2.MaintainResponse(
                accepted=True,
                details="reconciled_jobs=0 failed_jobs=0",
            ),
        )
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertEqual(await self._async_getTerminationReason(job_id), firstReason)

    async def test_startJobSkipsCleanupOnFailureWhenRequested(self) -> None:
        class _LaunchWithStatusClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

            async def GetStatus(self, request):
                _ = request
                return executor_control_service_pb2.GetStatusResponse(
                    status=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                    message="runtime failed",
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        create_status = await creator.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        launch_client = _LaunchWithStatusClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launch_client,
            startJobOperatorReadyTimeoutSeconds=10.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.NOT_STARTED,
                has_heartbeat=False,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(
                server=server,
                jobId=job_id,
                enableDebug=True,
            )
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

        async with self.Session() as session:
            instance_count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabOperatorInstances)
                    .join(TabDagOperators, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
            controller_id = (
                await session.execute(
                    select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()
        self.assertGreater(instance_count, 0)
        self.assertIsNotNone(controller_id)

    async def _async_getDebugEnabled(self, job_id: uuid.UUID) -> bool:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.debug_enabled).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (debug_enabled,) = row
        return debug_enabled

    async def _async_getControllerId(self, job_id: uuid.UUID) -> uuid.UUID | None:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (controller_id,) = row
        return controller_id

    async def _async_getFlowResourceCounts(self, job_id: uuid.UUID) -> dict[str, int]:
        async with self.Session() as session:
            operator_count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabDagOperators)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
            link_count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabDagLinks)
                    .where(TabDagLinks.flow_job_id == job_id)
                )
            ).scalar_one()
            instance_count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabOperatorInstances)
                    .join(TabDagOperators, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
        return {
            "operators": operator_count,
            "links": link_count,
            "instances": instance_count,
        }

    def _buildCleanupRecordingServer(
        self, **buildKwargs: object
    ) -> tuple[FlowServerService, list[str], list[str]]:
        """Build a fresh FlowServerService that records the destructive calls it makes.

        A fresh instance is exactly what a restarted Flow Server (or another
        service replica) looks like: it has no StartJob call frame and therefore
        must read the persisted debug flag from the job row.
        """
        destroyedExecutorIds: list[str] = []
        destroyedControllerIds: list[str] = []

        class _DestroyRecordingExecutorClient(_DelegatingExecutorControlClient):
            async def Destroy(self, request):
                destroyedExecutorIds.append(request.executor_id)
                return await self._real_client.Destroy(request)

        class _DestroyRecordingOpNetClient:
            def __init__(self, realClient) -> None:
                self._realClient = realClient

            def __getattr__(self, name: str):
                return getattr(self._realClient, name)

            async def DestroyControllerResources(self, request):
                destroyedControllerIds.append(request.controller_id)
                return await self._realClient.DestroyControllerResources(request)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_DestroyRecordingExecutorClient(self._executor_control_client),
            opnet_manager_client=_DestroyRecordingOpNetClient(self._opnet_manager_client),
            **buildKwargs,
        )
        return server, destroyedExecutorIds, destroyedControllerIds

    async def _async_startJobWithSuccessfulLaunch(
        self,
        *,
        enableDebug: bool,
        debugHoldSeconds: int | None = None,
    ) -> uuid.UUID:
        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(
            await creator.async_createFlowJob(job_id),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        starter = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
        )
        self._stubNodeStatusesRunning(server=starter)
        await self._async_callStartJob(
            server=starter,
            jobId=job_id,
            enableDebug=enableDebug,
            debugHoldSeconds=debugHoldSeconds,
        )
        self.assertEqual(await self._async_getStatus(job_id), "STARTED")
        return job_id

    async def _async_runMaintainTeardownOnRestartedServer(
        self,
        *,
        job_id: uuid.UUID,
    ) -> tuple[list[str], list[str]]:
        (
            maintainer,
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = self._buildCleanupRecordingServer()

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.PROCESS_CRASHED,
                detail_message_by_node={
                    node_id: "operator container stopped status=exited exit_code=137"
                    for node_id in request.node_ids
                },
            )

        maintainer._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        response = await self._async_callMaintain(server=maintainer, reconcile=True)
        self.assertTrue(response.accepted)
        self.assertIn("failed_jobs=1", response.details)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        return destroyedExecutorIds, destroyedControllerIds

    async def test_startJobPersistsDebugEnabledAtClaimBeforeLaunchFailure(self) -> None:
        """The flag must be durable before any launch work can fail.

        A launch that dies before the STARTED transition still has to leave
        `debug_enabled` true, otherwise the frameless cleanup paths would
        destroy the resources the caller asked to keep.
        """

        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(
            await creator.async_createFlowJob(job_id),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        self.assertIs(await self._async_getDebugEnabled(job_id), False)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.DOWNLOAD_FAILED,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id, enableDebug=True)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertIs(await self._async_getDebugEnabled(job_id), True)
        self.assertGreater(
            (await self._async_getFlowResourceCounts(job_id))["instances"],
            0,
        )
        self.assertIsNotNone(await self._async_getControllerId(job_id))

    async def test_startJobPersistsDebugEnabledForStartedJob(self) -> None:
        debug_job_id = await self._async_startJobWithSuccessfulLaunch(enableDebug=True)
        plain_job_id = await self._async_startJobWithSuccessfulLaunch(enableDebug=False)

        self.assertIs(await self._async_getDebugEnabled(debug_job_id), True)
        self.assertIs(await self._async_getDebugEnabled(plain_job_id), False)

    async def test_maintainOnRestartedServerPreservesDebugEnabledJobResources(self) -> None:
        job_id = await self._async_startJobWithSuccessfulLaunch(enableDebug=True)
        countsBefore = await self._async_getFlowResourceCounts(job_id)
        self.assertGreater(countsBefore["instances"], 0)

        (
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = await self._async_runMaintainTeardownOnRestartedServer(job_id=job_id)

        terminationReason = await self._async_getTerminationReason(job_id)
        self.assertIsNotNone(terminationReason)
        self.assertIn("status=PROCESS_CRASHED", terminationReason)

        self.assertEqual(destroyedExecutorIds, [])
        self.assertEqual(destroyedControllerIds, [])
        self.assertEqual(await self._async_getFlowResourceCounts(job_id), countsBefore)
        self.assertIsNotNone(await self._async_getControllerId(job_id))
        self.assertIs(await self._async_getDebugEnabled(job_id), True)

    async def test_maintainOnRestartedServerCleansNonDebugJobResources(self) -> None:
        job_id = await self._async_startJobWithSuccessfulLaunch(enableDebug=False)
        countsBefore = await self._async_getFlowResourceCounts(job_id)
        self.assertGreater(countsBefore["instances"], 0)

        (
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = await self._async_runMaintainTeardownOnRestartedServer(job_id=job_id)

        self.assertIs(await self._async_getDebugEnabled(job_id), False)
        self.assertEqual(await self._async_getDebugHold(job_id), (None, None))
        self.assertEqual(len(destroyedExecutorIds), countsBefore["instances"])
        self.assertEqual(len(destroyedControllerIds), 1)
        self.assertEqual(
            await self._async_getFlowResourceCounts(job_id),
            {"operators": 0, "links": 0, "instances": 0},
        )
        self.assertIsNone(await self._async_getControllerId(job_id))

    # ------------------------------------------------ debug hold (design 9.2)

    async def _async_getDebugHold(
        self, job_id: uuid.UUID
    ) -> tuple[int | None, timedelta | None]:
        """(debug_hold_seconds, debug_hold_until - last_action_ts) for a row.

        The preserve writes both timestamps from `now()` in one transaction, so
        a finite hold's release time is exactly `last_action_ts + hold`.
        """
        async with self.Session() as session:
            holdSeconds, holdUntil, lastActionTs = (
                await session.execute(
                    select(
                        TabFlowJobs.debug_hold_seconds,
                        TabFlowJobs.debug_hold_until,
                        TabFlowJobs.last_action_ts,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        return holdSeconds, (None if holdUntil is None else holdUntil - lastActionTs)

    async def _async_jobRowExists(self, job_id: uuid.UUID) -> bool:
        async with self.Session() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabFlowJobs)
                    .where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()
        return count == 1

    async def _async_crashStartedJobsOnRestartedServer(self, *, expectedFailed: int) -> None:
        """Fail every STARTED job through a Maintain on a fresh server.

        The real automatic-teardown path (honorDebugPreservation=True) on an
        instance with no StartJob call frame; node statuses are the only
        thing scripted, as a plain coroutine rather than a mock.
        """
        maintainer, _, _ = self._buildCleanupRecordingServer()

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.PROCESS_CRASHED,
            )

        maintainer._opnet_manager_client.GetNodeStatuses = _async_getNodeStatuses
        response = await self._async_callMaintain(server=maintainer, reconcile=True)
        self.assertTrue(response.accepted)
        self.assertIn(f"failed_jobs={expectedFailed}", response.details)

    async def _async_preserveJobWithHold(
        self,
        *,
        enableDebug: bool = False,
        debugHoldSeconds: int | None,
    ) -> tuple[uuid.UUID, dict[str, int]]:
        job_id = await self._async_startJobWithSuccessfulLaunch(
            enableDebug=enableDebug,
            debugHoldSeconds=debugHoldSeconds,
        )
        counts = await self._async_getFlowResourceCounts(job_id)
        self.assertGreater(counts["instances"], 0)
        return job_id, counts

    async def _async_waitUntilDue(self, job_id: uuid.UUID) -> None:
        """Wait on database time, the clock the GC compares against: a hang
        guard of a minute of polling."""
        for _ in range(1200):
            async with self.Session() as session:
                due = (
                    await session.execute(
                        select(TabFlowJobs.debug_hold_until <= func.now()).where(
                            TabFlowJobs.id == job_id
                        )
                    )
                ).scalar_one()
            if due:
                return
            await asyncio.sleep(0.05)
        self.fail(f"job {job_id} never became due")

    async def test_debugHoldReleasesPreservedJobOnceDue(self) -> None:
        job_id, countsBefore = await self._async_preserveJobWithHold(debugHoldSeconds=1)
        self.assertEqual(await self._async_getDebugHold(job_id), (1, None))

        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=1)

        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertEqual(await self._async_getFlowResourceCounts(job_id), countsBefore)
        self.assertIs(await self._async_getDebugEnabled(job_id), True)
        self.assertEqual(
            await self._async_getDebugHold(job_id),
            (1, timedelta(seconds=1)),
        )

        await self._async_waitUntilDue(job_id)
        (
            collector,
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = self._buildCleanupRecordingServer()
        with _captureFlowServerLogs() as captureHandler:
            released = await collector.async_releaseDueDebugHoldsOnce()

        self.assertEqual(released, [job_id])
        self.assertEqual(len(destroyedExecutorIds), countsBefore["instances"])
        self.assertEqual(len(destroyedControllerIds), 1)
        self.assertEqual(
            await self._async_getFlowResourceCounts(job_id),
            {"operators": 0, "links": 0, "instances": 0},
        )
        self.assertIs(await self._async_jobRowExists(job_id), False)
        releasedRecords = [
            record
            for record in captureHandler.records
            if record.__dict__.get(lumesof_logging.EVENT) == "lumeflow.flow.debug_hold.released"
        ]
        self.assertEqual(len(releasedRecords), 1)
        self.assertEqual(
            releasedRecords[0].__dict__.get(lumesof_logging.LUMESOF_JOB_ID), str(job_id)
        )

    async def test_debugHoldZeroIsIndefiniteUntilDeleteJob(self) -> None:
        job_id, countsBefore = await self._async_preserveJobWithHold(debugHoldSeconds=0)
        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=1)

        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertIs(await self._async_getDebugEnabled(job_id), True)
        self.assertEqual(await self._async_getDebugHold(job_id), (0, None))

        collector, destroyedExecutorIds, _ = self._buildCleanupRecordingServer()
        self.assertEqual(await collector.async_releaseDueDebugHoldsOnce(), [])
        self.assertEqual(destroyedExecutorIds, [])
        self.assertEqual(await self._async_getFlowResourceCounts(job_id), countsBefore)

        deleter, deletedExecutorIds, deletedControllerIds = self._buildCleanupRecordingServer()
        delete_stream = _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(job_id)))
        await deleter.async_deleteJob(delete_stream)
        self.assertEqual(len(deletedExecutorIds), countsBefore["instances"])
        self.assertEqual(len(deletedControllerIds), 1)
        self.assertIs(await self._async_jobRowExists(job_id), False)

    async def test_enableDebugWithoutHoldIsHeldIndefinitely(self) -> None:
        job_id, countsBefore = await self._async_preserveJobWithHold(
            enableDebug=True, debugHoldSeconds=None
        )
        self.assertEqual(await self._async_getDebugHold(job_id), (0, None))
        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=1)

        self.assertIs(await self._async_getDebugEnabled(job_id), True)
        self.assertEqual(await self._async_getDebugHold(job_id), (0, None))
        collector, destroyedExecutorIds, _ = self._buildCleanupRecordingServer()
        self.assertEqual(await collector.async_releaseDueDebugHoldsOnce(), [])
        self.assertEqual(destroyedExecutorIds, [])
        self.assertEqual(await self._async_getFlowResourceCounts(job_id), countsBefore)

    async def test_debugHoldTooLongToDateIsKeptIndefinitely(self) -> None:
        """A hold past what timestamptz can date must not fail the preserve.

        `now() + 10^13 s` is past PostgreSQL's last representable instant;
        writing it would fail the very update that records FAILED.
        """
        job_id, countsBefore = await self._async_preserveJobWithHold(
            debugHoldSeconds=10**13
        )
        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=1)

        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertEqual(await self._async_getDebugHold(job_id), (10**13, None))
        self.assertEqual(await self._async_getFlowResourceCounts(job_id), countsBefore)

    async def test_startJobRejectsNegativeDebugHold(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(
            await creator.async_createFlowJob(job_id),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=creator, jobId=job_id, debugHoldSeconds=-1)
        self.assertEqual(ctx.exception.status, Status.INVALID_ARGUMENT)

        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        self.assertIs(await self._async_getDebugEnabled(job_id), False)
        self.assertEqual(await self._async_getDebugHold(job_id), (None, None))
        async with self.Session() as session:
            starterId = (
                await session.execute(
                    select(TabFlowJobs.job_starter_id).where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()
        self.assertIsNone(starterId)

    async def test_debugHoldGcLoopOnNewInstanceReleasesDueJobOnFirstTick(self) -> None:
        """Due rows live in the database, so a restart releases them at once."""
        job_id, countsBefore = await self._async_preserveJobWithHold(debugHoldSeconds=1)
        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=1)
        await self._async_waitUntilDue(job_id)

        # An hour-long interval: only the first, immediate tick can be what
        # releases the job inside this test.
        (
            restarted,
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = self._buildCleanupRecordingServer(debugHoldGcIntervalSeconds=3600.0)
        await restarted.async_startDebugHoldGcLoop()
        try:
            # A hang guard of a minute for the loop's passes on a loaded runner.
            for _ in range(1200):
                if not await self._async_jobRowExists(job_id):
                    break
                await asyncio.sleep(0.05)
        finally:
            await restarted.async_close()

        self.assertIs(await self._async_jobRowExists(job_id), False)
        self.assertEqual(len(destroyedExecutorIds), countsBefore["instances"])
        self.assertEqual(len(destroyedControllerIds), 1)

    async def test_debugHoldGcContinuesPastFailedDeleteAndRetriesIt(self) -> None:
        failingJobId, failingCounts = await self._async_preserveJobWithHold(debugHoldSeconds=1)
        otherJobId, otherCounts = await self._async_preserveJobWithHold(debugHoldSeconds=1)
        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=2)
        await self._async_waitUntilDue(failingJobId)
        await self._async_waitUntilDue(otherJobId)

        collector, destroyedExecutorIds, _ = self._buildCleanupRecordingServer()
        realDelete = collector._async_deleteTerminalJob
        failures: list[uuid.UUID] = []

        async def _async_deleteFailingOnce(jobId: uuid.UUID) -> str:
            if jobId == failingJobId and not failures:
                failures.append(jobId)
                raise GRPCError(Status.UNAVAILABLE, "executor control unavailable")
            return await realDelete(jobId)

        collector._async_deleteTerminalJob = _async_deleteFailingOnce

        self.assertEqual(await collector.async_releaseDueDebugHoldsOnce(), [otherJobId])
        self.assertEqual(failures, [failingJobId])
        self.assertIs(await self._async_jobRowExists(otherJobId), False)
        self.assertIs(await self._async_jobRowExists(failingJobId), True)
        self.assertEqual(await self._async_getFlowResourceCounts(failingJobId), failingCounts)
        self.assertEqual(len(destroyedExecutorIds), otherCounts["instances"])

        self.assertEqual(await collector.async_releaseDueDebugHoldsOnce(), [failingJobId])
        self.assertIs(await self._async_jobRowExists(failingJobId), False)
        self.assertEqual(
            len(destroyedExecutorIds),
            otherCounts["instances"] + failingCounts["instances"],
        )

    async def test_debugHoldGcLoopSurvivesFailedPass(self) -> None:
        job_id, _ = await self._async_preserveJobWithHold(debugHoldSeconds=1)
        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=1)
        await self._async_waitUntilDue(job_id)

        collector = self._buildFlowServer(
            enableCreateLoop=False, debugHoldGcIntervalSeconds=0.05
        )
        realPass = collector.async_releaseDueDebugHoldsOnce
        passes: list[str] = []

        async def _async_passFailingOnce() -> list[uuid.UUID]:
            if not passes:
                passes.append("failed")
                raise RuntimeError("database unavailable")
            passes.append("ran")
            return await realPass()

        collector.async_releaseDueDebugHoldsOnce = _async_passFailingOnce
        await collector.async_startDebugHoldGcLoop()
        try:
            # A hang guard of a minute for the loop's passes on a loaded runner.
            for _ in range(1200):
                if not await self._async_jobRowExists(job_id):
                    break
                await asyncio.sleep(0.05)
        finally:
            await collector.async_close()

        self.assertEqual(passes[0], "failed")
        self.assertIn("ran", passes)
        self.assertIs(await self._async_jobRowExists(job_id), False)

    async def test_debugHoldOnStartJobLaunchFailureIsDatedWithFailedAndReleased(self) -> None:
        """A launch-time failure dates a finite hold in the FAILED write itself.

        The StartJob failure path writes FAILED through `_async_markJobFailed`
        and then preserves with no final status of its own, so the release
        time must land in that one statement; a separate later write could be
        lost and leave the hold indefinite.
        """

        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        self.assertEqual(
            await creator.async_createFlowJob(job_id),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        starter = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=_SuccessfulLaunchClient(self._executor_control_client),
            # The download failure, not this bound, ends the start.
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.01,
        )

        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                default_status=opnet_types_pb2.DOWNLOAD_FAILED,
            )

        starter._opnet_manager_client.GetNodeStatuses = _async_getNodeStatuses

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=starter, jobId=job_id, debugHoldSeconds=1)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertIs(await self._async_getDebugEnabled(job_id), True)
        self.assertEqual(
            await self._async_getDebugHold(job_id),
            (1, timedelta(seconds=1)),
        )
        countsBefore = await self._async_getFlowResourceCounts(job_id)
        self.assertGreater(countsBefore["instances"], 0)

        await self._async_waitUntilDue(job_id)
        (
            collector,
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = self._buildCleanupRecordingServer()
        self.assertEqual(await collector.async_releaseDueDebugHoldsOnce(), [job_id])
        self.assertEqual(len(destroyedExecutorIds), countsBefore["instances"])
        self.assertEqual(len(destroyedControllerIds), 1)
        self.assertIs(await self._async_jobRowExists(job_id), False)

    async def test_debugHoldGcPassStopsOnceStopEventIsSet(self) -> None:
        firstJobId, firstCounts = await self._async_preserveJobWithHold(debugHoldSeconds=1)
        secondJobId, secondCounts = await self._async_preserveJobWithHold(debugHoldSeconds=1)
        await self._async_crashStartedJobsOnRestartedServer(expectedFailed=2)
        await self._async_waitUntilDue(firstJobId)
        await self._async_waitUntilDue(secondJobId)

        collector, destroyedExecutorIds, _ = self._buildCleanupRecordingServer()
        collector._debugHoldGcStopEvent.set()

        self.assertEqual(await collector.async_releaseDueDebugHoldsOnce(), [])
        self.assertEqual(destroyedExecutorIds, [])
        self.assertIs(await self._async_jobRowExists(firstJobId), True)
        self.assertIs(await self._async_jobRowExists(secondJobId), True)
        self.assertEqual(await self._async_getFlowResourceCounts(firstJobId), firstCounts)
        self.assertEqual(await self._async_getFlowResourceCounts(secondJobId), secondCounts)

        # Cleared, the same instance releases both: the stop, not the rows,
        # is what held them. This also leaves no due rows for later tests.
        collector._debugHoldGcStopEvent.clear()
        self.assertCountEqual(
            await collector.async_releaseDueDebugHoldsOnce(), [firstJobId, secondJobId]
        )
        self.assertIs(await self._async_jobRowExists(firstJobId), False)
        self.assertIs(await self._async_jobRowExists(secondJobId), False)

    async def test_deleteJobCleansResourcesPreservedForDebugEnabledJob(self) -> None:
        job_id = await self._async_startJobWithSuccessfulLaunch(enableDebug=True)
        countsBefore = await self._async_getFlowResourceCounts(job_id)
        self.assertGreater(countsBefore["instances"], 0)

        await self._async_runMaintainTeardownOnRestartedServer(job_id=job_id)
        self.assertEqual(await self._async_getFlowResourceCounts(job_id), countsBefore)

        (
            deleter,
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = self._buildCleanupRecordingServer()
        delete_stream = _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(job_id)))
        await deleter.async_deleteJob(delete_stream)
        self.assertEqual(
            delete_stream.response,
            flow_server_pb2.DeleteJobResponse(job_id=str(job_id)),
        )

        self.assertEqual(len(destroyedExecutorIds), countsBefore["instances"])
        self.assertEqual(len(destroyedControllerIds), 1)
        self.assertEqual(
            await self._async_getFlowResourceCounts(job_id),
            {"operators": 0, "links": 0, "instances": 0},
        )
        async with self.Session() as session:
            job_count = (
                await session.execute(
                    select(func.count()).select_from(TabFlowJobs).where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()
        self.assertEqual(job_count, 0)

    async def test_cancelJobCleansResourcesForDebugEnabledJob(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        executor_ids_by_operator: dict[uuid.UUID, uuid.UUID] = {}
        for operator_id in operator_ids.values():
            executor_ids_by_operator[operator_id] = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == job_id)
                .values(
                    status="CANCEL_PENDING",
                    debug_enabled=True,
                    last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
                )
            )
            for operator_name, operator_id in operator_ids.items():
                node_id = uuid.uuid4()
                await session.execute(
                    insert(TabNodes).values(
                        id=node_id,
                        controller_id=controller_id,
                        name=f"{operator_name}-0",
                    )
                )
                await session.execute(
                    insert(TabExecutors).values(
                        id=executor_ids_by_operator[operator_id],
                        flow_job_id=job_id,
                        name=f"{operator_name}-0",
                        executor_type="LOCAL_EXECUTOR",
                        serialized_executor=b"{}",
                    )
                )
                await session.execute(
                    insert(TabOperatorInstances).values(
                        operator_id=operator_id,
                        slot_index=0,
                        node_id=node_id,
                        executor_id=executor_ids_by_operator[operator_id],
                    )
                )

        (
            canceller,
            destroyedExecutorIds,
            destroyedControllerIds,
        ) = self._buildCleanupRecordingServer()
        processed = await canceller._async_createLoopOnce()
        await canceller._async_awaitCreateLoopJobs()
        self.assertEqual(processed, 1)

        self.assertEqual(await self._async_getStatus(job_id), "CANCELLED")
        self.assertIsNone(await self._async_getControllerId(job_id))
        self.assertEqual(
            await self._async_getFlowResourceCounts(job_id),
            {"operators": 0, "links": 0, "instances": 0},
        )
        self.assertEqual(
            sorted(destroyedExecutorIds),
            sorted(str(executor_id) for executor_id in executor_ids_by_operator.values()),
        )
        self.assertEqual(destroyedControllerIds, [str(controller_id)])

    def _buildWorkloadOnlyService(self, **overrides) -> FlowServerService:
        """A service wired for the typed-workload builder and nothing else.

        `launchSettings` is handed in rather than resolved, because these tests
        are about what Flow Server renders into the workload, not about the
        config round trip -- which `test_startJobKubernetes*` already covers
        against a real ClusterConfigService.
        """
        kwargs = dict(
            session_maker=self.Session,
            cluster_id=self.cluster_id,
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
            enableCreateLoop=False,
            opnetControllerTarget="unix:///tmp/opnet-controller.sock",
            sidecarBraftSubstrateTarget="unix:///tmp/opnet-substrate.sock",
            sidecarBraftControlTarget="unix:///tmp/opnet-control.sock",
            launchSettings=_DEFAULT_TEST_LAUNCH_SETTINGS,
        )
        kwargs.update(overrides)
        service = FlowServerService(**kwargs)
        self.addAsyncCleanup(service.async_close)
        return service

    async def _async_buildWorkload(
        self,
        *,
        service: FlowServerService,
        operator: dag_pb2.Operator,
        dag: dag_pb2.Dag | None = None,
    ):
        # The operator has to be *in* the graph, because the real caller reaches
        # here from the job's own DAG and the launch resolves the operator's
        # workload identity out of it. A DAG without the operator is a shape no
        # caller produces, and the launch rightly refuses one.
        effectiveDag = dag_pb2.Dag() if dag is None else dag
        if not any(
            existing.name == operator.name for existing in effectiveDag.operators
        ):
            effectiveDag = dag_pb2.Dag()
            effectiveDag.CopyFrom(dag_pb2.Dag() if dag is None else dag)
            effectiveDag.operators.add().CopyFrom(operator)
        request = await service._async_buildKubernetesLaunchRequest(
            jobId=uuid.UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
            sidecarJobId=uuid.UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
            executorId="executor-1",
            nodeId="node-1",
            nodeBindToken="nbt-node-1",
            operator=operator,
            dag=effectiveDag,
            substrate="braft",
            loggingAppId="",
        )
        return request.workload

    @staticmethod
    def _sidecarPortSpecs(workload) -> set[str]:
        prefix = "--braft_opnet_sidecar_opnet_ports="
        for token in workload.sidecar_container.argv:
            if token.startswith(prefix):
                return set(token[len(prefix):].split(";"))
        raise AssertionError(
            f"no opnet-ports flag in {list(workload.sidecar_container.argv)}"
        )

    @staticmethod
    def _buildIngressOperator(name: str = "operator-1") -> dag_pb2.Operator:
        operator = dag_pb2.Operator(name=name, image_url="operator:image")
        operator.ports.add(
            name="in",
            direction=dag_pb2.Port.INGRESS,
            payload_type=opnet_types_pb2.OpNetPayloadType(
                type_url="type://example",
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            ),
        )
        return operator

    async def test_workloadSidecarEnvCarriesLogLevelAndOperatorServiceName(self) -> None:
        service = self._buildWorkloadOnlyService(sidecarLogLevel="debug")

        workload = await self._async_buildWorkload(
            service=service,
            operator=self._buildIngressOperator(),
        )

        env = dict(workload.sidecar_container.env)
        self.assertEqual(env["LUMESOF_LOG_LEVEL"], "DEBUG")
        self.assertEqual(
            env["LUMESOF_OTEL_SERVICE_NAME"],
            "braft-opnet-sidecar.operator-1",
        )

    async def test_workloadCarriesScatterGatherPortSpecs(self) -> None:
        # Logical scatter/gather ports collapse onto one synthetic payload
        # descriptor per logical port, with the subport names carried alongside.
        # The rendering is Flow Server's, and this is the only test of it.
        service = self._buildWorkloadOnlyService()

        operator = self._buildIngressOperator()
        operator.ports[0].payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                type_url="type://example.input",
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            )
        )
        scatter_port = operator.scatter_ports.add()
        scatter_port.name = "fanout"
        scatter_left = scatter_port.egress_subports.add()
        scatter_left.name = "left"
        scatter_left.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                type_url="type://left",
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            )
        )
        scatter_right = scatter_port.egress_subports.add()
        scatter_right.name = "right"
        scatter_right.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                type_url="type://right",
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            )
        )
        gather_port = operator.gather_ports.add()
        gather_port.name = "fanin"
        gather_left = gather_port.ingress_subports.add()
        gather_left.name = "left"
        gather_left.payload_type.CopyFrom(scatter_left.payload_type)
        gather_right = gather_port.ingress_subports.add()
        gather_right.name = "right"
        gather_right.payload_type.CopyFrom(scatter_right.payload_type)

        workload = await self._async_buildWorkload(service=service, operator=operator)

        portSpecs = self._sidecarPortSpecs(workload)
        self.assertIn("in,INGRESS,type://example.input,PROTO", portSpecs)
        self.assertIn(
            "fanout,SCATTER,type.googleapis.com/lumecode.lumeflow.runtime.v1.ScatterGatherPort,PROTO,left|right",
            portSpecs,
        )
        self.assertIn(
            "fanin,GATHER,type.googleapis.com/lumecode.lumeflow.runtime.v1.ScatterGatherPort,PROTO,left|right",
            portSpecs,
        )

    async def test_workloadRendersOperatorInitArgsOntoTheOperatorArgv(self) -> None:
        # Rendered as final `--key value` tokens on the *operator's* argv, not
        # handed to the sidecar as a JSON blob: the sidecar launches no operator
        # process, so there is no later step that would expand one.
        #
        # Why this argv must be sorted, and why the assertion needs six keys.
        #
        # `init_args` is a protobuf map. **A protobuf map has no insertion
        # order**: under the upb implementation this test runs on, iteration
        # order is randomized per process, so nothing about the order the keys
        # are written below constrains the order they come back out. A renderer
        # that iterates the map therefore produces a different argv from one run
        # to the next in the same binary.
        #
        # That is not cosmetic. This argv becomes the operator container's
        # `args` in the rendered Deployment, and `computeCanonicalSpecHash`
        # serializes the Deployment as JSON with `sort_keys=True`, which
        # canonicalizes mappings but preserves list order. An unsorted argv is
        # therefore a spec hash that differs between two Flow Server processes,
        # or across one process restarting, and §7.5's identity check reads that
        # as a divergent spec: the 409 is resolved against a mismatched hash and
        # raises KubernetesSpecConflictError, which the design makes terminal.
        #
        # Six keys rather than two is the whole point of the fixture. With two
        # keys a random iteration order matches sorted order half the time, so a
        # two-key assertion passes about half of all runs even with the sort
        # removed -- it cannot pin the behaviour it names. With six keys the
        # probability is 1/720, measured at 0/200 fresh processes.
        service = self._buildWorkloadOnlyService()

        operator = self._buildIngressOperator(name="op-1")
        # Written in reverse-sorted order. This does not steer upb, which
        # ignores it; it means an implementation that *did* preserve insertion
        # order would also fail, so the assertion does not quietly depend on
        # which protobuf runtime is linked.
        operator.init_args["window_ms"] = "250"
        operator.init_args["threshold"] = "5"
        operator.init_args["retries"] = "3"
        operator.init_args["mode"] = "fast"
        operator.init_args["batch_size"] = "64"
        operator.init_args["alpha"] = "0.5"

        workload = await self._async_buildWorkload(service=service, operator=operator)

        operatorArgv = list(workload.operator_container.argv)
        self.assertEqual(
            operatorArgv[0],
            "--sidecar-uri=unix:///var/run/lumeflow/opnet/sidecar.sock",
        )
        self.assertEqual(
            operatorArgv[1:],
            [
                "--alpha", "0.5",
                "--batch_size", "64",
                "--mode", "fast",
                "--retries", "3",
                "--threshold", "5",
                "--window_ms", "250",
            ],
        )
        sidecarArgv = list(workload.sidecar_container.argv)
        self.assertNotIn("--braft_opnet_sidecar_operator_init_args", sidecarArgv)
        self.assertNotIn("--operator-init-args", sidecarArgv)

    async def test_workloadCarriesTheClustersDeliveryLeaseToTheOperator(self) -> None:
        # The operator SDK renews every held delivery within the substrate's
        # lease; Flow Server hands it the cluster's value, not the SDK default.
        service = self._buildWorkloadOnlyService(operatorDeliveryLeaseMs=12_345)

        workload = await self._async_buildWorkload(
            service=service,
            operator=self._buildIngressOperator(name="op-1"),
        )

        self.assertEqual(workload.operator_container.env["LUMEFLOW_OPERATOR_DELIVERY_LEASE_MS"], "12345")
        # The sidecar checks its data-plane retry budget against the same lease.
        self.assertIn("--braft_opnet_sidecar_delivery_lease_ms=12345", list(workload.sidecar_container.argv))

    async def test_workloadWithNoInitArgsCarriesOnlyTheSidecarUri(self) -> None:
        service = self._buildWorkloadOnlyService()

        workload = await self._async_buildWorkload(
            service=service,
            operator=self._buildIngressOperator(name="op-1"),
        )

        self.assertEqual(
            list(workload.operator_container.argv),
            ["--sidecar-uri=unix:///var/run/lumeflow/opnet/sidecar.sock"],
        )

    async def test_startJobFailsForNonCreatedJob(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("Job is not startable.", str(ctx.exception.message))
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")

    async def test_startJobAllowsSingleClaimWithConcurrentRequests(self) -> None:
        class _BlockingLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client
                self.started = asyncio.Event()
                self.proceed = asyncio.Event()

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                self.started.set()
                await self.proceed.wait()
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        create_status = await creator.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        blocking_client = _BlockingLaunchClient(self._executor_control_client)
        server_a = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=blocking_client,
        )
        server_b = self._buildFlowServer(enableCreateLoop=False)
        self._stubNodeStatusesRunning(server=server_a)

        start_task = asyncio.create_task(self._async_callStartJob(server=server_a, jobId=job_id))
        await asyncio.wait_for(blocking_client.started.wait(), timeout=5)
        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server_b, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        blocking_client.proceed.set()
        await start_task
        self.assertEqual(await self._async_getStatus(job_id), "STARTED")

    async def test_startJobLeaseAllowsRecoveryAfterLaunchFailure(self) -> None:
        class _FailOnceLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client
                self._failed = False

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                if not self._failed:
                    self._failed = True
                    raise RuntimeError("simulated launch crash")
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        creator = self._buildFlowServer(enableCreateLoop=False)
        create_status = await creator.async_createFlowJob(job_id)
        self.assertEqual(create_status, flow_server_pb2.JOB_STATUS_CREATED)

        failing_client = _FailOnceLaunchClient(self._executor_control_client)
        short_lease_server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=failing_client,
            startJobLeaseSeconds=1.0,
        )
        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=short_lease_server, jobId=job_id)
        self.assertEqual(ctx.exception.status, Status.UNAVAILABLE)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")

    async def test_createFlowJobRecoversAfterCrashAtDagOperators(self) -> None:
        await self._async_assertCreateFlowJobRecoversAfterInjectedCrash(
            methodName="_async_createDagOperators",
        )

    async def test_createFlowJobRecoversAfterCrashAtDagLinks(self) -> None:
        await self._async_assertCreateFlowJobRecoversAfterInjectedCrash(
            methodName="_async_createDagLinks",
            expectFailClosed=True,
        )

    async def test_createFlowJobRecoversAfterCrashAtOperatorInstances(self) -> None:
        await self._async_assertCreateFlowJobRecoversAfterInjectedCrash(
            methodName="_async_createOperatorInstances",
        )

    async def test_createFlowJobRecoversAfterCrashAtMarkCreated(self) -> None:
        await self._async_assertCreateFlowJobRecoversAfterInjectedCrash(
            methodName="_async_markJobCreated",
        )

    async def test_createFlowJobRecoversAfterCrashAfterControllerStep(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        original_method = server._async_createFlowJobController
        crashed = False

        async def _async_crashAfterControllerStep(*args, **kwargs):
            nonlocal crashed
            result = await original_method(*args, **kwargs)
            if not crashed:
                crashed = True
                raise RuntimeError("simulated crash after controller step")
            return result

        server._async_createFlowJobController = _async_crashAfterControllerStep
        with self.assertRaises(RuntimeError):
            await server.async_createFlowJob(job_id)

        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")
        await self._async_markJobStale(job_id)
        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)
        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createFlowJobRecoversAfterSequentialStageCrashes(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        method_names = (
            "_async_createFlowJobController",
            "_async_createDagOperators",
            "_async_createOperatorInstances",
            "_async_markJobCreated",
        )
        crashed_once: dict[str, bool] = {name: False for name in method_names}
        originals = {name: getattr(server, name) for name in method_names}

        for method_name, original in originals.items():
            async def _async_crashOnce(*args, _methodName=method_name, _original=original, **kwargs):
                result = await _original(*args, **kwargs)
                if not crashed_once[_methodName]:
                    crashed_once[_methodName] = True
                    raise RuntimeError(f"simulated crash at {_methodName}")
                return result

            setattr(server, method_name, _async_crashOnce)

        for _ in range(10):
            try:
                await server.async_createFlowJob(job_id)
            except RuntimeError:
                pass
            if await self._async_getStatus(job_id) == "CREATED":
                break
            await self._async_markJobStale(job_id)

        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createFlowJobConcurrentServicesDoNotClobber(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server_1 = self._buildFlowServer(enableCreateLoop=False)
        server_2 = self._buildFlowServer(enableCreateLoop=False)

        results = await asyncio.gather(
            server_1.async_createFlowJob(job_id),
            server_2.async_createFlowJob(job_id),
        )
        self.assertIn(flow_server_pb2.JOB_STATUS_CREATED, results)
        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createFlowJobReturnsUnknownWhenOperatorInstanceInsertSerializationFails(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)

        def _should_raise(statement):
            if (
                getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabOperatorInstances.__table__
            ):
                return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_UNKNOWN)
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")

    def _makeLeaseSerializationError(self) -> DBAPIError:
        """A DBAPIError like the one asyncpg raises on a PostgreSQL serialization conflict."""

        class SerializationError(Exception):
            pass

        return DBAPIError(
            "UPDATE tab_flow_jobs",
            {},
            SerializationError("could not serialize access due to concurrent update"),
        )

    def _flowJobUpdateColumns(self, statement) -> set[str] | None:
        """Return the column names an UPDATE of tab_flow_jobs sets, or None for other statements."""
        if getattr(statement, "__visit_name__", "") != "update":
            return None
        if getattr(getattr(statement, "table", None), "name", None) != TabFlowJobs.__tablename__:
            return None
        return {getattr(column, "key", str(column)) for column in (statement._values or {})}

    def _isMutationLeaseRenew(self, statement) -> bool:
        return self._flowJobUpdateColumns(statement) == {"mutation_lease_expires_ts", "last_action_ts"}

    def _isMutationLeaseRelease(self, statement) -> bool:
        return self._flowJobUpdateColumns(statement) == {
            "mutation_lease_owner_id",
            "mutation_lease_token",
            "mutation_lease_expires_ts",
            "last_action_ts",
        }

    def _isMutationLeaseTerminalClear(self, statement) -> bool:
        columns = self._flowJobUpdateColumns(statement)
        return columns is not None and {"status", "mutation_lease_owner_id"} <= columns

    def _captureFlowServerLogs(self) -> _CaptureHandler:
        handler = _CaptureHandler()
        handler.setLevel(logging.INFO)
        flow_server_module.logger.addHandler(handler)
        self.addCleanup(flow_server_module.logger.removeHandler, handler)
        return handler

    async def _async_claimLeaseForDirectCall(self) -> tuple[FlowServerService, uuid.UUID, uuid.UUID]:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        mutation_lease_token = await server._async_tryClaimMutationLease(jobId=job_id)
        self.assertIsInstance(mutation_lease_token, uuid.UUID)
        return server, job_id, mutation_lease_token

    async def test_renewMutationLeaseRetriesSerializationConflict(self) -> None:
        server, job_id, mutation_lease_token = await self._async_claimLeaseForDirectCall()
        _, _, expires_before = await self._async_getMutationLease(job_id)
        logs = self._captureFlowServerLogs()
        renew_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseRenew(statement):
                return False
            renew_attempts["n"] += 1
            if renew_attempts["n"] == 1:
                return self._makeLeaseSerializationError()
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            renewed = await server._async_renewMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutation_lease_token,
            )

        self.assertTrue(renewed)
        self.assertEqual(renew_attempts["n"], 2)
        owner_id, lease_token, expires_after = await self._async_getMutationLease(job_id)
        self.assertEqual(owner_id, server._mutationLeaseOwnerId)
        self.assertEqual(lease_token, mutation_lease_token)
        self.assertGreaterEqual(expires_after, expires_before)
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")
        self.assertNotIn(
            "Mutation lease renew failed",
            [record.getMessage() for record in logs.records],
        )

    async def test_renewMutationLeaseReturnsFalseOnNonRetryableError(self) -> None:
        server, job_id, mutation_lease_token = await self._async_claimLeaseForDirectCall()
        logs = self._captureFlowServerLogs()
        renew_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseRenew(statement):
                return False
            renew_attempts["n"] += 1
            return DBAPIError("UPDATE tab_flow_jobs", {}, Exception("boom"))

        with self._patchAsyncSessionExecute(_should_raise):
            renewed = await server._async_renewMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutation_lease_token,
            )

        self.assertFalse(renewed)
        self.assertEqual(renew_attempts["n"], 1)
        warnings = [
            record.getMessage() for record in logs.records if record.levelno == logging.WARNING
        ]
        self.assertEqual(warnings, ["Mutation lease renew failed"])

    async def test_releaseMutationLeaseRetriesSerializationConflict(self) -> None:
        server, job_id, mutation_lease_token = await self._async_claimLeaseForDirectCall()
        logs = self._captureFlowServerLogs()
        release_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseRelease(statement):
                return False
            release_attempts["n"] += 1
            if release_attempts["n"] == 1:
                return self._makeLeaseSerializationError()
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            released = await server._async_releaseMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutation_lease_token,
                rewindForRetry=False,
            )

        self.assertTrue(released)
        self.assertEqual(release_attempts["n"], 2)
        self.assertEqual(await self._async_getMutationLease(job_id), (None, None, None))
        self.assertNotIn(
            "Mutation lease release failed",
            [record.getMessage() for record in logs.records],
        )

    async def test_releaseMutationLeaseReturnsFalseOnNonRetryableError(self) -> None:
        server, job_id, mutation_lease_token = await self._async_claimLeaseForDirectCall()
        logs = self._captureFlowServerLogs()
        release_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseRelease(statement):
                return False
            release_attempts["n"] += 1
            return DBAPIError("UPDATE tab_flow_jobs", {}, Exception("boom"))

        with self._patchAsyncSessionExecute(_should_raise):
            released = await server._async_releaseMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutation_lease_token,
                rewindForRetry=True,
            )

        self.assertFalse(released)
        self.assertEqual(release_attempts["n"], 1)
        warnings = [
            record.getMessage() for record in logs.records if record.levelno == logging.WARNING
        ]
        self.assertEqual(warnings, ["Mutation lease release failed"])
        owner_id, lease_token, _ = await self._async_getMutationLease(job_id)
        self.assertEqual(owner_id, server._mutationLeaseOwnerId)
        self.assertEqual(lease_token, mutation_lease_token)

    async def test_clearMutationLeaseOnTerminalTransitionRetriesSerializationConflict(self) -> None:
        server, job_id, mutation_lease_token = await self._async_claimLeaseForDirectCall()
        logs = self._captureFlowServerLogs()
        clear_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseTerminalClear(statement):
                return False
            clear_attempts["n"] += 1
            if clear_attempts["n"] == 1:
                return self._makeLeaseSerializationError()
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            cleared = await server._async_clearMutationLeaseOnTerminalTransition(
                jobId=job_id,
                mutationLeaseToken=mutation_lease_token,
                terminalStatus="CREATED",
            )

        self.assertTrue(cleared)
        self.assertEqual(clear_attempts["n"], 2)
        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        self.assertEqual(await self._async_getMutationLease(job_id), (None, None, None))
        self.assertNotIn(
            "Mutation lease terminal clear failed",
            [record.getMessage() for record in logs.records],
        )

    async def test_clearMutationLeaseOnTerminalTransitionReturnsFalseOnNonRetryableError(self) -> None:
        server, job_id, mutation_lease_token = await self._async_claimLeaseForDirectCall()
        logs = self._captureFlowServerLogs()
        clear_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseTerminalClear(statement):
                return False
            clear_attempts["n"] += 1
            return DBAPIError("UPDATE tab_flow_jobs", {}, Exception("boom"))

        with self._patchAsyncSessionExecute(_should_raise):
            cleared = await server._async_clearMutationLeaseOnTerminalTransition(
                jobId=job_id,
                mutationLeaseToken=mutation_lease_token,
                terminalStatus="CREATED",
            )

        self.assertFalse(cleared)
        self.assertEqual(clear_attempts["n"], 1)
        warnings = [
            record.getMessage() for record in logs.records if record.levelno == logging.WARNING
        ]
        self.assertEqual(warnings, ["Mutation lease terminal clear failed"])
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")
        owner_id, lease_token, _ = await self._async_getMutationLease(job_id)
        self.assertEqual(owner_id, server._mutationLeaseOwnerId)
        self.assertEqual(lease_token, mutation_lease_token)

    async def test_createFlowJobSurvivesLeaseRenewSerializationConflict(self) -> None:
        # The 2026-10-30 smoke run failed the job when one lease renewal hit a
        # PostgreSQL serialization conflict. One conflict must not fail the job.
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        renew_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseRenew(statement):
                return False
            renew_attempts["n"] += 1
            if renew_attempts["n"] == 1:
                return self._makeLeaseSerializationError()
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server.async_createFlowJob(job_id)

        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)
        self.assertGreaterEqual(renew_attempts["n"], 2)
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createFlowJobSurvivesTerminalClearSerializationConflict(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        clear_attempts = {"n": 0}

        def _should_raise(statement):
            if not self._isMutationLeaseTerminalClear(statement):
                return False
            clear_attempts["n"] += 1
            if clear_attempts["n"] == 1:
                return self._makeLeaseSerializationError()
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server.async_createFlowJob(job_id)

        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)
        self.assertEqual(clear_attempts["n"], 2)
        self.assertEqual(await self._async_getMutationLease(job_id), (None, None, None))
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createLoopConcurrentServicesDoNotDuplicateWork(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server_1 = self._buildFlowServer(enableCreateLoop=False)
        server_2 = self._buildFlowServer(enableCreateLoop=False)

        processed = await asyncio.gather(
            server_1._async_createLoopOnce(),
            server_2._async_createLoopOnce(),
        )
        await asyncio.gather(
            server_1._async_awaitCreateLoopJobs(),
            server_2._async_awaitCreateLoopJobs(),
        )
        self.assertIn(sum(processed), (1, 2))
        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createLoopWithTwoActiveServicesRemainsIdempotent(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server_1 = self._buildFlowServer(
            enableCreateLoop=True,
            createLoopIntervalSeconds=0.05,
        )
        server_2 = self._buildFlowServer(
            enableCreateLoop=True,
            createLoopIntervalSeconds=0.05,
        )
        self.addAsyncCleanup(server_1.async_close)
        self.addAsyncCleanup(server_2.async_close)

        for _ in range(60):
            if await self._async_getStatus(job_id) == "CREATED":
                break
            await asyncio.sleep(0.05)

        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createLoopClaimLostDoesNotMarkJobRetryable(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server_1 = self._buildFlowServer(enableCreateLoop=False)
        server_2 = self._buildFlowServer(enableCreateLoop=False)
        claim_started = asyncio.Event()
        release_claim = asyncio.Event()

        async def _async_blockClaimedCreateJob(*, job_id: uuid.UUID, mutationLeaseToken: uuid.UUID):
            claim_started.set()
            await release_claim.wait()
            return flow_server_module._CreateFlowResult(
                outcome=flow_server_module._CreateFlowOutcome.RETRYABLE_ERROR,
                jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
            )

        server_1._async_runClaimedCreateFlowJob = AsyncMock(
            side_effect=_async_blockClaimedCreateJob
        )
        server_2._async_makeCreateJobRetryable = AsyncMock(
            wraps=server_2._async_makeCreateJobRetryable
        )

        await server_1._async_createLoopOnce()
        await claim_started.wait()
        await server_2._async_createLoopOnce()
        await server_2._async_awaitCreateLoopJobs()

        server_2._async_makeCreateJobRetryable.assert_not_awaited()
        owner_id, lease_token, expires_ts = await self._async_getMutationLease(job_id)
        self.assertEqual(owner_id, server_1._mutationLeaseOwnerId)
        self.assertIsNotNone(lease_token)
        self.assertIsNotNone(expires_ts)

        release_claim.set()
        await server_1._async_awaitCreateLoopJobs()

    async def test_markJobCreatedRequiresCurrentMutationLeaseToken(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server_1 = self._buildFlowServer(enableCreateLoop=False)
        server_2 = self._buildFlowServer(enableCreateLoop=False)

        mutation_lease_token = await server_1._async_tryClaimMutationLease(jobId=job_id)
        self.assertIsNotNone(mutation_lease_token)

        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == job_id)
                .values(
                    mutation_lease_owner_id=server_2._mutationLeaseOwnerId,
                    mutation_lease_token=uuid.uuid4(),
                    mutation_lease_expires_ts=func.now() + text("INTERVAL '120 seconds'"),
                    last_action_ts=func.now(),
                )
            )

        active_token = flow_server_module._activeMutationLeaseToken.set(mutation_lease_token)
        try:
            with self.assertRaises(flow_server_module._MutationLeaseLostError):
                await server_1._async_markJobCreated(job_id)
        finally:
            flow_server_module._activeMutationLeaseToken.reset(active_token)

        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")

    async def test_createFlowJobDoesNotMarkCreatedWhenMaterializationIsIncomplete(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        real_load_materialized_instances = server._async_loadMaterializedInstancesForJob
        load_calls = 0

        async def _async_loadIncompleteMaterialization(job_id: uuid.UUID):
            nonlocal load_calls
            load_calls += 1
            instances = await real_load_materialized_instances(job_id)
            if load_calls == 2 and instances:
                first_key = next(iter(instances))
                instances = dict(instances)
                instances.pop(first_key, None)
            return instances

        with patch.object(
            server,
            "_async_loadMaterializedInstancesForJob",
            AsyncMock(side_effect=_async_loadIncompleteMaterialization),
        ):
            with patch.object(
                server,
                "_async_markJobCreated",
                AsyncMock(wraps=server._async_markJobCreated),
            ) as mark_created_mock:
                result = await server.async_createFlowJob(job_id)

        self.assertEqual(result, flow_server_pb2.JOB_STATUS_UNKNOWN)
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")
        mark_created_mock.assert_not_awaited()

    async def test_createLoopAllowsTakeoverAfterLeaseExpiry(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server_1 = self._buildFlowServer(
            enableCreateLoop=False,
            mutationLeaseSeconds=1.0,
        )
        server_2 = self._buildFlowServer(
            enableCreateLoop=False,
            mutationLeaseSeconds=1.0,
        )
        claim_started = asyncio.Event()
        release_claim = asyncio.Event()

        async def _async_stallClaimedCreateJob(*, job_id: uuid.UUID, mutationLeaseToken: uuid.UUID):
            claim_started.set()
            await release_claim.wait()
            return flow_server_module._CreateFlowResult(
                outcome=flow_server_module._CreateFlowOutcome.CLAIM_LOST,
                jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
            )

        server_1._async_runClaimedCreateFlowJob = AsyncMock(
            side_effect=_async_stallClaimedCreateJob
        )

        await server_1._async_createLoopOnce()
        await claim_started.wait()
        await asyncio.sleep(1.2)
        await server_2._async_createLoopOnce()
        await server_2._async_awaitCreateLoopJobs()
        release_claim.set()
        await server_1._async_awaitCreateLoopJobs()

        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createLoopWithTwoActiveServicesRetriesAfterTransientOperatorInstanceSerializationFailure(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        injected_conflict = False
        stale_marked = False

        def _should_raise(statement):
            nonlocal injected_conflict
            if (
                not injected_conflict
                and getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabOperatorInstances.__table__
            ):
                injected_conflict = True
                return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            server_1 = self._buildFlowServer(
                enableCreateLoop=True,
                createLoopIntervalSeconds=0.05,
            )
            server_2 = self._buildFlowServer(
                enableCreateLoop=True,
                createLoopIntervalSeconds=0.05,
            )
            self.addAsyncCleanup(server_1.async_close)
            self.addAsyncCleanup(server_2.async_close)

            for _ in range(240):
                status = await self._async_getStatus(job_id)
                if status == "CREATED":
                    break
                if injected_conflict and status == "SUBMITTED" and not stale_marked:
                    await self._async_markJobStale(job_id)
                    stale_marked = True
                await asyncio.sleep(0.05)

        self.assertTrue(injected_conflict)
        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        await self._async_assertDagMaterializedCounts(job_id)
        await self._async_assertControllerAndExecutorCounts(job_id)

    async def test_createFlowJobFailsWhenExecutorClientMissing(self) -> None:
        with self.assertRaises(RuntimeError):
            FlowServerService(
                session_maker=self.Session,
                cluster_id=self.cluster_id,
                opnet_manager_client=self._opnet_manager_client,
                executor_control_client=None,
                enableCreateLoop=False,
            )

    async def test_createFlowJobFailsWhenOpnetManagerClientMissing(self) -> None:
        """The two clients that *are* required stay required."""
        with self.assertRaises(RuntimeError):
            FlowServerService(
                session_maker=self.Session,
                cluster_id=self.cluster_id,
                opnet_manager_client=None,
                executor_control_client=self._executor_control_client,
                enableCreateLoop=False,
            )
        with self.assertRaises(RuntimeError):
            FlowServerService(
                session_maker=self.Session,
                cluster_id=self.cluster_id,
                opnet_manager_client=self._opnet_manager_client,
                executor_control_client=None,
                enableCreateLoop=False,
            )

    async def test_createFlowJobCreatesControllerAndUpdatesRow(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        async with self.Session() as session:
            before_row = (
                await session.execute(
                    select(TabFlowJobs.last_action_ts).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (before_last_action_ts,) = before_row

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.status,
                        TabFlowJobs.controller_id,
                        TabFlowJobs.last_action_ts,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        status, stored_controller_id, last_action_ts = row
        self.assertEqual(status, "CREATED")
        self.assertIsNotNone(stored_controller_id)
        self.assertNotEqual(last_action_ts, before_last_action_ts)
        async with self.Session() as session:
            operator_rows = (
                await session.execute(
                    select(TabDagOperators.name).where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        operator_names = {name for (name,) in operator_rows}
        self.assertEqual(operator_names, {"operator-1"})

    async def test_createFlowJobPersistsExplicitOperatorPolicy(self) -> None:
        dag = self._buildDag()
        dag.operators[0].instance_policy.num_min_instances = 3
        dag.operators[0].instance_policy.num_max_instances = 3
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        server = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabDagOperators.policy).where(TabDagOperators.flow_job_id == job_id)
                )
            ).one()
        (serialized_policy,) = row
        self.assertIsNotNone(serialized_policy)
        policy = dag_pb2.OperatorInstancePolicy()
        policy.ParseFromString(serialized_policy)
        self.assertEqual(policy.num_min_instances, 3)
        self.assertEqual(policy.num_max_instances, 3)

    async def test_createFlowJobPersistsDefaultOperatorPolicyWhenMissing(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDag(),
        )
        server = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabDagOperators.policy).where(TabDagOperators.flow_job_id == job_id)
                )
            ).one()
        (serialized_policy,) = row
        self.assertIsNotNone(serialized_policy)
        policy = dag_pb2.OperatorInstancePolicy()
        policy.ParseFromString(serialized_policy)
        self.assertEqual(policy.num_min_instances, 1)
        self.assertEqual(policy.num_max_instances, 1)

    async def test_createFlowJobCreatesDagLinks(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabDagLinks.name,
                        TabDagLinks.link_type,
                        TabDagLinks.ingress_port,
                        TabDagLinks.link_id,
                    ).where(
                        TabDagLinks.flow_job_id == job_id,
                        TabDagLinks.link_type == "REGULAR",
                    )
                )
            ).one()
        name, link_type, ingress_port, link_id = row
        self.assertEqual(name, "link-1")
        self.assertEqual(link_type, "REGULAR")
        # The producer lives in the endpoints table.
        self.assertEqual(await self._async_dagLinkProducers(job_id, "link-1"), {("producer", "out")})
        self.assertEqual(ingress_port, "in")
        self.assertIsNotNone(link_id)

    def _buildCallAndMultiProducerDag(self) -> dag_pb2.Dag:
        """A DAG with a two-producer link and a call edge with two callers.

        entry.fan_a and entry.fan_b both produce link "merge" into sink.in
        (dataflow model §2). entry.lookup and sink.lookup both call tool.serve
        through call edge "call-tool-serve" (§7.1).
        """
        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        dag = dag_pb2.Dag(name="call-and-merge-dag", graph_type=dag_pb2.GraphType.ASYNC)
        entry = dag.operators.add(name="entry", image_url="image://entry")
        entry.ports.add(name="in", direction=dag_pb2.Port.INGRESS, payload_type=payload)
        entry.ports.add(name="fan_a", direction=dag_pb2.Port.EGRESS, payload_type=payload)
        entry.ports.add(name="fan_b", direction=dag_pb2.Port.EGRESS, payload_type=payload)
        entry.ports.add(
            name="lookup", direction=dag_pb2.Port.CALL, payload_type=payload, response_payload_type=payload
        )
        sink = dag.operators.add(name="sink", image_url="image://sink")
        sink.ports.add(name="in", direction=dag_pb2.Port.INGRESS, payload_type=payload)
        sink.ports.add(
            name="lookup", direction=dag_pb2.Port.CALL, payload_type=payload, response_payload_type=payload
        )
        tool = dag.operators.add(name="tool", image_url="image://tool")
        tool.ports.add(
            name="serve", direction=dag_pb2.Port.SERVICE, payload_type=payload, response_payload_type=payload
        )
        inject = dag.links.add(name="inject-link", link_type=dag_pb2.Link.ASYNC_INJECTOR, payload_type=payload)
        inject.ingress_operator = "entry"
        inject.ingress_port = "in"
        merge = dag.links.add(name="merge", link_type=dag_pb2.Link.REGULAR, payload_type=payload)
        merge.egress_endpoints.add(port={"operator": "entry", "port": "fan_a"})
        merge.egress_endpoints.add(port={"operator": "entry", "port": "fan_b"})
        merge.ingress_operator = "sink"
        merge.ingress_port = "in"
        callLink = dag.links.add(name="call-tool-serve", link_type=dag_pb2.Link.CALL, payload_type=payload)
        callLink.egress_endpoints.add(port={"operator": "entry", "port": "lookup"})
        callLink.egress_endpoints.add(port={"operator": "sink", "port": "lookup"})
        callLink.ingress_operator = "tool"
        callLink.ingress_port = "serve"
        callLink.ingress_endpoint.port.operator = "tool"
        callLink.ingress_endpoint.port.port = "serve"
        dag.dag_ingress.operator = "entry"
        dag.dag_ingress.port = "in"
        return dag

    def _serializeDag(self, dag: dag_pb2.Dag) -> str:
        return base64.b64encode(dag.SerializeToString()).decode("ascii")

    async def _async_dagLinkProducers(self, job_id: uuid.UUID, link_name: str) -> set[tuple[str, str]]:
        """The producers of a DAG link as the Flow DB holds them: (operator name, port)."""
        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(TabDagOperators.name, TabDagLinkEgressEndpoints.egress_port)
                    .join(
                        TabDagOperators,
                        (TabDagOperators.flow_job_id == TabDagLinkEgressEndpoints.flow_job_id)
                        & (TabDagOperators.id == TabDagLinkEgressEndpoints.egress_operator_id),
                    )
                    .where(
                        TabDagLinkEgressEndpoints.flow_job_id == job_id,
                        TabDagLinkEgressEndpoints.link_name == link_name,
                    )
                )
            ).all()
        return {(operatorName, port) for operatorName, port in rows}

    async def _async_jobControllerId(self, job_id: uuid.UUID) -> uuid.UUID:
        async with self.Session() as session:
            (controllerId,) = (
                await session.execute(select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id))
            ).one()
        return controllerId

    async def _async_boundPortsByLinkName(self, controller_id: uuid.UUID) -> dict[str, set[tuple[str, str]]]:
        """The OpNet ports bound to each of the controller's links: link name -> {(port, kind)}."""
        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(TabLinks.link_name, TabPorts.name, TabPorts.kind)
                    .join(t_join_port_link_bindings, t_join_port_link_bindings.c.link_id == TabLinks.id)
                    .join(TabPorts, TabPorts.id == t_join_port_link_bindings.c.port_id)
                    .where(TabLinks.controller_id == controller_id)
                )
            ).all()
        bound: dict[str, set[tuple[str, str]]] = defaultdict(set)
        for linkName, portName, portKind in rows:
            bound[linkName].add((portName, portKind))
        return dict(bound)

    async def test_createFlowJobPersistsEveryProducerAndTheCallLink(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._serializeDag(self._buildCallAndMultiProducerDag()),
        )
        server = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)

        self.assertEqual(await server.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            linkRows = (
                await session.execute(
                    select(
                        TabDagLinks.name,
                        TabDagLinks.link_type,
                    ).where(TabDagLinks.flow_job_id == job_id)
                )
            ).all()
        self.assertEqual(
            {name: linkType for name, linkType in linkRows},
            {"inject-link": "ASYNC_INJECTOR", "merge": "REGULAR", "call-tool-serve": "CALL"},
        )
        self.assertEqual(
            await self._async_dagLinkProducers(job_id, "merge"), {("entry", "fan_a"), ("entry", "fan_b")}
        )
        self.assertEqual(
            await self._async_dagLinkProducers(job_id, "call-tool-serve"), {("entry", "lookup"), ("sink", "lookup")}
        )

        controllerId = await self._async_jobControllerId(job_id)
        async with self.Session() as session:
            opnetLinks = {
                linkName: (linkId, linkClass)
                for linkId, linkName, linkClass in (
                    await session.execute(
                        select(TabLinks.id, TabLinks.link_name, TabLinks.link_class).where(
                            TabLinks.controller_id == controllerId
                        )
                    )
                ).all()
            }
        self.assertEqual(opnetLinks["call-tool-serve"][1], "CALL")
        self.assertEqual(opnetLinks["merge"][1], "REGULAR")
        # The call link has no queue of its own; the regular link has one.
        substrateQueues = self._substrate_manager_service._queueKeys
        self.assertIn((str(controllerId), str(opnetLinks["merge"][0])), substrateQueues)
        self.assertNotIn((str(controllerId), str(opnetLinks["call-tool-serve"][0])), substrateQueues)

        # Every producer binds to its link: both of entry's egress ports to
        # "merge", both callers' CALL ports and tool's SERVICE port to the call link.
        boundPorts = await self._async_boundPortsByLinkName(controllerId)
        self.assertEqual(boundPorts["merge"], {("fan_a", "EGRESS"), ("fan_b", "EGRESS"), ("in", "INGRESS")})
        self.assertEqual(boundPorts["call-tool-serve"], {("lookup", "CALL"), ("serve", "SERVICE")})
        async with self.Session() as session:
            callPortCount = (
                await session.execute(
                    select(func.count())
                    .select_from(TabPorts)
                    .join(t_join_port_link_bindings, TabPorts.id == t_join_port_link_bindings.c.port_id)
                    .where(t_join_port_link_bindings.c.link_id == opnetLinks["call-tool-serve"][0])
                )
            ).scalar_one()
        self.assertEqual(callPortCount, 3)
        # Registration waits for StartJob.
        self.assertEqual(self._substrate_manager_service.registerCallLinkRequests, [])

    async def test_createDagLinksReadsProducersBackAfterRestart(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._serializeDag(self._buildCallAndMultiProducerDag()),
        )
        dag = await self._async_loadJobDag(job_id)
        partialServer = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)
        self.assertEqual(
            await partialServer._async_createFlowJobController(job_id), flow_server_pb2.JOB_STATUS_CREATED
        )
        self.assertTrue(await partialServer._async_createDagOperators(job_id, dag))
        self.assertTrue(await partialServer._async_createDagLinks(job_id, dag))

        # A restarted Flow Server reconciles against the persisted producers
        # and keeps them as they are.
        recoveredServer = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)
        self.assertTrue(
            await recoveredServer._async_createDagLinks(job_id, await self._async_loadJobDag(job_id))
        )
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")
        self.assertEqual(
            await self._async_dagLinkProducers(job_id, "merge"), {("entry", "fan_a"), ("entry", "fan_b")}
        )
        self.assertEqual(
            await self._async_dagLinkProducers(job_id, "call-tool-serve"), {("entry", "lookup"), ("sink", "lookup")}
        )

        # The producers it compares are the endpoints table's: losing one of
        # them is a persisted link that no longer matches the DAG.
        async with self.Session.begin() as session:
            await session.execute(
                delete(TabDagLinkEgressEndpoints).where(
                    TabDagLinkEgressEndpoints.flow_job_id == job_id,
                    TabDagLinkEgressEndpoints.link_name == "merge",
                    TabDagLinkEgressEndpoints.egress_port == "fan_b",
                )
            )
        secondRestart = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)
        self.assertFalse(
            await secondRestart._async_createDagLinks(job_id, await self._async_loadJobDag(job_id))
        )
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertEqual(await self._async_getTerminationReason(job_id), "persisted dag link mismatch merge")

    async def test_teardownRemovesTheProducersAndTheCallLink(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._serializeDag(self._buildCallAndMultiProducerDag()),
        )
        server = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)
        self.assertEqual(await server.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)
        controllerId = await self._async_jobControllerId(job_id)
        self.assertEqual(len(await self._async_dagLinkProducers(job_id, "merge")), 2)

        await server._async_teardownJobResources(job_id=job_id, honorDebugPreservation=False)

        async with self.Session() as session:
            endpointCount = (
                await session.execute(
                    select(func.count())
                    .select_from(TabDagLinkEgressEndpoints)
                    .where(TabDagLinkEgressEndpoints.flow_job_id == job_id)
                )
            ).scalar_one()
            opnetLinkCount = (
                await session.execute(
                    select(func.count()).select_from(TabLinks).where(TabLinks.controller_id == controllerId)
                )
            ).scalar_one()
        self.assertEqual(endpointCount, 0)
        self.assertEqual(opnetLinkCount, 0)

    async def test_startJobRegistersCallLinksAfterEveryNodeAndBeforeAnyLaunch(self) -> None:
        events: list[str] = []

        class _RecordingLaunchClient(_DelegatingExecutorControlClient):
            async def Launch(self, request):
                events.append("Launch")
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._serializeDag(self._buildCallAndMultiProducerDag()),
            startup_policy={"max_launch_attempts": 1},
        )
        opnetClient = _CallOrderRecordingOpNetManagerClient(self._opnet_manager_client, events)
        createServer = self._buildFlowServer(opnet_manager_client=opnetClient)
        self.assertEqual(await createServer.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)
        startServer = self._buildFlowServer(
            opnet_manager_client=opnetClient,
            executor_control_client=_RecordingLaunchClient(self._executor_control_client),
        )

        response = await self._async_callStartJob(server=startServer, jobId=job_id)

        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(job_id)))
        self.assertEqual(await self._async_getStatus(job_id), "STARTED")
        # One node per operator, then one registration, then the launches.
        self.assertEqual(events, ["CreateNodes"] * 3 + ["RegisterCallLinks"] + ["Launch"] * 3)
        controllerId = await self._async_jobControllerId(job_id)
        self.assertEqual(
            opnetClient.registerCallLinksRequests,
            [
                opnet_controller_pb2.OpNetRegisterCallLinksRequest(
                    cluster_id=str(self.cluster_id),
                    usecase="OPERATORS",
                    controller_id=str(controllerId),
                    call_links=[
                        opnet_controller_pb2.OpNetCallLinkRegistration(
                            link_name="call-tool-serve",
                            callee_operator="tool",
                            service_port="serve",
                            caller_operators=["entry", "sink"],
                        )
                    ],
                )
            ],
        )
        async with self.Session() as session:
            recorded = (
                await session.execute(
                    select(TabLinks.callee_operator, TabLinks.service_port).where(
                        TabLinks.controller_id == controllerId, TabLinks.link_name == "call-tool-serve"
                    )
                )
            ).one()
        self.assertEqual(tuple(recorded), ("tool", "serve"))
        # The OpNet server registered the call edge once, with the callee's and
        # both callers' namespaces (uuid5(controller id, operator name)).
        (registration,) = self._substrate_manager_service.registerCallLinkRequests
        self.assertEqual(registration.job_id, str(controllerId))
        self.assertEqual(registration.call_link, "call-tool-serve")
        self.assertEqual(registration.service_port, "serve")
        self.assertEqual(registration.callee_namespace_id, str(uuid.uuid5(controllerId, "tool")))
        self.assertEqual(
            list(registration.producer_namespace_ids),
            sorted([str(uuid.uuid5(controllerId, "entry")), str(uuid.uuid5(controllerId, "sink"))]),
        )
        self.assertEqual(registration.pending_ack_max_duration_millis, 60_000)
        self.assertEqual(
            list(self._substrate_manager_service.callLinks), [(str(controllerId), "call-tool-serve")]
        )

    async def _async_createCallJobForStart(self, events: list[str]):
        """A created call job, its recording OpNet client, and a launch client recording into `events`."""

        class _RecordingLaunchClient(_DelegatingExecutorControlClient):
            async def Launch(self, request):
                events.append("Launch")
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._serializeDag(self._buildCallAndMultiProducerDag()),
            startup_policy={"max_launch_attempts": 1},
        )
        opnetClient = _CallOrderRecordingOpNetManagerClient(self._opnet_manager_client, events)
        createServer = self._buildFlowServer(opnet_manager_client=opnetClient)
        self.assertEqual(await createServer.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)
        return job_id, opnetClient, _RecordingLaunchClient(self._executor_control_client)

    async def test_startJobGivesTheClaimBackWhenCallLinkRegistrationIsUnavailable(self) -> None:
        events: list[str] = []
        job_id, opnetClient, launchClient = await self._async_createCallJobForStart(events)

        class _UnavailableRegistrationClient(_CallOrderRecordingOpNetManagerClient):
            async def RegisterCallLinks(self, request):
                self.events.append("RegisterCallLinks")
                raise GRPCError(Status.UNAVAILABLE, "opnet manager is restarting")

        startServer = self._buildFlowServer(
            opnet_manager_client=_UnavailableRegistrationClient(self._opnet_manager_client, events),
            executor_control_client=launchClient,
        )
        # The retry deadline is cut so the transient failure outlasts it.
        startServer._dependencyRetry = RetryUntilReady(
            config=RetryUntilReadyConfig(backoffMs=10, deadlineSeconds=0.2),
            isRetryableError=flow_server_module._isRetryableDependencyError,
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=startServer, jobId=job_id)

        self.assertEqual(ctx.exception.status, Status.UNAVAILABLE)
        self.assertEqual(await self._async_getStatus(job_id), "CREATED")
        self.assertEqual(await self._async_getJobStarter(job_id), (None, None))
        self.assertIn("RegisterCallLinks", events)
        self.assertNotIn("Launch", events)
        self.assertEqual(self._substrate_manager_service.registerCallLinkRequests, [])

    async def test_startJobFailsTheJobWhenCallLinkRegistrationIsRefused(self) -> None:
        events: list[str] = []
        job_id, opnetClient, launchClient = await self._async_createCallJobForStart(events)
        controllerId = await self._async_jobControllerId(job_id)
        # The substrate already holds this call link with other producers, so it
        # refuses the registration as a differing repeat (Promise state design §5).
        self._substrate_manager_service.callLinks[(str(controllerId), "call-tool-serve")] = (
            str(uuid.uuid5(controllerId, "tool")),
            "serve",
            (str(uuid.uuid5(controllerId, "entry")),),
            60_000,
        )
        startServer = self._buildFlowServer(opnet_manager_client=opnetClient, executor_control_client=launchClient)

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=startServer, jobId=job_id)

        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertEqual(
            await self._async_getTerminationReason(job_id),
            "call link registration failed: FAILED_PRECONDITION: "
            "call link call-tool-serve is registered with different fields",
        )
        self.assertEqual(events.count("RegisterCallLinks"), 1)
        self.assertNotIn("Launch", events)

    async def test_startJobDoesNotRegisterCallLinksForAJobWithoutCallEdges(self) -> None:
        events: list[str] = []

        class _RecordingLaunchClient(_DelegatingExecutorControlClient):
            async def Launch(self, request):
                events.append("Launch")
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 1},
        )
        opnetClient = _CallOrderRecordingOpNetManagerClient(self._opnet_manager_client, events)
        createServer = self._buildFlowServer(opnet_manager_client=opnetClient)
        self.assertEqual(await createServer.async_createFlowJob(job_id), flow_server_pb2.JOB_STATUS_CREATED)
        startServer = self._buildFlowServer(
            opnet_manager_client=opnetClient,
            executor_control_client=_RecordingLaunchClient(self._executor_control_client),
        )

        await self._async_callStartJob(server=startServer, jobId=job_id)

        self.assertEqual(await self._async_getStatus(job_id), "STARTED")
        self.assertEqual(events, ["CreateNodes"] * 2 + ["Launch"] * 2)
        self.assertEqual(self._substrate_manager_service.registerCallLinkRequests, [])

    async def test_createFlowJobCreatesInjectorDagLinks(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            app_id="app.example",
            serialized_dag=self._buildSerializedSynchronousDag(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabDagLinks.link_type,
                        TabDagLinks.ingress_operator_id,
                        TabDagLinks.ingress_port,
                        TabDagLinks.link_id,
                        TabFlowJobs.bridge_ingress_link_ref,
                    )
                    .where(
                        TabDagLinks.flow_job_id == job_id,
                        TabDagLinks.link_type == "SYNC_INJECTOR",
                    )
                    .join(TabFlowJobs, TabFlowJobs.id == TabDagLinks.flow_job_id)
                )
            ).one()
        (
            link_type,
            ingress_operator_id,
            ingress_port,
            link_id,
            bridge_ingress_link_ref,
        ) = row
        self.assertEqual(link_type, "SYNC_INJECTOR")
        self.assertEqual(await self._async_dagLinkProducers(job_id, "sync-injector"), set())
        self.assertIsNotNone(ingress_operator_id)
        self.assertEqual(ingress_port, "rpc-in")
        self.assertIsNotNone(link_id)
        self.assertTrue((bridge_ingress_link_ref or "").startswith("braft://"))

    async def test_createFlowJobCreatesDeadendDagLinksForSynchronousJob(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedSynchronousDag(),
            app_id="app.example",
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagLinks.link_type,
                        TabDagLinks.ingress_operator_id,
                        TabDagLinks.ingress_port,
                        TabDagLinks.link_id,
                    ).where(TabDagLinks.flow_job_id == job_id)
                )
            ).all()
        deadend_rows = [row for row in rows if row[0] == "SYNC_RETRIEVER"]
        self.assertEqual(len(deadend_rows), 1)
        (
            link_type,
            ingress_operator_id,
            ingress_port,
            link_id,
        ) = deadend_rows[0]
        self.assertEqual(link_type, "SYNC_RETRIEVER")
        # The retriever's producer, and that of the synthetic sync gatherer
        # sublink Flow Server adds beside it, live in the endpoints table.
        self.assertEqual(await self._async_dagLinkProducers(job_id, "deadend-link"), {("rpc-operator", "rpc-out")})
        self.assertEqual(
            await self._async_dagLinkProducers(job_id, "deadend-link/sync"), {("rpc-operator", "rpc-out")}
        )
        self.assertIsNone(ingress_operator_id)
        self.assertIsNone(ingress_port)
        self.assertIsNotNone(link_id)

    async def test_createFlowJobRejectsAsynchronousJobWithDeadend(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(link_type=dag_pb2.Link.SYNC_RETRIEVER),
            app_id=None,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createFlowJobCreatesOperatorInstances(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            operator_rows = (
                await session.execute(
                    select(TabDagOperators.id, TabDagOperators.name).where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
            operator_ids = [operator_id for (operator_id, _) in operator_rows]
            instance_rows = []
            if operator_ids:
                instance_rows = (
                    await session.execute(
                        select(
                            TabOperatorInstances.operator_id,
                            TabOperatorInstances.node_id,
                            TabOperatorInstances.executor_id,
                        )
                        .where(TabOperatorInstances.operator_id.in_(operator_ids))
                    )
                ).all()
            node_rows = (
                await session.execute(
                    select(TabNodes.id, TabNodes.name).where(
                        TabNodes.id.in_([node_id for _, node_id, _ in instance_rows])
                    )
                )
            ).all()

        operator_id_to_name = {operator_id: name for (operator_id, name) in operator_rows}
        operator_ids = set(operator_id_to_name.keys())
        instance_operator_ids = {operator_id for (operator_id, _, _) in instance_rows}
        node_names = {node_id: name for (node_id, name) in node_rows}

        self.assertEqual(instance_operator_ids, operator_ids)
        for operator_id, node_id, executor_id in instance_rows:
            self.assertEqual(
                node_names.get(node_id),
                f"{operator_id_to_name[operator_id]}-0-attempt-1",
            )
            self.assertIsNotNone(executor_id)

    async def test_createOperatorInstancesReturnsTrueWhenJobMissing(self) -> None:
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(uuid.uuid4(), self._buildDag())
        self.assertTrue(result)

    async def test_createOperatorInstancesFailsWhenDagParseFails(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag="not-base64",
            controller_id=uuid.uuid4(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, self._buildDag())
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenJobUpdateDbFails(self) -> None:
        class _DeterministicCreateNodesClient:
            def __init__(self, sessionMaker) -> None:
                self._sessionMaker = sessionMaker

            async def CreateNodes(self, request):
                node_ids = [uuid.uuid4() for _ in request.nodes]
                async with self._sessionMaker.begin() as session:
                    for node_id, requested_node in zip(node_ids, request.nodes):
                        await session.execute(
                            insert(TabNodes).values(
                                id=node_id,
                                controller_id=uuid.UUID(requested_node.controller_id),
                                name=requested_node.name,
                            )
                        )
                return opnet_controller_pb2.OpNetCreateNodesResponse(
                    node_ids=[str(node_id) for node_id in node_ids]
                )

        class _DeterministicExecutorClient:
            def __init__(self, sessionMaker) -> None:
                self._sessionMaker = sessionMaker

            async def Create(self, request):
                executor_id = uuid.uuid4()
                async with self._sessionMaker.begin() as session:
                    await session.execute(
                        insert(TabExecutors).values(
                            id=executor_id,
                            flow_job_id=uuid.UUID(request.job_id),
                            name=request.executor_name,
                            executor_type="LOCAL_EXECUTOR",
                            serialized_executor=b"{}",
                        )
                    )
                return executor_control_service_pb2.CreateResponse(executor_id=str(executor_id))

        job_id, controller_id, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=_DeterministicCreateNodesClient(self.Session),
            executor_control_client=_DeterministicExecutorClient(self.Session),
        )

        update_count = 0

        def _should_raise(statement):
            nonlocal update_count
            if (
                getattr(statement, "__visit_name__", "") == "update"
                and getattr(statement, "table", None) == TabFlowJobs.__table__
            ):
                update_count += 1
                return update_count == 2
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenOperatorReadDbFails(self) -> None:
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            return self._isSelectFrom(statement, TabDagOperators)

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenLinkReadDbFails(self) -> None:
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            return self._isSelectFrom(statement, TabDagLinks)

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenInstanceReadDbFails(self) -> None:
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            return self._isSelectFrom(statement, TabOperatorInstances)

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenOperatorNameMissing(self) -> None:
        dag = self._buildDag(operator_name="")
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=uuid.uuid4(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenOperatorMissingInDb(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=uuid.uuid4(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsForInvalidDagLinkFields(self) -> None:
        def _missingLinkName() -> str:
            return self._buildSerializedDagWithLink(link_name="")

        def _missingEgressPort() -> str:
            serialized_dag = self._buildSerializedDagWithLink()
            dag = dag_pb2.Dag()
            dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
            dag.links[0].egress_endpoints[0].port.port = ""
            return base64.b64encode(dag.SerializeToString()).decode("ascii")

        def _missingIngressOperator() -> str:
            serialized_dag = self._buildSerializedDagWithLink()
            dag = dag_pb2.Dag()
            dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
            dag.links[0].ingress_operator = ""
            return base64.b64encode(dag.SerializeToString()).decode("ascii")

        def _missingPayloadType() -> str:
            return self._buildSerializedDagWithLink(include_payload_type=False)

        dag_builders = [
            _missingLinkName,
            _missingEgressPort,
            _missingIngressOperator,
            _missingPayloadType,
        ]
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )
        for build_dag in dag_builders:
            with self.subTest(case=build_dag.__name__):
                serialized_dag = build_dag()
                job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(
                    serialized_dag=serialized_dag,
                    insert_links=False,
                )
                parsed_dag = await self._async_loadJobDag(job_id)
                result = await server._async_createOperatorInstances(job_id, parsed_dag)
                self.assertFalse(result)
                async with self.Session() as session:
                    row = (
                        await session.execute(
                            select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                        )
                    ).one()
                (status,) = row
                self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenLinkOperatorMismatch(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
        dag.links[0].ingress_operator = "missing"
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(
            serialized_dag=serialized_dag,
            insert_links=False,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenDuplicatePortLink(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
        link = dag.links.add()
        link.name = "link-2"
        link.egress_endpoints.add(port={"operator": "producer", "port": "out"})
        link.ingress_operator = "consumer"
        link.ingress_port = "alt-in"
        link.payload_type.CopyFrom(dag.links[0].payload_type)
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(
            serialized_dag=serialized_dag,
            insert_links=False,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenControllerMissing(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenLinkMissingInDb(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        controller_id = uuid.uuid4()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
        )
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
        await self._async_insertDagOperators(job_id=job_id, dag=dag)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenPortMissingLink(self) -> None:
        dag = dag_pb2.Dag()
        dag.name = "create-job-dag"
        producer = dag.operators.add()
        producer.name = "producer"
        producer.image_url = "image://producer"
        producer_port = producer.ports.add()
        producer_port.name = "out"
        producer_port.direction = dag_pb2.Port.EGRESS
        consumer = dag.operators.add()
        consumer.name = "consumer"
        consumer.image_url = "image://consumer"
        consumer_port = consumer.ports.add()
        consumer_port.name = "in"
        consumer_port.direction = dag_pb2.Port.INGRESS
        link = dag.links.add()
        link.name = "link-1"
        link.egress_endpoints.add(port={"operator": "producer", "port": "missing"})
        link.ingress_operator = "consumer"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="lumecode.test.Message",
            )
        )

        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        controller_id = uuid.uuid4()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
        )
        operator_ids = await self._async_insertDagOperators(job_id=job_id, dag=dag)
        await self._async_insertDagLink(
            job_id=job_id,
            controller_id=controller_id,
            link=dag.links[0],
            operator_ids=operator_ids,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsOnPayloadMismatch(self) -> None:
        dag = dag_pb2.Dag()
        dag.name = "create-job-dag"
        producer = dag.operators.add()
        producer.name = "producer"
        producer.image_url = "image://producer"
        producer_port = producer.ports.add()
        producer_port.name = "out"
        producer_port.direction = dag_pb2.Port.EGRESS
        producer_port.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="lumecode.test.PortPayload",
            )
        )
        consumer = dag.operators.add()
        consumer.name = "consumer"
        consumer.image_url = "image://consumer"
        consumer_port = consumer.ports.add()
        consumer_port.name = "in"
        consumer_port.direction = dag_pb2.Port.INGRESS
        consumer_port.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="lumecode.test.PortPayload",
            )
        )
        link = dag.links.add()
        link.name = "link-1"
        link.egress_endpoints.add(port={"operator": "producer", "port": "out"})
        link.ingress_operator = "consumer"
        link.ingress_port = "in"
        link.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="lumecode.test.LinkPayload",
            )
        )

        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        controller_id = uuid.uuid4()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
        )
        operator_ids = await self._async_insertDagOperators(job_id=job_id, dag=dag)
        await self._async_insertDagLink(
            job_id=job_id,
            controller_id=controller_id,
            link=dag.links[0],
            operator_ids=operator_ids,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenOpnetManagerMissing(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        controller_id = uuid.uuid4()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
        )
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
        operator_ids = await self._async_insertDagOperators(job_id=job_id, dag=dag)
        await self._async_insertDagLink(
            job_id=job_id,
            controller_id=controller_id,
            link=dag.links[0],
            operator_ids=operator_ids,
        )
        with self.assertRaises(RuntimeError):
            FlowServerService(
                session_maker=self.Session,
                cluster_id=self.cluster_id,
                opnet_manager_client=None,
                executor_control_client=self._executor_control_client,
                enableCreateLoop=False,
            )

    async def test_createOperatorInstancesFailsWhenExecutorCreateRaises(self) -> None:
        class _FailingExecutorClient:
            async def Create(self, request):
                raise RuntimeError("boom")

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=_FailingExecutorClient(),
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status, TabFlowJobs.job_termination_reason).where(
                        TabFlowJobs.id == job_id
                    )
                )
            ).one()
        status, termination_reason = row
        self.assertEqual(status, "FAILED")
        self.assertIn("failed to create executor operator_id=", termination_reason or "")

    async def test_createOperatorInstancesFailsWhenExecutorIdMissing(self) -> None:
        class _MissingExecutorIdClient:
            async def Create(self, request):
                return executor_control_service_pb2.CreateResponse(
                    executor_id="",
                    executor_name=request.executor_name,
                    job_id=request.job_id,
                )

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=_MissingExecutorIdClient(),
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenExecutorIdInvalid(self) -> None:
        class _InvalidExecutorIdClient:
            async def Create(self, request):
                return executor_control_service_pb2.CreateResponse(
                    executor_id="not-a-uuid",
                    executor_name=request.executor_name,
                    job_id=request.job_id,
                )

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=_InvalidExecutorIdClient(),
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesIncludesRuntimeIdentityInCreateRequest(self) -> None:
        class _RecordingExecutorClient:
            def __init__(self, real_client):
                self._real_client = real_client
                self.createRequests: list[executor_control_service_pb2.CreateRequest] = []

            async def Create(self, request):
                recorded = executor_control_service_pb2.CreateRequest()
                recorded.CopyFrom(request)
                self.createRequests.append(recorded)
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return await self._real_client.Launch(request)

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
            app_id="app.example",
        )
        executorClient = _RecordingExecutorClient(self._executor_control_client)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=executorClient,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)
        self.assertEqual(len(executorClient.createRequests), 2)

        executorNames = {
            request.executor_name
            for request in executorClient.createRequests
        }
        self.assertEqual(
            executorNames,
            {"producer-0-attempt-1", "consumer-0-attempt-1"},
        )
        operatorNames = {
            request.runtime_identity.operator_name
            for request in executorClient.createRequests
        }
        self.assertEqual(operatorNames, {"producer", "consumer"})
        for request in executorClient.createRequests:
            uuid.UUID(request.runtime_identity.instance_id)
            self.assertEqual(request.runtime_identity.logging_app_id, "app.example")

    async def test_createOperatorInstancesFallsBackToJobIdForLoggingAppId(self) -> None:
        class _RecordingExecutorClient:
            def __init__(self, real_client):
                self._real_client = real_client
                self.createRequests: list[executor_control_service_pb2.CreateRequest] = []

            async def Create(self, request):
                recorded = executor_control_service_pb2.CreateRequest()
                recorded.CopyFrom(request)
                self.createRequests.append(recorded)
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return await self._real_client.Launch(request)

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        executorClient = _RecordingExecutorClient(self._executor_control_client)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=executorClient,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)
        self.assertEqual(len(executorClient.createRequests), 2)
        for request in executorClient.createRequests:
            self.assertEqual(request.runtime_identity.logging_app_id, str(job_id))

    async def test_createOperatorInstancesDoesNotOverwriteExecutorId(self) -> None:
        class _TrackingExecutorClient:
            def __init__(self, real_client):
                self.calls = 0
                self._real_client = real_client

            async def Create(self, request):
                self.calls += 1
                return await self._real_client.Create(request)

        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        operator_name = next(iter(operator_ids.keys()))
        operator_id = operator_ids[operator_name]
        existing_executor_id = await self._async_createPersistedExecutorId(
            job_id=job_id,
            executor_name=f"{operator_name}-0",
        )
        async with self.Session.begin() as session:
            node_id = uuid.uuid4()
            await session.execute(
                insert(TabNodes).values(
                    id=node_id,
                    controller_id=controller_id,
                    name=f"{operator_name}-0-attempt-1",
                )
            )
            await session.execute(
                insert(TabOperatorInstances).values(
                    operator_id=operator_id,
                    slot_index=0,
                    node_id=node_id,
                    executor_id=existing_executor_id,
                )
            )
        tracker = _TrackingExecutorClient(self._executor_control_client)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=tracker,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)
        self.assertEqual(tracker.calls, max(len(operator_ids) - 1, 0))

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabOperatorInstances.executor_id)
                    .where(TabOperatorInstances.operator_id == operator_id)
                )
            ).one()
        (executor_id,) = row
        self.assertEqual(executor_id, existing_executor_id)

    async def test_createOperatorInstancesUpdatesNullExecutorId(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        operator_name_to_id = dict(operator_ids)
        operator_id_list = list(operator_name_to_id.values())
        async with self.Session.begin() as session:
            for operator_name, operator_id in operator_name_to_id.items():
                node_id = uuid.uuid4()
                await session.execute(
                    insert(TabNodes).values(
                        id=node_id,
                        controller_id=controller_id,
                        name=f"{operator_name}-0-attempt-1",
                    )
                )
                await session.execute(
                    insert(TabOperatorInstances).values(
                        operator_id=operator_id,
                        slot_index=0,
                        node_id=node_id,
                        executor_id=None,
                    )
                )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabOperatorInstances.executor_id)
                    .where(TabOperatorInstances.operator_id == operator_id_list[0])
                )
            ).one()
        (stored_executor_id,) = row
        self.assertIsNotNone(stored_executor_id)

    async def test_createOperatorInstancesMixedExecutorState(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        operator_name_to_id = dict(operator_ids)
        operator_names = list(operator_name_to_id.keys())
        operator_id_list = [operator_name_to_id[name] for name in operator_names]
        existing_executor_id = await self._async_createPersistedExecutorId(
            job_id=job_id,
            executor_name=f"{operator_names[0]}-0",
        )
        async with self.Session.begin() as session:
            node_id = uuid.uuid4()
            await session.execute(
                insert(TabNodes).values(
                    id=node_id,
                    controller_id=controller_id,
                    name=f"{operator_names[0]}-0-attempt-1",
                )
            )
            await session.execute(
                insert(TabOperatorInstances).values(
                    operator_id=operator_id_list[0],
                    slot_index=0,
                    node_id=node_id,
                    executor_id=existing_executor_id,
                )
            )
            node_id = uuid.uuid4()
            await session.execute(
                insert(TabNodes).values(
                    id=node_id,
                    controller_id=controller_id,
                    name=f"{operator_names[1]}-0-attempt-1",
                )
            )
            await session.execute(
                insert(TabOperatorInstances).values(
                    operator_id=operator_id_list[1],
                    slot_index=0,
                    node_id=node_id,
                    executor_id=None,
                )
            )

        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(TabOperatorInstances.operator_id, TabOperatorInstances.executor_id)
                    .where(TabOperatorInstances.operator_id.in_(operator_id_list))
                )
            ).all()
        executor_map = {operator_id: executor_id for operator_id, executor_id in rows}
        self.assertEqual(executor_map[operator_id_list[0]], existing_executor_id)
        self.assertIsNotNone(executor_map[operator_id_list[1]])

    async def test_createOperatorInstancesReturnsTrueWhenNoOperators(self) -> None:
        dag = self._buildDag(include_operator=False)
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=uuid.uuid4(),
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "SUBMITTED")

    async def test_createOperatorInstancesReturnsTrueWhenNoMissingNodes(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        async with self.Session.begin() as session:
            for operator_name, operator_id in operator_ids.items():
                node_id = uuid.uuid4()
                await session.execute(
                    insert(TabNodes).values(
                        id=node_id,
                        controller_id=controller_id,
                        name=f"{operator_name}-0-attempt-1",
                    )
                )
                await session.execute(
                    insert(TabOperatorInstances).values(
                        operator_id=operator_id,
                        slot_index=0,
                        node_id=node_id,
                        executor_id=None,
                    )
                )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
            instance_rows = (
                await session.execute(
                    select(TabOperatorInstances.executor_id).where(
                        TabOperatorInstances.operator_id.in_(list(operator_ids.values()))
                    )
                )
            ).all()
        (status,) = row
        self.assertEqual(status, "SUBMITTED")
        self.assertTrue(all(executor_id is not None for (executor_id,) in instance_rows))

    async def test_createOperatorInstancesCreatesMultipleReplicasFromPolicy(self) -> None:
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(self._buildSerializedDagWithLink().encode("ascii")))
        for operator in dag.operators:
            operator.instance_policy.num_min_instances = 2
            operator.instance_policy.num_max_instances = 2
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(
            serialized_dag=serialized_dag,
            insert_links=True,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.name,
                        TabNodes.name,
                        TabOperatorInstances.slot_index,
                        TabOperatorInstances.attempt,
                        TabOperatorInstances.executor_id,
                    )
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .join(TabNodes, TabNodes.id == TabOperatorInstances.node_id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()

        node_names_by_operator: dict[str, set[str]] = {}
        slot_indices_by_operator: dict[str, set[int]] = {}
        attempts_by_operator: dict[str, set[int]] = {}
        for operator_name, node_name, slot_index, attempt, executor_id in rows:
            node_names_by_operator.setdefault(operator_name, set()).add(node_name)
            slot_indices_by_operator.setdefault(operator_name, set()).add(slot_index)
            attempts_by_operator.setdefault(operator_name, set()).add(attempt)
            self.assertIsNotNone(executor_id)

        self.assertEqual(
            node_names_by_operator["producer"],
            {"producer-0-attempt-1", "producer-1-attempt-1"},
        )
        self.assertEqual(
            node_names_by_operator["consumer"],
            {"consumer-0-attempt-1", "consumer-1-attempt-1"},
        )
        self.assertEqual(slot_indices_by_operator["producer"], {0, 1})
        self.assertEqual(slot_indices_by_operator["consumer"], {0, 1})
        self.assertEqual(attempts_by_operator["producer"], {1})
        self.assertEqual(attempts_by_operator["consumer"], {1})

    async def test_createOperatorInstancesParallelizesExecutorCreationUpToLimit(self) -> None:
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(self._buildSerializedDagWithLink().encode("ascii")))
        for operator in dag.operators:
            operator.instance_policy.num_min_instances = 41
            operator.instance_policy.num_max_instances = 41
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(
            serialized_dag=serialized_dag,
            insert_links=True,
        )
        executorClient = _ParallelCreateTrackingExecutorClient(
            self._executor_control_client,
            createDelaySeconds=0.05,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=executorClient,
        )

        result = await server._async_createOperatorInstances(
            job_id,
            await self._async_loadJobDag(job_id),
        )
        self.assertTrue(result)
        self.assertEqual(len(executorClient.createRequests), 82)
        self.assertEqual(
            executorClient.maxActiveCreates,
            flow_server_module.DEFAULT_CREATE_EXECUTORS_MAX_PARALLELISM,
        )

        async with self.Session() as session:
            instanceCount = (
                await session.execute(
                    select(func.count())
                    .select_from(TabOperatorInstances)
                    .join(TabDagOperators, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).scalar_one()
        self.assertEqual(instanceCount, 82)

    async def test_createOperatorInstancesFailureCleansUpNodeAndFailsJob(self) -> None:
        job_id, controller_id, _, _ = await self._async_prepareOperatorInstancesJob(
            insert_links=True
        )
        opnetManagerClient = _RecordingOpNetManagerClient(self._opnet_manager_client)
        executorClient = _ParallelCreateTrackingExecutorClient(
            self._executor_control_client,
            createDelaySeconds=0.05,
            failingExecutorNames={"consumer-0-attempt-1"},
        )
        server = self._buildFlowServer(
            opnet_manager_client=opnetManagerClient,
            executor_control_client=executorClient,
        )

        result = await server._async_createOperatorInstances(
            job_id,
            await self._async_loadJobDag(job_id),
        )

        self.assertFalse(result)
        self.assertEqual(await self._async_getStatus(job_id), "FAILED")
        self.assertEqual(len(opnetManagerClient.deleteNodeRequests), 1)
        self.assertEqual(len(opnetManagerClient.deleteNodeRequests[0].node_ids), 1)

        async with self.Session() as session:
            failedNodeCount = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodes)
                    .where(TabNodes.controller_id == controller_id)
                    .where(TabNodes.name == "consumer-0-attempt-1")
                )
            ).scalar_one()
        self.assertEqual(failedNodeCount, 0)

    async def test_createOperatorInstancesBackfillsExecutorsWhenSomeInstancesAlreadyExist(self) -> None:
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(self._buildSerializedDagWithLink().encode("ascii")))
        for operator in dag.operators:
            operator.instance_policy.num_min_instances = 2
            operator.instance_policy.num_max_instances = 2
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")

        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            serialized_dag=serialized_dag,
            insert_links=True,
        )
        producerId = operator_ids["producer"]
        consumerId = operator_ids["consumer"]
        producerExecutorId = await self._async_createPersistedExecutorId(
            job_id=job_id,
            executor_name="producer-0",
        )
        consumerExecutorId = await self._async_createPersistedExecutorId(
            job_id=job_id,
            executor_name="consumer-1",
        )
        async with self.Session.begin() as session:
            producerNodeId = uuid.uuid4()
            await session.execute(
                insert(TabNodes).values(
                    id=producerNodeId,
                    controller_id=controller_id,
                    name="producer-0-attempt-1",
                )
            )
            await session.execute(
                insert(TabOperatorInstances).values(
                    operator_id=producerId,
                    slot_index=0,
                    node_id=producerNodeId,
                    executor_id=producerExecutorId,
                )
            )

            consumerBackfillNodeId = uuid.uuid4()
            await session.execute(
                insert(TabNodes).values(
                    id=consumerBackfillNodeId,
                    controller_id=controller_id,
                    name="consumer-0-attempt-1",
                )
            )
            await session.execute(
                insert(TabOperatorInstances).values(
                    operator_id=consumerId,
                    slot_index=0,
                    node_id=consumerBackfillNodeId,
                    executor_id=None,
                )
            )

            consumerExistingNodeId = uuid.uuid4()
            await session.execute(
                insert(TabNodes).values(
                    id=consumerExistingNodeId,
                    controller_id=controller_id,
                    name="consumer-1-attempt-1",
                )
            )
            await session.execute(
                insert(TabOperatorInstances).values(
                    operator_id=consumerId,
                    slot_index=1,
                    node_id=consumerExistingNodeId,
                    executor_id=consumerExecutorId,
                )
            )

        executorClient = _ParallelCreateTrackingExecutorClient(self._executor_control_client)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=executorClient,
        )

        result = await server._async_createOperatorInstances(
            job_id,
            await self._async_loadJobDag(job_id),
        )

        self.assertTrue(result)
        self.assertEqual(len(executorClient.createRequests), 2)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.name,
                        TabOperatorInstances.slot_index,
                        TabOperatorInstances.executor_id,
                    )
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        executorIdsBySlot = {
            (operatorName, slotIndex): executorId
            for operatorName, slotIndex, executorId in rows
        }
        self.assertEqual(executorIdsBySlot[("producer", 0)], producerExecutorId)
        self.assertEqual(executorIdsBySlot[("consumer", 1)], consumerExecutorId)
        self.assertIsNotNone(executorIdsBySlot[("producer", 1)])
        self.assertIsNotNone(executorIdsBySlot[("consumer", 0)])

    async def test_retryCleanupOperationDoesNotRetryFileNotFound(self) -> None:
        server = self._buildFlowServer(
            startJobCleanupMaxAttempts=3,
            startJobCleanupBackoffMs=0,
        )
        attempts = 0

        async def _async_fail():
            nonlocal attempts
            attempts += 1
            raise FileNotFoundError(2, "No such file or directory")

        with self.assertRaises(FileNotFoundError):
            await server._async_retryCleanupOperation(
                operationName="FlowServer Test Cleanup",
                invocation=_async_fail,
            )
        self.assertEqual(attempts, 1)

    async def test_retryCleanupOperationStopsAfterConfiguredAttempts(self) -> None:
        server = self._buildFlowServer(
            startJobCleanupMaxAttempts=3,
            startJobCleanupBackoffMs=0,
        )
        attempts = 0

        async def _async_fail():
            nonlocal attempts
            attempts += 1
            raise ConnectionRefusedError("dependency not ready")

        with self.assertRaises(ConnectionRefusedError):
            await server._async_retryCleanupOperation(
                operationName="FlowServer Test Cleanup",
                invocation=_async_fail,
            )
        self.assertEqual(attempts, 3)

    async def test_spinUpLogicalInstanceCleanupNodeDoesNotRetryFileNotFound(self) -> None:
        opnetManagerClient = type("_OpNetManagerClient", (), {})()
        executorControlClient = type("_ExecutorControlClient", (), {})()
        createNodeId = uuid.uuid4()
        opnetManagerClient.CreateNodes = AsyncMock(
            return_value=opnet_controller_pb2.OpNetCreateNodesResponse(
                node_ids=[str(createNodeId)],
            )
        )
        opnetManagerClient.DeleteNodes = AsyncMock(
            side_effect=FileNotFoundError(2, "No such file or directory")
        )
        executorControlClient.Create = AsyncMock(
            side_effect=RuntimeError("simulated executor create failure")
        )
        server = self._buildFlowServer(
            opnet_manager_client=opnetManagerClient,
            executor_control_client=executorControlClient,
            startJobCleanupMaxAttempts=3,
            startJobCleanupBackoffMs=0,
        )
        desiredInstance = flow_server_module._DesiredLogicalInstanceSpec(
            slotKey=flow_server_module._LogicalOperatorSlotKey(
                operatorId=uuid.uuid4(),
                operatorName="producer",
                slotIndex=0,
            ),
            controllerId=uuid.uuid4(),
            attempt=1,
            portSpecs=tuple(),
            kvStores=(),
        )

        with self.assertRaises(RuntimeError) as ctx:
            await server._async_spinUpLogicalInstance(
                jobId=uuid.uuid4(),
                loggingAppId=str(uuid.uuid4()),
                desiredInstance=desiredInstance,
            )

        self.assertIn("failed to create executor", str(ctx.exception))
        self.assertEqual(opnetManagerClient.CreateNodes.await_count, 1)
        self.assertEqual(opnetManagerClient.DeleteNodes.await_count, 1)

    async def test_spinDownLogicalInstanceDestroysExecutorAndDeletesNode(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        operator_name = next(iter(operator_ids.keys()))
        operator_id = operator_ids[operator_name]
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
        )
        desiredInstance = flow_server_module._DesiredLogicalInstanceSpec(
            slotKey=flow_server_module._LogicalOperatorSlotKey(
                operatorId=operator_id,
                operatorName=operator_name,
                slotIndex=0,
            ),
            controllerId=controller_id,
            attempt=1,
            portSpecs=tuple(),
            kvStores=(),
        )

        materializedInstance = await server._async_spinUpLogicalInstance(
            jobId=job_id,
            loggingAppId=str(job_id),
            desiredInstance=desiredInstance,
        )
        teardownResult = await server._async_spinDownLogicalInstance(
            materializedInstance=materializedInstance,
        )

        self.assertTrue(teardownResult.nodeDeleted)
        self.assertTrue(teardownResult.executorDestroyed)
        async with self.Session() as session:
            nodeCount = (
                await session.execute(
                    select(func.count()).select_from(TabNodes).where(TabNodes.id == materializedInstance.nodeId)
                )
            ).scalar_one()
            instanceCount = (
                await session.execute(
                    select(func.count())
                    .select_from(TabOperatorInstances)
                    .where(
                        (TabOperatorInstances.operator_id == operator_id)
                        & (TabOperatorInstances.slot_index == 0)
                    )
                )
            ).scalar_one()
        self.assertEqual(nodeCount, 0)
        self.assertEqual(instanceCount, 0)

    async def test_replaceLogicalInstanceCreatesAttemptSuffixedReplacement(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        operator_name = next(iter(operator_ids.keys()))
        operator_id = operator_ids[operator_name]
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
        )
        desiredInstance = flow_server_module._DesiredLogicalInstanceSpec(
            slotKey=flow_server_module._LogicalOperatorSlotKey(
                operatorId=operator_id,
                operatorName=operator_name,
                slotIndex=0,
            ),
            controllerId=controller_id,
            attempt=1,
            portSpecs=tuple(),
            kvStores=(),
        )

        firstMaterialization = await server._async_spinUpLogicalInstance(
            jobId=job_id,
            loggingAppId=str(job_id),
            desiredInstance=desiredInstance,
        )
        replacementResult = await server._async_replaceLogicalInstance(
            jobId=job_id,
            loggingAppId=str(job_id),
            desiredInstance=desiredInstance,
            materializedInstance=firstMaterialization,
        )

        self.assertEqual(replacementResult.oldInstance.attempt, 1)
        self.assertEqual(replacementResult.newInstance.attempt, 2)
        self.assertEqual(
            replacementResult.newInstance.physicalName,
            f"{operator_name}-0-attempt-2",
        )
        self.assertNotEqual(replacementResult.oldInstance.nodeId, replacementResult.newInstance.nodeId)
        self.assertNotEqual(
            replacementResult.oldInstance.executorId,
            replacementResult.newInstance.executorId,
        )
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabOperatorInstances.attempt,
                        TabOperatorInstances.state,
                        TabNodes.name,
                    )
                    .join(TabNodes, TabNodes.id == TabOperatorInstances.node_id)
                    .where(
                        (TabOperatorInstances.operator_id == operator_id)
                        & (TabOperatorInstances.slot_index == 0)
                    )
                )
            ).one()
        attempt, state, node_name = row
        self.assertEqual(attempt, 2)
        self.assertEqual(state, "READY_TO_LAUNCH")
        self.assertEqual(node_name, f"{operator_name}-0-attempt-2")

    async def test_replaceLogicalInstanceContinuesAfterBestEffortCleanupFailure(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(
            insert_links=True,
        )
        operator_name = next(iter(operator_ids.keys()))
        operator_id = operator_ids[operator_name]
        destroy_executor = AsyncMock(side_effect=GRPCError(Status.INTERNAL, "teardown timeout"))
        delete_nodes = AsyncMock(side_effect=GRPCError(Status.UNAVAILABLE, "node delete timeout"))
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
            executor_control_client=self._executor_control_client,
        )
        server._executor_control_client.Destroy = destroy_executor
        server._opnet_manager_client.DeleteNodes = delete_nodes
        desiredInstance = flow_server_module._DesiredLogicalInstanceSpec(
            slotKey=flow_server_module._LogicalOperatorSlotKey(
                operatorId=operator_id,
                operatorName=operator_name,
                slotIndex=0,
            ),
            controllerId=controller_id,
            attempt=1,
            portSpecs=tuple(),
            kvStores=(),
        )

        firstMaterialization = await server._async_spinUpLogicalInstance(
            jobId=job_id,
            loggingAppId=str(job_id),
            desiredInstance=desiredInstance,
        )
        teardownResult = await server._async_spinDownLogicalInstance(
            materializedInstance=firstMaterialization,
        )
        self.assertFalse(teardownResult.executorDestroyed)
        self.assertFalse(teardownResult.nodeDeleted)
        self.assertEqual(len(teardownResult.cleanupWarnings), 2)

        replacementResult = await server._async_replaceLogicalInstance(
            jobId=job_id,
            loggingAppId=str(job_id),
            desiredInstance=desiredInstance,
            materializedInstance=firstMaterialization,
        )

        self.assertEqual(replacementResult.newInstance.attempt, 2)
        self.assertNotEqual(replacementResult.oldInstance.nodeId, replacementResult.newInstance.nodeId)

    async def test_createOperatorInstancesFailsWhenCreateNodesRaises(self) -> None:
        class _FailingCreateNodesClient:
            async def CreateNodes(self, request):
                raise RuntimeError("boom")

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=_FailingCreateNodesClient(),
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenNodeCountMismatch(self) -> None:
        class _MismatchCreateNodesClient:
            async def CreateNodes(self, request):
                return opnet_controller_pb2.OpNetCreateNodesResponse(
                    node_ids=[]
                )

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=_MismatchCreateNodesClient(),
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenNodeIdInvalid(self) -> None:
        class _InvalidNodeIdClient:
            async def CreateNodes(self, request):
                return opnet_controller_pb2.OpNetCreateNodesResponse(
                    node_ids=["not-a-uuid"]
                )

        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=_InvalidNodeIdClient(),
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenInsertUnexpectedFailure(self) -> None:
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            return (
                getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabOperatorInstances.__table__
            )

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesRetriesWhenInsertSerializationFails(self) -> None:
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            if (
                getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabOperatorInstances.__table__
            ):
                return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertIsNone(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "SUBMITTED")

    async def test_createOperatorInstancesIgnoresExpectedInsertFailure(self) -> None:
        class _DuplicateNodeClient:
            def __init__(self, node_id: uuid.UUID) -> None:
                self._node_id = node_id

            async def CreateNodes(self, request):
                return opnet_controller_pb2.OpNetCreateNodesResponse(
                    node_ids=[str(self._node_id) for _ in request.nodes]
                )

        job_id, controller_id, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        duplicate_node_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabNodes).values(
                    id=duplicate_node_id,
                    controller_id=controller_id,
                    name="duplicate-node",
                )
            )
        server = self._buildFlowServer(
            opnet_manager_client=_DuplicateNodeClient(duplicate_node_id),
        )

        result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "SUBMITTED")

    async def test_createOperatorInstancesFailsWhenExecutorUpdateDbFails(self) -> None:
        job_id, controller_id, _, operator_ids = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )
        async with self.Session.begin() as session:
            for operator_name, operator_id in operator_ids.items():
                node_id = uuid.uuid4()
                await session.execute(
                    insert(TabNodes).values(
                        id=node_id,
                        controller_id=controller_id,
                        name=f"{operator_name}-0",
                    )
                )
                await session.execute(
                    insert(TabOperatorInstances).values(
                        operator_id=operator_id,
                        slot_index=0,
                        node_id=node_id,
                        executor_id=None,
                    )
                )

        def _should_raise(statement):
            return (
                getattr(statement, "__visit_name__", "") == "update"
                and getattr(statement, "table", None) == TabOperatorInstances.__table__
            )

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesFailsWhenFinalUpdateDbFails(self) -> None:
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        update_count = 0

        def _should_raise(statement):
            nonlocal update_count
            if (
                getattr(statement, "__visit_name__", "") == "update"
                and getattr(statement, "table", None) == TabFlowJobs.__table__
            ):
                update_count += 1
                return update_count == 2
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertFalse(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createOperatorInstancesRetriesWhenFinalUpdateSerializationFails(self) -> None:
        job_id, _, _, _ = await self._async_prepareOperatorInstancesJob(insert_links=True)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        update_count = 0

        def _should_raise(statement):
            nonlocal update_count
            if (
                getattr(statement, "__visit_name__", "") == "update"
                and getattr(statement, "table", None) == TabFlowJobs.__table__
            ):
                update_count += 1
                if update_count == 2:
                    return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createOperatorInstances(job_id, await self._async_loadJobDag(job_id))
        self.assertIsNone(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "SUBMITTED")

    async def test_createOperatorInstancesCreatesScatterGatherPorts(self) -> None:
        serialized_dag = self._buildSerializedScatterGatherDagWithGathererSublink()
        job_id, controller_id, dag, _ = await self._async_prepareOperatorInstancesJob(
            serialized_dag=serialized_dag,
            insert_links=True,
            app_id="scatter-gather-create-instances",
        )
        server = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)

        result = await server._async_createOperatorInstances(job_id, dag)
        self.assertTrue(result)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(TabNodes.name, TabPorts.name, TabPorts.kind)
                    .join(TabPorts, TabPorts.node_id == TabNodes.id)
                    .where(TabNodes.controller_id == controller_id)
                )
            ).all()

        ports_by_node: dict[str, set[tuple[str, str]]] = defaultdict(set)
        for node_name, port_name, port_kind in rows:
            ports_by_node[node_name].add((port_name, port_kind))

        self.assertIn(("fanout", "SCATTER"), ports_by_node.get("Scatterer-0-attempt-1", set()))
        self.assertIn(("fanin", "GATHER"), ports_by_node.get("Gatherer-0-attempt-1", set()))
        self.assertIn(("left_out", "EGRESS"), ports_by_node.get("Bridge-0-attempt-1", set()))

    async def test_createFlowJobFailsForInvalidDagLinkFields(self) -> None:
        link_dags = [
            self._buildSerializedDagWithLink(link_name=""),
            self._buildSerializedDagWithLink(include_payload_type=False),
        ]
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )
        for serialized_dag in link_dags:
            with self.subTest(serialized_dag=serialized_dag):
                job_id = await self._async_insertJob(
                    status="SUBMITTED",
                    last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
                    serialized_dag=serialized_dag,
                )
                result = await server.async_createFlowJob(job_id)
                self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)

                async with self.Session() as session:
                    status_row = (
                        await session.execute(
                            select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                        )
                    ).one()
                    link_rows = (
                        await session.execute(
                            select(TabDagLinks.name).where(TabDagLinks.flow_job_id == job_id)
                        )
                    ).all()
                (status,) = status_row
                self.assertEqual(status, "FAILED")
                self.assertEqual(link_rows, [])

    async def test_createFlowJobFailsWhenDagLinkOpNetCreateFails(self) -> None:
        class _FailingCreateQueueSubstrateManagerService(_FakeSubstrateManagerService):
            def _handleCreateQueue(self, request):
                return opnet_server_module.opnet_substrate_pb2.OpNetSubstrateCreateQueueResponse(
                    result=self._buildResult(
                        opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_INTERNAL,
                        "boom",
                    )
                )

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        failing_substrate_manager_uds_path = os.path.join(
            tempfile.gettempdir(), f"flow-server-substrate-manager-failing-{uuid.uuid4().hex}.sock"
        )
        try:
            os.unlink(failing_substrate_manager_uds_path)
        except FileNotFoundError:
            pass
        failing_substrate_manager_service = _FailingCreateQueueSubstrateManagerService()
        failing_substrate_manager_server = Server([failing_substrate_manager_service])
        await NetTarget.parseTarget(
            failing_substrate_manager_uds_path
        ).withUdsMode(0o666).async_bindGrpclibServer(failing_substrate_manager_server)
        substrateConfig = _buildSubstrateConfig(
            managerTarget=f"unix://{failing_substrate_manager_uds_path}",
            nodeTarget=f"unix://{self._substrate_node_uds_path}",
            pendingAckMaxDurationMillis=60_000,
        )
        failing_node_collection = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase="OPERATORS",
            substrateConfig=substrateConfig,
        )
        failing_link_collection = OpNetLinkCollection(
            cluster_id=self.cluster_id,
            usecase="OPERATORS",
            substrateConfig=substrateConfig,
        )
        failing_controller_collection = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase="OPERATORS",
            substrateConfig=substrateConfig,
            node_collection=failing_node_collection,
            link_collection=failing_link_collection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        failing_manager_service = OpNetManagerService(
            controller_collection=failing_controller_collection,
            controller_session_maker=self.Session,
        )
        uds_path = os.path.join(tempfile.gettempdir(), f"opnet-manager-failing-{uuid.uuid4().hex}.sock")
        try:
            os.unlink(uds_path)
        except FileNotFoundError:
            pass
        failing_server = Server([failing_manager_service])
        await NetTarget.parseTarget(uds_path).withUdsMode(0o666).async_bindGrpclibServer(
            failing_server
        )
        failing_channel = Channel(path=uds_path)
        failing_client = opnet_controller_grpc.OpNetManagerServiceStub(failing_channel)

        server = self._buildFlowServer(
            opnet_manager_client=failing_client,
        )

        try:
            result = await server.async_createFlowJob(job_id)
            self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)
        finally:
            failing_channel.close()
            failing_server.close()
            await failing_server.wait_closed()
            if os.path.exists(uds_path):
                try:
                    os.unlink(uds_path)
                except Exception:
                    pass
            failing_substrate_manager_server.close()
            await failing_substrate_manager_server.wait_closed()
            if os.path.exists(failing_substrate_manager_uds_path):
                try:
                    os.unlink(failing_substrate_manager_uds_path)
                except Exception:
                    pass
            await failing_controller_collection.async_close()

        async with self.Session() as session:
            status_row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = status_row
        self.assertEqual(status, "FAILED")

    async def test_createFlowJobHandlesConcurrentDagLinkInsert(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )
        original_partition = flow_server_module.sqldb_utils.async_partitionOnIntegrityErrors

        racedLinks: list[str] = []

        async def _async_partitionWithRace(items, persist_fn, *, reason_fn=None):
            # The DAG-link batch: CreateDagLinks gives each link item its
            # resolved producers as `egress_endpoint_rows` before persisting.
            if not racedLinks and items and "egress_endpoint_rows" in items[0]:
                item = items[0]
                # A competing Flow Server commits the link and its producers
                # in one transaction, between CreateDagLinks' read and insert.
                async with self.Session.begin() as session:
                    await session.execute(
                        insert(TabDagLinks).values(
                            flow_job_id=job_id,
                            **{
                                column: item[column]
                                for column in (
                                    "name",
                                    "link_type",
                                    "ingress_operator_id",
                                    "ingress_port",
                                    "payload_type",
                                    "link_id",
                                    "parent_link",
                                    "link_group",
                                    "group_subport",
                                )
                            },
                        )
                    )
                    for egressOperatorId, egressPort in item["egress_endpoint_rows"]:
                        await session.execute(
                            insert(TabDagLinkEgressEndpoints).values(
                                flow_job_id=job_id,
                                link_name=item["name"],
                                egress_operator_id=egressOperatorId,
                                egress_port=egressPort,
                            )
                        )
                racedLinks.append(item["name"])
            return await original_partition(items, persist_fn, reason_fn=reason_fn)

        flow_server_module.sqldb_utils.async_partitionOnIntegrityErrors = _async_partitionWithRace
        try:
            result = await server.async_createFlowJob(job_id)
            self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)
        finally:
            flow_server_module.sqldb_utils.async_partitionOnIntegrityErrors = original_partition

        # The race fired, on the link whose producers are checked below.
        self.assertEqual(racedLinks, ["link-1"])
        async with self.Session() as session:
            link_rows = (
                await session.execute(
                    select(TabDagLinks.name).where(TabDagLinks.flow_job_id == job_id)
                )
            ).all()
        link_names = {name for (name,) in link_rows}
        self.assertEqual(link_names, {"inject-link", "link-1"})
        self.assertEqual(await self._async_dagLinkProducers(job_id, "link-1"), {("producer", "out")})

    async def test_createDagLinksHandlesExistingOpNetLink(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        create_request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(self.cluster_id),
            usecase="OPERATORS",
            name="existing-controller",
        )
        response = await self._opnet_manager_client.CreateController(create_request)
        controller_id = uuid.UUID(response.controller_id)
        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        ).SerializeToString()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
            insert_controller=False,
        )
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabLinks).values(
                    controller_id=controller_id,
                    link_name="link-1",
                    payload_type=payload,
                )
            )
            dag = dag_pb2.Dag()
            dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
            await session.execute(
                insert(TabDagOperators).values(
                    **self._buildOperatorRow(job_id=job_id, operator=dag.operators[0])
                )
            )
            await session.execute(
                insert(TabDagOperators).values(
                    **self._buildOperatorRow(job_id=job_id, operator=dag.operators[1])
                )
            )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server._async_createDagLinks(job_id, await self._async_loadJobDag(job_id))
        self.assertTrue(result)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabDagLinks.link_id).where(
                        TabDagLinks.flow_job_id == job_id,
                        TabDagLinks.name == "link-1",
                    )
                )
            ).one()
        (link_id,) = row
        self.assertIsNotNone(link_id)

    async def test_createDagLinksRetriesWhenInsertSerializationFails(self) -> None:
        job_id, _, dag, _ = await self._async_prepareOperatorInstancesJob(insert_links=False)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            if (
                getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabDagLinks.__table__
            ):
                return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createDagLinks(job_id, dag)
        self.assertIsNone(result)
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")

    async def test_createDagLinksPersistsScatterGatherLinkGroupsAndGathererSublinks(self) -> None:
        serialized_dag = self._buildSerializedScatterGatherDagWithGathererSublink()
        create_controller_request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(self.cluster_id),
            usecase="OPERATORS",
            name="scatter-gather-controller",
        )
        create_controller_response = await self._opnet_manager_client.CreateController(
            create_controller_request
        )
        controller_id = uuid.UUID(create_controller_response.controller_id)
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
            insert_controller=False,
        )
        dag = await self._async_loadJobDag(job_id)
        await self._async_insertDagOperators(job_id=job_id, dag=dag)
        link_ids = {
            "inject-link": uuid.uuid4(),
            "scatter-left": uuid.uuid4(),
            "gatherer-root": uuid.uuid4(),
            "gatherer-root/left": uuid.uuid4(),
        }
        payloadByLinkName = {link.name: link.payload_type.SerializeToString() for link in dag.links}
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["inject-link"],
                    controller_id=controller_id,
                    link_name="inject-link",
                    payload_type=payloadByLinkName["inject-link"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["scatter-left"],
                    controller_id=controller_id,
                    link_name="scatter-left",
                    payload_type=payloadByLinkName["scatter-left"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["gatherer-root"],
                    controller_id=controller_id,
                    link_name="gatherer-root",
                    payload_type=payloadByLinkName["gatherer-root"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["gatherer-root/left"],
                    controller_id=controller_id,
                    link_name="gatherer-root/left",
                    payload_type=payloadByLinkName["gatherer-root/left"],
                    link_class="GATHERER_SUBLINK",
                    parent_link_id=link_ids["gatherer-root"],
                    group_subport="left",
                )
            )

        injector_link_ref = f"braft://group-a/{link_ids['inject-link']}"
        create_links_response = opnet_controller_pb2.OpNetCreateLinksResponse()
        for link_name in ("inject-link", "scatter-left", "gatherer-root", "gatherer-root/left"):
            create_links_response.results.add(
                controller_id=str(controller_id),
                link_name=link_name,
                link_id=str(link_ids[link_name]),
                status=opnet_controller_pb2.CREATED,
                link_ref=(injector_link_ref if link_name == "inject-link" else ""),
            )
        opnet_manager = AsyncMock()
        opnet_manager.CreateLinks.return_value = create_links_response
        server = self._buildFlowServer(opnet_manager_client=opnet_manager)

        result = await server._async_createDagLinks(job_id, dag)
        self.assertTrue(result)

        opnet_manager.CreateLinks.assert_awaited_once()
        create_links_request = opnet_manager.CreateLinks.await_args.args[0]
        self.assertEqual(len(create_links_request.links), 4)
        gatherer_sublinks = [
            spec
            for spec in create_links_request.links
            if spec.link_class == opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK
        ]
        self.assertEqual(len(gatherer_sublinks), 1)
        gatherer_sublink = gatherer_sublinks[0]
        self.assertEqual(gatherer_sublink.link_name, "")
        self.assertEqual(gatherer_sublink.parent_link_name, "gatherer-root")
        self.assertEqual(gatherer_sublink.link_group, "gatherer-group")
        self.assertEqual(gatherer_sublink.group_subport, "left")
        self.assertTrue(gatherer_sublink.derive_link_name)
        self.assertEqual(len(create_links_request.link_groups), 2)
        self.assertEqual(len(create_links_request.scatter_gather_group_bindings), 1)
        self.assertEqual(
            create_links_request.scatter_gather_group_bindings[0].scatterer_group,
            "scatterer-group",
        )
        self.assertEqual(
            create_links_request.scatter_gather_group_bindings[0].gatherer_group,
            "gatherer-group",
        )

        async with self.Session() as session:
            gatherer_sublink_row = (
                await session.execute(
                    select(
                        TabDagLinks.link_type,
                        TabDagLinks.parent_link,
                        TabDagLinks.link_group,
                        TabDagLinks.group_subport,
                    )
                    .where(TabDagLinks.flow_job_id == job_id)
                    .where(TabDagLinks.name == "gatherer-root/left")
                )
            ).one()
            link_group_rows = (
                await session.execute(
                    select(
                        TabDagLinkGroups.name,
                        TabDagLinkGroups.root_link,
                    ).where(TabDagLinkGroups.flow_job_id == job_id)
                )
            ).all()
            sublink_rows = (
                await session.execute(
                    select(
                        TabDagLinkGroupSublinks.link_group,
                        TabDagLinkGroupSublinks.subport,
                        TabDagLinkGroupSublinks.link_name,
                    ).where(TabDagLinkGroupSublinks.flow_job_id == job_id)
                )
            ).all()
            binding_rows = (
                await session.execute(
                    select(
                        TabDagScatterGatherGroupBindings.scatterer_group,
                        TabDagScatterGatherGroupBindings.gatherer_group,
                    ).where(TabDagScatterGatherGroupBindings.flow_job_id == job_id)
                )
            ).all()

        self.assertEqual(gatherer_sublink_row[0], "GATHERER_SUBLINK")
        self.assertEqual(gatherer_sublink_row[1], "gatherer-root")
        self.assertEqual(gatherer_sublink_row[2], "gatherer-group")
        self.assertEqual(gatherer_sublink_row[3], "left")
        self.assertEqual(
            {name: root_link for (name, root_link) in link_group_rows},
            {
                "scatterer-group": None,
                "gatherer-group": "gatherer-root",
            },
        )
        self.assertEqual(
            {(group, subport, link_name) for (group, subport, link_name) in sublink_rows},
            {
                ("scatterer-group", "left", "scatter-left"),
                ("gatherer-group", "left", "gatherer-root/left"),
            },
        )
        self.assertEqual(binding_rows, [("scatterer-group", "gatherer-group")])

    async def test_createDagLinksRejectsInvalidScatterGatherDagConsistency(self) -> None:
        dag = dag_pb2.Dag()
        dag.ParseFromString(
            base64.b64decode(self._buildSerializedScatterGatherDagWithGathererSublink().encode("ascii"))
        )
        scatterer_group = next(group for group in dag.link_groups if group.name == "scatterer-group")
        extra_scatterer_sublink = scatterer_group.sublinks.add()
        extra_scatterer_sublink.subport = "right"
        extra_scatterer_sublink.link_name = "scatter-right"
        serialized_dag = base64.b64encode(dag.SerializeToString()).decode("ascii")

        create_controller_response = await self._opnet_manager_client.CreateController(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.cluster_id),
                usecase="OPERATORS",
                name="invalid-scatter-gather-controller",
            )
        )
        controller_id = uuid.UUID(create_controller_response.controller_id)
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
            insert_controller=False,
        )
        loaded_dag = await self._async_loadJobDag(job_id)
        await self._async_insertDagOperators(job_id=job_id, dag=loaded_dag)
        opnet_manager = AsyncMock()
        server = self._buildFlowServer(opnet_manager_client=opnet_manager)

        result = await server._async_createDagLinks(job_id, loaded_dag)

        self.assertFalse(result)
        opnet_manager.CreateLinks.assert_not_awaited()
        async with self.Session() as session:
            job_row = (
                await session.execute(
                    select(TabFlowJobs.status, TabFlowJobs.job_termination_reason).where(
                        TabFlowJobs.id == job_id
                    )
                )
            ).one()
        self.assertEqual(job_row[0], "FAILED")
        self.assertIn("link_group sublink references unknown link scatterer-group/right", job_row[1] or "")

    async def test_createDagLinksRecoversFromPartialScatterGatherRows(self) -> None:
        serialized_dag = self._buildSerializedScatterGatherDagWithGathererSublink()
        create_controller_response = await self._opnet_manager_client.CreateController(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.cluster_id),
                usecase="OPERATORS",
                name="partial-scatter-gather-controller",
            )
        )
        controller_id = uuid.UUID(create_controller_response.controller_id)
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
            insert_controller=False,
        )
        dag = await self._async_loadJobDag(job_id)
        await self._async_insertDagOperators(job_id=job_id, dag=dag)
        link_ids = {
            "inject-link": uuid.uuid4(),
            "scatter-left": uuid.uuid4(),
            "gatherer-root": uuid.uuid4(),
            "gatherer-root/left": uuid.uuid4(),
        }
        payload_by_link_name = {link.name: link.payload_type.SerializeToString() for link in dag.links}
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["inject-link"],
                    controller_id=controller_id,
                    link_name="inject-link",
                    payload_type=payload_by_link_name["inject-link"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["scatter-left"],
                    controller_id=controller_id,
                    link_name="scatter-left",
                    payload_type=payload_by_link_name["scatter-left"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["gatherer-root"],
                    controller_id=controller_id,
                    link_name="gatherer-root",
                    payload_type=payload_by_link_name["gatherer-root"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=link_ids["gatherer-root/left"],
                    controller_id=controller_id,
                    link_name="gatherer-root/left",
                    payload_type=payload_by_link_name["gatherer-root/left"],
                    link_class="GATHERER_SUBLINK",
                    parent_link_id=link_ids["gatherer-root"],
                    group_subport="left",
                )
            )
            operator_rows = (
                await session.execute(
                    select(TabDagOperators.id, TabDagOperators.name).where(
                        TabDagOperators.flow_job_id == job_id
                    )
                )
            ).all()
            operator_by_name = {name: operator_id for operator_id, name in operator_rows}
            await session.execute(
                insert(TabDagLinkGroups).values(
                    flow_job_id=job_id,
                    name="scatterer-group",
                    anchor_operator_id=operator_by_name["Scatterer"],
                    anchor_port="fanout",
                    root_link=None,
                )
            )

        create_links_response = opnet_controller_pb2.OpNetCreateLinksResponse()
        injector_link_ref = f"braft://group-a/{link_ids['inject-link']}"
        for link_name in ("inject-link", "scatter-left", "gatherer-root", "gatherer-root/left"):
            create_links_response.results.add(
                controller_id=str(controller_id),
                link_name=link_name,
                link_id=str(link_ids[link_name]),
                status=opnet_controller_pb2.CREATED,
                link_ref=(injector_link_ref if link_name == "inject-link" else ""),
            )
        opnet_manager = AsyncMock()
        opnet_manager.CreateLinks.return_value = create_links_response
        server = self._buildFlowServer(opnet_manager_client=opnet_manager)

        result = await server._async_createDagLinks(job_id, dag)

        self.assertTrue(result)
        async with self.Session() as session:
            group_count = (
                await session.execute(
                    select(func.count()).select_from(TabDagLinkGroups).where(
                        TabDagLinkGroups.flow_job_id == job_id
                    )
                )
            ).scalar_one()
            sublink_count = (
                await session.execute(
                    select(func.count()).select_from(TabDagLinkGroupSublinks).where(
                        TabDagLinkGroupSublinks.flow_job_id == job_id
                    )
                )
            ).scalar_one()
            binding_count = (
                await session.execute(
                    select(func.count()).select_from(TabDagScatterGatherGroupBindings).where(
                        TabDagScatterGatherGroupBindings.flow_job_id == job_id
                    )
                )
            ).scalar_one()
        self.assertEqual(group_count, 2)
        self.assertEqual(sublink_count, 2)
        self.assertEqual(binding_count, 1)

    async def test_createDagLinksRehydratesScatterGatherRowsAfterRestart(self) -> None:
        serialized_dag = self._buildSerializedScatterGatherDagWithGathererSublink()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        partial_server = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)
        dag = await self._async_loadJobDag(job_id)

        controller_status = await partial_server._async_createFlowJobController(job_id)
        self.assertEqual(controller_status, flow_server_pb2.JOB_STATUS_CREATED)
        self.assertTrue(await partial_server._async_createDagOperators(job_id, dag))
        self.assertTrue(await partial_server._async_createDagLinks(job_id, dag))

        async with self.Session() as session:
            status_row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
            counts_before = (
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagLinks).where(
                            TabDagLinks.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagLinkGroups).where(
                            TabDagLinkGroups.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagLinkGroupSublinks).where(
                            TabDagLinkGroupSublinks.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagScatterGatherGroupBindings).where(
                            TabDagScatterGatherGroupBindings.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
            )
        self.assertEqual(status_row[0], "SUBMITTED")
        self.assertEqual(counts_before, (4, 2, 2, 1))

        recovered_server = self._buildFlowServer(opnet_manager_client=self._opnet_manager_client)
        rehydrated_dag = await self._async_loadJobDag(job_id)
        self.assertTrue(await recovered_server._async_createDagLinks(job_id, rehydrated_dag))

        async with self.Session() as session:
            status_row_after = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
            counts_after = (
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagLinks).where(
                            TabDagLinks.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagLinkGroups).where(
                            TabDagLinkGroups.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagLinkGroupSublinks).where(
                            TabDagLinkGroupSublinks.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
                (
                    await session.execute(
                        select(func.count()).select_from(TabDagScatterGatherGroupBindings).where(
                            TabDagScatterGatherGroupBindings.flow_job_id == job_id
                        )
                    )
                ).scalar_one(),
            )
        self.assertEqual(status_row_after[0], "SUBMITTED")
        self.assertEqual(counts_after, (4, 2, 2, 1))

    async def test_createDagLinksPersistsNoSyncConnectionIdForBraftSynchronousJob(self) -> None:
        serialized_dag = self._buildSerializedSynchronousDag()
        controller_id = uuid.uuid4()
        injector_link_id = uuid.uuid4()
        retriever_link_id = uuid.uuid4()
        gatherer_sublink_id = uuid.uuid4()
        injector_link_ref = f"braft://group-a/{injector_link_id}"
        retriever_link_ref = f"braft://group-a/{retriever_link_id}"
        gatherer_bridge_link_ref = f"{controller_id}/{retriever_link_id}/sync"
        expected_scatterer_connection_id = "6a247316-a67b-54f8-bf6f-b24157cad18e"
        gatherer_consumer_handle = "return-consumer://handle"

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
            insert_controller=True,
            app_id="app.example",
            job_type="SYNCHRONOUS",
        )
        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == job_id)
                .values(substrate="braft")
            )

        dag = await self._async_loadJobDag(job_id)
        await self._async_insertDagOperators(job_id=job_id, dag=dag)
        payload_by_link_name = {link.name: link.payload_type.SerializeToString() for link in dag.links}
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabLinks).values(
                    id=injector_link_id,
                    controller_id=controller_id,
                    link_name="inject-link",
                    payload_type=payload_by_link_name["inject-link"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=retriever_link_id,
                    controller_id=controller_id,
                    link_name="deadend-link",
                    payload_type=payload_by_link_name["deadend-link"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=gatherer_sublink_id,
                    controller_id=controller_id,
                    link_name="deadend-link/sync",
                    payload_type=payload_by_link_name["deadend-link"],
                )
            )

        opnet_manager = AsyncMock()
        create_links_response = opnet_controller_pb2.OpNetCreateLinksResponse()
        create_links_response.results.add(
            controller_id=str(controller_id),
            link_name="inject-link",
            link_id=str(injector_link_id),
            status=opnet_controller_pb2.CREATED,
            link_ref=injector_link_ref,
        )
        create_links_response.results.add(
            controller_id=str(controller_id),
            link_name="deadend-link",
            link_id=str(retriever_link_id),
            status=opnet_controller_pb2.CREATED,
            link_ref=retriever_link_ref,
        )
        create_links_response.results.add(
            controller_id=str(controller_id),
            link_name="deadend-link/sync",
            link_id=str(gatherer_sublink_id),
            status=opnet_controller_pb2.CREATED,
        )
        opnet_manager.CreateLinks.return_value = create_links_response
        opnet_manager.GetOrCreateSyncScatterGatherHandles.return_value = (
            opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesResponse(
                scatterer_connection_id=expected_scatterer_connection_id,
                gatherer_consumer_handle=gatherer_consumer_handle,
                bridge_link_ref=gatherer_bridge_link_ref,
            )
        )
        server = self._buildFlowServer(opnet_manager_client=opnet_manager)

        result = await server._async_createDagLinks(job_id, dag)
        self.assertTrue(result)

        opnet_manager.CreateLinks.assert_awaited_once()
        create_links_request = opnet_manager.CreateLinks.await_args.args[0]
        queue_kind_by_name = {
            spec.link_name: spec.queue_kind for spec in create_links_request.links
        }
        self.assertEqual(
            queue_kind_by_name["inject-link"],
            opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
        )
        self.assertEqual(
            queue_kind_by_name["deadend-link"],
            opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
        )
        gatherer_sublink_specs = [
            spec
            for spec in create_links_request.links
            if spec.link_class == opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK
        ]
        self.assertEqual(len(gatherer_sublink_specs), 1)
        self.assertEqual(gatherer_sublink_specs[0].parent_link_name, "deadend-link")
        self.assertEqual(gatherer_sublink_specs[0].group_subport, "sync")
        self.assertEqual(len(create_links_request.scatter_gather_group_bindings), 1)

        opnet_manager.GetOrCreateSyncScatterGatherHandles.assert_awaited_once()
        get_handle_request = opnet_manager.GetOrCreateSyncScatterGatherHandles.await_args.args[0]
        self.assertEqual(get_handle_request.controller_id, str(controller_id))
        self.assertEqual(get_handle_request.injector_link_id, str(injector_link_id))
        self.assertEqual(get_handle_request.retriever_link_id, str(retriever_link_id))
        self.assertEqual(get_handle_request.subport_name, "sync")

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.bridge_ingress_link_ref,
                        TabFlowJobs.return_queue_link_ref,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        bridge_ingress_link_ref, persisted_return_queue_link_ref = row
        self.assertEqual(bridge_ingress_link_ref, injector_link_ref)
        self.assertEqual(persisted_return_queue_link_ref, gatherer_bridge_link_ref)
        # Boundary design §11: the connection IDs are capabilities, held in
        # memory only (the real-manager tests below cover the cache).
        await self._async_assertNoConnectionIdInFlowDb(
            expected_scatterer_connection_id, gatherer_consumer_handle
        )

    async def test_createDagLinksSkipsReturnHandleForGrpcSynchronousJob(self) -> None:
        serialized_dag = self._buildSerializedSynchronousDag()
        controller_id = uuid.uuid4()
        injector_link_id = uuid.uuid4()
        return_link_id = uuid.uuid4()
        injector_link_ref = f"mem://{injector_link_id}"
        return_link_ref = f"mem://{return_link_id}"

        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
            controller_id=controller_id,
            insert_controller=True,
            app_id="app.example",
            job_type="SYNCHRONOUS",
        )
        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == job_id)
                .values(substrate="grpc")
            )

        dag = await self._async_loadJobDag(job_id)
        await self._async_insertDagOperators(job_id=job_id, dag=dag)
        payload_by_link_name = {link.name: link.payload_type.SerializeToString() for link in dag.links}
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabLinks).values(
                    id=injector_link_id,
                    controller_id=controller_id,
                    link_name="inject-link",
                    payload_type=payload_by_link_name["inject-link"],
                )
            )
            await session.execute(
                insert(TabLinks).values(
                    id=return_link_id,
                    controller_id=controller_id,
                    link_name="deadend-link",
                    payload_type=payload_by_link_name["deadend-link"],
                )
            )

        opnet_manager = AsyncMock()
        create_links_response = opnet_controller_pb2.OpNetCreateLinksResponse()
        create_links_response.results.add(
            controller_id=str(controller_id),
            link_name="inject-link",
            link_id=str(injector_link_id),
            status=opnet_controller_pb2.CREATED,
            link_ref=injector_link_ref,
        )
        create_links_response.results.add(
            controller_id=str(controller_id),
            link_name="deadend-link",
            link_id=str(return_link_id),
            status=opnet_controller_pb2.CREATED,
            link_ref=return_link_ref,
        )
        opnet_manager.CreateLinks.return_value = create_links_response
        server = self._buildFlowServer(opnet_manager_client=opnet_manager)

        result = await server._async_createDagLinks(job_id, dag)
        self.assertTrue(result)

        opnet_manager.CreateLinks.assert_awaited_once()
        create_links_request = opnet_manager.CreateLinks.await_args.args[0]
        queue_kind_by_name = {
            spec.link_name: spec.queue_kind for spec in create_links_request.links
        }
        self.assertEqual(
            queue_kind_by_name["deadend-link"],
            opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
        )
        opnet_manager.GetOrCreateInjectorProducerHandle.assert_not_called()
        opnet_manager.GetOrCreateSyncScatterGatherHandles.assert_not_called()

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.return_queue_link_ref).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (persisted_return_queue_link_ref,) = row
        self.assertFalse((persisted_return_queue_link_ref or "").strip())
        # No sync ingress: the job's lookup answers no return consumer.
        stream = _UnaryStream(
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(app_id="app.example")
        )
        await server.async_getJobIngressLinkRefByAppId(stream)
        self.assertEqual(stream.response.return_consumer_handle, "")
        self.assertEqual(stream.response.producer_handle, injector_link_ref)

    # Boundary design §11 "Handle source": a synchronous job's connection IDs
    # come from OpNet Manager into Flow Server memory, once per job, and never
    # reach the Flow DB. These run the real Flow Server against the real OpNet
    # Manager (over UDS, on the fake substrate every test here uses) and the
    # flow schema's in-memory PostgreSQL; the only wrapper counts the
    # manager's `GetOrCreateSyncScatterGatherHandles` and can hold it.

    async def _async_startedSyncJob(
        self,
        *,
        appId: str,
        managerClient: "_SyncHandleCountingOpNetManagerClient",
        creator: FlowServerService | None = None,
    ) -> uuid.UUID:
        """A braft synchronous job created and started through the real stages.

        By `creator` when given (the caller closes it); otherwise by a Flow
        Server closed once the job has started.
        """

        class _SuccessfulLaunchClient(_DelegatingExecutorControlClient):
            def __init__(self, real_client):
                self._real_client = real_client

            async def Create(self, request):
                return await self._real_client.Create(request)

            async def Launch(self, request):
                return executor_control_service_pb2.LaunchResponse(
                    job_id=request.executor_id,
                    status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                )

        jobId = await self._async_insertSyncJob(appId=appId)
        ownsCreator = creator is None
        if creator is None:
            creator = self._buildFlowServer(opnet_manager_client=managerClient)
        try:
            self.assertEqual(
                await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED
            )
            await self._async_callStartJob(server=creator, jobId=jobId)
        finally:
            if ownsCreator:
                await creator.async_close()
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")
        return jobId

    async def _async_insertSyncJob(self, *, appId: str) -> uuid.UUID:
        return await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedSynchronousDag(),
            app_id=appId,
            job_type="SYNCHRONOUS",
        )

    async def _async_cancelAndTearDown(self, server: FlowServerService, jobId: uuid.UUID) -> None:
        """`CancelJob`, then the create loop's finalization of it, as `server` runs them."""
        await server.async_cancelJob(
            _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
        )
        await server._async_finalizeCancelledJob(jobId)
        self.assertEqual(await self._async_getStatus(jobId), "CANCELLED")

    async def _async_lookUpIngress(
        self, server: FlowServerService, appId: str
    ) -> flow_server_pb2.GetJobIngressLinkRefByAppIdResponse:
        stream = _UnaryStream(flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(app_id=appId))
        await server.async_getJobIngressLinkRefByAppId(stream)
        return stream.response

    async def _async_invokeLookups(
        self, server: FlowServerService, appId: str, jobId: uuid.UUID
    ) -> flow_server_pb2.GetJobIngressLinkRefByAppIdResponse:
        """The Flow Server reads one gateway invoke makes: the app's ingress and its job's metadata."""
        ingress = await self._async_lookUpIngress(server, appId)
        metadata = _UnaryStream(flow_server_pb2.GetJobInjectionMetadataRequest(job_id=str(jobId)))
        await server.async_getJobInjectionMetadata(metadata)
        self.assertEqual(metadata.response.job_type, "SYNCHRONOUS")
        return ingress

    async def _async_assertNoConnectionIdInFlowDb(self, *connectionIds: str) -> None:
        """Every row of every Flow DB table, as text, holds none of `connectionIds`."""
        self.assertTrue(all(connectionIds))
        found: list[str] = []
        async with self.Session() as session:
            tableNames = [
                row[0]
                for row in (
                    await session.execute(
                        text(
                            "SELECT table_name FROM information_schema.tables "
                            "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"
                        )
                    )
                ).all()
            ]
            self.assertIn("tab_flow_jobs", tableNames)
            for tableName in tableNames:
                quoted = tableName.replace('"', '""')
                rows = (
                    await session.execute(text(f'SELECT t::text FROM public."{quoted}" AS t'))
                ).scalars().all()
                for rowText in rows:
                    found.extend(
                        tableName for connectionId in connectionIds if connectionId in rowText
                    )
        self.assertEqual(found, [], "a connection ID was stored in the Flow DB")

    def _fakeSubstrateSyncConnectionIds(self) -> tuple[str, str]:
        """The scatterer and gatherer connection IDs the fake substrate issued: one each."""
        scatterers = list(self._substrate_node_service._scattererHandles.values())
        gatherers = list(self._substrate_node_service._gathererHandles.values())
        self.assertEqual(len(scatterers), 1)
        self.assertEqual(len(gatherers), 1)
        return scatterers[0], gatherers[0]

    async def test_aStuckSyncHandleCallHoldsNeitherOtherJobsNorATransaction(self) -> None:
        # GKE stress run 5: one job's `GetOrCreateSyncScatterGatherHandles`
        # never returned. It held a Flow DB transaction open for 25 minutes
        # and the create loop for 28, so jobs submitted meanwhile stayed
        # SUBMITTED. Here the manager never answers the first call.
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        manager.stallNextSyncHandleCall()
        # Long enough that the other job is created while the stuck call
        # still hangs; the stuck job then retries after it.
        attemptTimeoutSeconds = 30.0
        server = self._buildFlowServer(
            opnet_manager_client=manager,
            enableCreateLoop=True,
            createLoopIntervalSeconds=0.05,
            syncHandleAttemptTimeoutSeconds=attemptTimeoutSeconds,
        )
        self.addAsyncCleanup(server.async_close)
        # Registered after the close so it runs first: a server still waiting
        # on the stalled call can then close.
        self.addCleanup(manager.releaseStalledSyncHandleCalls)
        hangGuardSeconds = 120.0

        stuckJobId = await self._async_insertSyncJob(appId=f"stuck-{uuid.uuid4().hex[:8]}")
        await manager.async_waitForSyncHandleCalls(1, timeoutSeconds=hangGuardSeconds)
        self.assertEqual(manager.stalledCallsPending, 1)

        # No Flow DB transaction stays open across the hung call.
        async def _async_idleInTransactionCount() -> int:
            async with self.Session() as session:
                return (
                    await session.execute(
                        text(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE datname = current_database() "
                            "AND state LIKE 'idle in transaction%'"
                        )
                    )
                ).scalar_one()

        idleCount = await _async_idleInTransactionCount()
        guard = time.monotonic() + hangGuardSeconds
        while idleCount != 0 and manager.stalledCallsPending == 1 and time.monotonic() < guard:
            await asyncio.sleep(0.1)
            idleCount = await _async_idleInTransactionCount()
        self.assertEqual(manager.stalledCallsPending, 1)
        self.assertEqual(idleCount, 0, "a Flow DB transaction is open across the hung call")

        # A job submitted while that call hangs is created all the same.
        otherJobId = await self._async_insertSyncJob(appId=f"other-{uuid.uuid4().hex[:8]}")
        guard = time.monotonic() + hangGuardSeconds
        while (
            await self._async_getStatus(otherJobId) != "CREATED"
            and time.monotonic() < guard
        ):
            await asyncio.sleep(0.05)
        self.assertEqual(await self._async_getStatus(otherJobId), "CREATED")
        self.assertEqual(manager.stalledCallsPending, 1, "created only after the stuck call ended")
        self.assertEqual(await self._async_getStatus(stuckJobId), "SUBMITTED")

        # The stuck job's attempt ends at its deadline; the retry is answered
        # and the job is created.
        guard = time.monotonic() + hangGuardSeconds
        while (
            await self._async_getStatus(stuckJobId) != "CREATED"
            and time.monotonic() < guard
        ):
            await asyncio.sleep(0.1)
        self.assertEqual(await self._async_getStatus(stuckJobId), "CREATED")
        self.assertEqual(manager.stalledCallsPending, 0)
        self.assertEqual(manager.syncHandleCalls, 3)

    async def test_syncConnectionIdsAreFetchedOncePerJobAndNeverStored(self) -> None:
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        creator = self._buildFlowServer(opnet_manager_client=manager)
        try:
            jobId = await self._async_startedSyncJob(
                appId=appId, managerClient=manager, creator=creator
            )
            # Creation made the job's sync ingress: one call, nothing stored.
            self.assertEqual(manager.syncHandleCalls, 1)
            scattererId, gathererId = self._fakeSubstrateSyncConnectionIds()
            await self._async_assertNoConnectionIdInFlowDb(scattererId, gathererId)
            # The creating server seeded its cache with that answer: its first
            # lookup makes no call.
            seeded = await self._async_invokeLookups(creator, appId, jobId)
            self.assertEqual(manager.syncHandleCalls, 1)
            self.assertEqual(seeded.producer_handle, scattererId)
            self.assertEqual(seeded.return_consumer_handle, gathererId)
        finally:
            await creator.async_close()

        # A Flow Server that did not create the job (a restart): its cache is
        # empty. Concurrent first lookups share one manager call.
        server = self._buildFlowServer(opnet_manager_client=manager)
        try:
            manager.holdSyncHandleCalls()
            lookups = [
                asyncio.create_task(self._async_invokeLookups(server, appId, jobId))
                for _ in range(5)
            ]
            await manager.async_waitForSyncHandleCalls(2)
            await asyncio.sleep(0.05)
            manager.releaseSyncHandleCalls()
            answers = await asyncio.gather(*lookups)
            self.assertEqual(manager.syncHandleCalls, 2)

            # Further invokes answer from memory: no manager call per invoke.
            for _ in range(3):
                answers.append(await self._async_invokeLookups(server, appId, jobId))
            self.assertEqual(manager.syncHandleCalls, 2)
            for answer in answers:
                # The response the gateway reads, field for field.
                self.assertEqual(answer.app_id, appId)
                self.assertEqual(answer.job_id, str(jobId))
                self.assertEqual(answer.producer_handle, scattererId)
                self.assertEqual(answer.return_consumer_handle, gathererId)
                self.assertTrue(answer.bridge_ingress_link_ref)
                self.assertTrue(answer.return_queue_link_ref.endswith("/sync"))
                self.assertTrue(answer.controller_id)
            await self._async_assertNoConnectionIdInFlowDb(scattererId, gathererId)
        finally:
            await server.async_close()

        # Another restart fetches again: nothing was persisted to read instead.
        restarted = self._buildFlowServer(opnet_manager_client=manager)
        try:
            answer = await self._async_lookUpIngress(restarted, appId)
            self.assertEqual(manager.syncHandleCalls, 3)
            self.assertEqual(answer.producer_handle, scattererId)
            self.assertEqual(answer.return_consumer_handle, gathererId)
        finally:
            await restarted.async_close()

    async def test_syncConnectionIdsLeaveMemoryWhenTheJobEnds(self) -> None:
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        jobId = await self._async_startedSyncJob(appId=appId, managerClient=manager)
        server = self._buildFlowServer(opnet_manager_client=manager)
        try:
            answer = await self._async_lookUpIngress(server, appId)
            self.assertTrue(answer.producer_handle)
            self.assertEqual(manager.syncHandleCalls, 2)
            self.assertIn(jobId, server._syncConnectionIds)

            await server.async_cancelJob(
                _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
            )
            # Still running until the teardown: answered from memory.
            await self._async_lookUpIngress(server, appId)
            self.assertEqual(manager.syncHandleCalls, 2)
            await server._async_finalizeCancelledJob(jobId)
            self.assertEqual(await self._async_getStatus(jobId), "CANCELLED")
            self.assertNotIn(jobId, server._syncConnectionIds)
            with self.assertRaises(GRPCError) as caught:
                await self._async_lookUpIngress(server, appId)
            self.assertEqual(caught.exception.status, Status.NOT_FOUND)
            self.assertEqual(manager.syncHandleCalls, 2)
        finally:
            await server.async_close()

        # The app's next job is a new entry, fetched once.
        secondJobId = await self._async_startedSyncJob(appId=appId, managerClient=manager)
        self.assertEqual(manager.syncHandleCalls, 3)
        server = self._buildFlowServer(opnet_manager_client=manager)
        try:
            answer = await self._async_lookUpIngress(server, appId)
            self.assertEqual(answer.job_id, str(secondJobId))
            self.assertEqual(manager.syncHandleCalls, 4)
            await self._async_lookUpIngress(server, appId)
            self.assertEqual(manager.syncHandleCalls, 4)
        finally:
            await server.async_close()

    async def test_syncConnectionIdFetchTranslatesOnlyAnOutageToUnavailableAndCachesNoFailure(self) -> None:
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        await self._async_startedSyncJob(appId=appId, managerClient=manager)
        server = self._buildFlowServer(opnet_manager_client=manager)
        try:
            # A transport failure is an outage: retryable.
            manager.failNextSyncHandleCall(ConnectionRefusedError("manager is down"))
            with self.assertRaises(GRPCError) as caught:
                await self._async_lookUpIngress(server, appId)
            self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
            self.assertEqual(manager.syncHandleCalls, 2)
            # A manager refusal is not an outage: its status passes through.
            manager.failNextSyncHandleCall(
                GRPCError(Status.FAILED_PRECONDITION, "injector_link_id does not belong to controller_id.")
            )
            with self.assertRaises(GRPCError) as caught:
                await self._async_lookUpIngress(server, appId)
            self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
            self.assertEqual(manager.syncHandleCalls, 3)
            # Neither failure was cached: the next lookup fetches, and keeps it.
            answer = await self._async_lookUpIngress(server, appId)
            self.assertTrue(answer.producer_handle)
            self.assertEqual(manager.syncHandleCalls, 4)
            await self._async_lookUpIngress(server, appId)
            self.assertEqual(manager.syncHandleCalls, 4)
        finally:
            await server.async_close()

    async def test_aFetchForAJobThatEndsMidFetchKeepsNoEntry(self) -> None:
        # The job is ended by another Flow Server process while this one's
        # fetch is in flight, so no drop in this process can run after the
        # fetch registered: only the fetch's own re-read of the job removes it.
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        jobId = await self._async_startedSyncJob(appId=appId, managerClient=manager)
        server = self._buildFlowServer(opnet_manager_client=manager)
        other = self._buildFlowServer(opnet_manager_client=manager)
        try:
            manager.holdSyncHandleCalls()
            lookup = asyncio.create_task(self._async_lookUpIngress(server, appId))
            await manager.async_waitForSyncHandleCalls(2)
            self.assertIn(jobId, server._syncConnectionIds)
            await self._async_cancelAndTearDown(other, jobId)
            manager.releaseSyncHandleCalls()
            answer = await asyncio.wait_for(lookup, timeout=30)
            self.assertEqual(answer.job_id, str(jobId))
            self.assertNotIn(jobId, server._syncConnectionIds)
        finally:
            manager.releaseSyncHandleCalls()
            await server.async_close()
            await other.async_close()

    async def test_aCreatedSyncJobMarkedFailedLeavesNoEntry(self) -> None:
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        creator = self._buildFlowServer(opnet_manager_client=manager)
        try:
            jobId = await self._async_insertSyncJob(appId=appId)
            self.assertEqual(
                await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED
            )
            self.assertIn(jobId, creator._syncConnectionIds)
            await creator._async_markJobFailed(jobId, reason="test: the job failed")
            self.assertEqual(await self._async_getStatus(jobId), "FAILED")
            self.assertNotIn(jobId, creator._syncConnectionIds)
        finally:
            await creator.async_close()

    async def test_aSeedForAJobTornDownWhileCreationWaitsIsNotKept(self) -> None:
        # The review's outage scenario: creation is waiting on
        # `GetOrCreateSyncScatterGatherHandles` when the job is cancelled and
        # torn down (its drops run against an empty map); the answer then
        # arrives and creation seeds a job that is already CANCELLED. Pins the
        # seed's own re-check: the map is read right after the seed, before
        # the lost lease drops anything.
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        server = self._buildFlowServer(
            opnet_manager_client=manager, serviceClass=_SeedProbeFlowServer
        )
        try:
            jobId = await self._async_insertSyncJob(appId=appId)
            manager.holdSyncHandleCalls()
            creation = asyncio.create_task(server.async_createFlowJob(jobId))
            await manager.async_waitForSyncHandleCalls(1)
            await self._async_cancelAndTearDown(server, jobId)
            self.assertNotIn(jobId, server._syncConnectionIds)
            manager.releaseSyncHandleCalls()
            await asyncio.wait_for(creation, timeout=60)
            self.assertEqual(server.keptAfterSeed, [False])
            self.assertEqual(await self._async_getStatus(jobId), "CANCELLED")
            self.assertNotIn(jobId, server._syncConnectionIds)
            scattererId, gathererId = self._fakeSubstrateSyncConnectionIds()
            await self._async_assertNoConnectionIdInFlowDb(scattererId, gathererId)
        finally:
            manager.releaseSyncHandleCalls()
            await server.async_close()

    async def test_aCreationThatLosesItsLeaseAfterSeedingKeepsNoEntry(self) -> None:
        # The job is cancelled, not yet torn down, while creation waits on the
        # manager: the seed's re-check reads CANCEL_PENDING (not ended) and
        # keeps the entry, so only the drop on the lost lease removes it.
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        server = self._buildFlowServer(
            opnet_manager_client=manager, serviceClass=_SeedProbeFlowServer
        )
        try:
            jobId = await self._async_insertSyncJob(appId=appId)
            manager.holdSyncHandleCalls()
            creation = asyncio.create_task(server.async_createFlowJob(jobId))
            await manager.async_waitForSyncHandleCalls(1)
            await server.async_cancelJob(
                _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
            )
            manager.releaseSyncHandleCalls()
            await asyncio.wait_for(creation, timeout=60)
            self.assertEqual(server.keptAfterSeed, [True])
            self.assertEqual(await self._async_getStatus(jobId), "CANCEL_PENDING")
            self.assertNotIn(jobId, server._syncConnectionIds)
        finally:
            manager.releaseSyncHandleCalls()
            await server.async_close()

    async def test_aSyncJobFailedInsideItsCreationLeavesNoEntry(self) -> None:
        # A stage after the seed fails while creation still holds its lease,
        # so `_async_markJobFailed` takes its lease branch.
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        server = self._buildFlowServer(
            opnet_manager_client=manager,
            executor_control_client=_FailingCreateExecutorControlClient(
                self._executor_control_client
            ),
            serviceClass=_SeedProbeFlowServer,
        )
        try:
            jobId = await self._async_insertSyncJob(appId=appId)
            self.assertEqual(
                await server.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_FAILED
            )
            self.assertEqual(server.keptAfterSeed, [True])
            self.assertEqual(await self._async_getStatus(jobId), "FAILED")
            self.assertNotIn(jobId, server._syncConnectionIds)
        finally:
            await server.async_close()

    async def test_deletingACancelPendingSyncJobLeavesNoEntry(self) -> None:
        # A `CANCEL_PENDING` job's delete tears it down with no terminal
        # status, so the drop after the row is deleted is its only one.
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        jobId = await self._async_startedSyncJob(appId=appId, managerClient=manager)
        server = self._buildFlowServer(opnet_manager_client=manager)
        try:
            await self._async_lookUpIngress(server, appId)
            self.assertIn(jobId, server._syncConnectionIds)
            await server.async_cancelJob(
                _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
            )
            self.assertEqual(await self._async_getStatus(jobId), "CANCEL_PENDING")
            await server.async_deleteJob(
                _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(jobId))),
            )
            async with self.Session() as session:
                remaining = (
                    await session.execute(
                        select(func.count()).select_from(TabFlowJobs).where(TabFlowJobs.id == jobId)
                    )
                ).scalar_one()
            self.assertEqual(remaining, 0)
            self.assertNotIn(jobId, server._syncConnectionIds)
        finally:
            await server.async_close()

    async def test_closeCancelsAnInFlightFetchAndClearsTheCache(self) -> None:
        appId = f"sync-app-{uuid.uuid4().hex[:8]}"
        manager = _SyncHandleCountingOpNetManagerClient(self._opnet_manager_client)
        jobId = await self._async_startedSyncJob(appId=appId, managerClient=manager)
        server = self._buildFlowServer(opnet_manager_client=manager)
        try:
            manager.holdSyncHandleCalls()
            lookup = asyncio.create_task(self._async_lookUpIngress(server, appId))
            await manager.async_waitForSyncHandleCalls(2)
            fetch = server._syncConnectionIds[jobId]
            await asyncio.wait_for(server.async_close(), timeout=30)
            self.assertTrue(fetch.cancelled())
            self.assertEqual(server._syncConnectionIds, {})
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(lookup, timeout=30)
        finally:
            manager.releaseSyncHandleCalls()

    async def test_createFlowJobFailsWhenDagParseFails(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag="not-base64",
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.status,
                        TabFlowJobs.controller_id,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        status, controller_id = row
        self.assertEqual(status, "FAILED")
        self.assertIsNone(controller_id)

        async with self.Session() as session:
            operator_rows = (
                await session.execute(
                    select(TabDagOperators.name).where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        self.assertEqual(operator_rows, [])

    async def test_createFlowJobFailsWhenOperatorNameMissing(self) -> None:
        serialized_dag = self._buildSerializedDag(operator_name="")
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createFlowJobFailsWhenOperatorImageMissing(self) -> None:
        serialized_dag = self._buildSerializedDag(image_url="")
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (status,) = row
        self.assertEqual(status, "FAILED")

    async def test_createFlowJobHandlesExistingOperators(self) -> None:
        serialized_dag = self._buildSerializedDag()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(serialized_dag.encode("ascii")))
        operator_row = self._buildOperatorRow(job_id=job_id, operator=dag.operators[0])
        async with self.Session.begin() as session:
            await session.execute(insert(TabDagOperators).values(**operator_row))

        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            operator_rows = (
                await session.execute(
                    select(TabDagOperators.name).where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        operator_names = {name for (name,) in operator_rows}
        self.assertEqual(operator_names, {"operator-1"})

    async def test_createFlowJobHandlesConcurrentOperatorInsert(self) -> None:
        serialized_dag = self._buildSerializedDag()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )
        original_partition = flow_server_module.sqldb_utils.async_partitionOnIntegrityErrors

        async def _async_partitionWithRace(items, persist_fn, *, reason_fn=None):
            if items and "flow_job_id" in items[0]:
                row = dict(items[0])
                row["info"] = {}
                async with self.Session.begin() as session:
                    await session.execute(insert(TabDagOperators).values(**row))
            return await original_partition(items, persist_fn, reason_fn=reason_fn)

        flow_server_module.sqldb_utils.async_partitionOnIntegrityErrors = _async_partitionWithRace
        try:
            result = await server.async_createFlowJob(job_id)
            self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)
        finally:
            flow_server_module.sqldb_utils.async_partitionOnIntegrityErrors = original_partition

        async with self.Session() as session:
            operator_rows = (
                await session.execute(
                    select(TabDagOperators.name).where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        operator_names = {name for (name,) in operator_rows}
        self.assertEqual(operator_names, {"operator-1"})

    async def test_createDagOperatorsRetriesWhenInsertSerializationFails(self) -> None:
        serialized_dag = self._buildSerializedDag()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        dag = await self._async_loadJobDag(job_id)
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            if (
                getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabDagOperators.__table__
            ):
                return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server._async_createDagOperators(job_id, dag)
        self.assertIsNone(result)
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")

    async def test_createFlowJobReturnsUnknownWhenDagOperatorInsertSerializationFails(self) -> None:
        serialized_dag = self._buildSerializedDag()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            if (
                getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabDagOperators.__table__
            ):
                return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_UNKNOWN)
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")

    async def test_createFlowJobReturnsUnknownWhenDagLinkInsertSerializationFails(self) -> None:
        serialized_dag = self._buildSerializedDagWithLink()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=serialized_dag,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        def _should_raise(statement):
            if (
                getattr(statement, "__visit_name__", "") == "insert"
                and getattr(statement, "table", None) == TabDagLinks.__table__
            ):
                return DBAPIError("stmt", {}, _RetryableSerializationError(), False, False)
            return False

        with self._patchAsyncSessionExecute(_should_raise):
            result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_UNKNOWN)
        self.assertEqual(await self._async_getStatus(job_id), "SUBMITTED")

    async def test_createFlowJobSkipsWhenTooRecent(self) -> None:
        job_id = await self._async_insertJob(status="SUBMITTED", last_action_ts=func.now())
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        async with self.Session() as session:
            before_row = (
                await session.execute(
                    select(TabFlowJobs.last_action_ts).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (before_last_action_ts,) = before_row

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_UNKNOWN)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.status,
                        TabFlowJobs.controller_id,
                        TabFlowJobs.last_action_ts,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        status, controller_id, last_action_ts = row
        self.assertEqual(status, "SUBMITTED")
        self.assertIsNone(controller_id)
        self.assertEqual(last_action_ts, before_last_action_ts)

    async def test_createFlowJobSkipsWhenControllerExists(self) -> None:
        existing_controller = uuid.uuid4()
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            controller_id=existing_controller,
        )
        server = self._buildFlowServer(
            opnet_manager_client=self._opnet_manager_client,
        )

        async with self.Session() as session:
            before_row = (
                await session.execute(
                    select(TabFlowJobs.last_action_ts).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (before_last_action_ts,) = before_row

        result = await server.async_createFlowJob(job_id)
        self.assertEqual(result, flow_server_pb2.JOB_STATUS_CREATED)

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.status,
                        TabFlowJobs.controller_id,
                        TabFlowJobs.last_action_ts,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        status, controller_id, last_action_ts = row
        self.assertEqual(status, "CREATED")
        self.assertEqual(controller_id, existing_controller)
        self.assertNotEqual(last_action_ts, before_last_action_ts)

    async def test_createFlowJobMarksFailedWhenControllerFails(self) -> None:
        job_id = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
        )
        substrateConfig = _buildSubstrateConfig(
            managerTarget=f"unix://{self._substrate_manager_uds_path}",
            nodeTarget=f"unix://{self._substrate_node_uds_path}",
            pendingAckMaxDurationMillis=60_000,
        )
        alt_node_collection = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase="VIRTUAL_MACHINES",
            substrateConfig=substrateConfig,
        )
        alt_link_collection = OpNetLinkCollection(
            cluster_id=self.cluster_id,
            usecase="VIRTUAL_MACHINES",
            substrateConfig=substrateConfig,
        )
        alt_controller_collection = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase="VIRTUAL_MACHINES",
            substrateConfig=substrateConfig,
            node_collection=alt_node_collection,
            link_collection=alt_link_collection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        alt_manager_service = OpNetManagerService(
            controller_collection=alt_controller_collection,
            controller_session_maker=self.Session,
        )
        alt_uds_path = os.path.join(tempfile.gettempdir(), f"opnet-manager-alt-{uuid.uuid4().hex}.sock")
        try:
            os.unlink(alt_uds_path)
        except FileNotFoundError:
            pass
        alt_server = Server([alt_manager_service])
        await NetTarget.parseTarget(alt_uds_path).withUdsMode(0o666).async_bindGrpclibServer(
            alt_server
        )
        alt_channel = Channel(path=alt_uds_path)
        failing_client = opnet_controller_grpc.OpNetManagerServiceStub(alt_channel)

        server = self._buildFlowServer(
            opnet_manager_client=failing_client,
        )

        async with self.Session() as session:
            before_row = (
                await session.execute(
                    select(TabFlowJobs.last_action_ts).where(TabFlowJobs.id == job_id)
                )
            ).one()
        (before_last_action_ts,) = before_row

        try:
            result = await server.async_createFlowJob(job_id)
            self.assertEqual(result, flow_server_pb2.JOB_STATUS_FAILED)
        finally:
            alt_channel.close()
            alt_server.close()
            await alt_server.wait_closed()
            if os.path.exists(alt_uds_path):
                try:
                    os.unlink(alt_uds_path)
                except Exception:
                    pass
            await alt_controller_collection.async_close()

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.status,
                        TabFlowJobs.controller_id,
                        TabFlowJobs.last_action_ts,
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()
        status, controller_id, last_action_ts = row
        self.assertEqual(status, "FAILED")
        self.assertIsNone(controller_id)
        self.assertNotEqual(last_action_ts, before_last_action_ts)

    # ---------------------------------------------------------------- Kubernetes
    # The Kubernetes launch path. Every test here drives StartJob end to end
    # against the in-memory flow database -- PostgreSQL, the flow schema's
    # dialect -- a real OpNet manager, a real config service,
    # and an Executor Control client that can answer capability queries and
    # return spec conflicts, pending states, and terminal failures.

    async def _async_startKubernetesConfigService(
        self,
        *,
        snapshot=None,
        udsPath: str = "",
    ) -> str:
        """Serve a real ClusterConfigService over UDS for one test."""
        udsPath = udsPath or self._newConfigServicePath()
        server = await self._async_serveKubernetesConfigService(
            snapshot=snapshot, udsPath=udsPath
        )
        self.addAsyncCleanup(self._async_stopConfigService, server, udsPath)
        return f"unix://{udsPath}"

    def _newConfigServicePath(self) -> str:
        return os.path.join(
            tempfile.gettempdir(), f"flow-server-config-{uuid.uuid4().hex}.sock"
        )

    async def _async_serveKubernetesConfigService(
        self,
        *,
        snapshot,
        udsPath: str,
    ) -> Server:
        """Bind a real ClusterConfigService at `udsPath`; the caller stops it."""
        if snapshot is None:
            snapshot = _buildKubernetesConfigSnapshot()
        try:
            os.unlink(udsPath)
        except FileNotFoundError:
            pass
        server = Server([ClusterConfigService(snapshot=snapshot)])
        await NetTarget.parseTarget(udsPath).withUdsMode(0o666).async_bindGrpclibServer(
            server
        )
        return server

    async def _async_stopConfigService(self, server, udsPath: str) -> None:
        server.close()
        await server.wait_closed()
        if os.path.exists(udsPath):
            try:
                os.unlink(udsPath)
            except Exception:
                pass

    async def _async_createdKubernetesJob(
        self,
        *,
        maxLaunchAttempts: int = 3,
    ) -> uuid.UUID:
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": maxLaunchAttempts},
        )
        server = self._buildFlowServer(enableCreateLoop=False)
        createStatus = await server.async_createFlowJob(jobId)
        self.assertEqual(createStatus, flow_server_pb2.JOB_STATUS_CREATED)
        return jobId

    def _stubNodeStatusesWithoutHeartbeat(self, *, server: FlowServerService) -> None:
        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(
                list(request.node_ids),
                has_heartbeat=False,
                default_status=opnet_types_pb2.NOT_STARTED,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

    async def test_startJobSendsATypedWorkloadForEveryInstance(self) -> None:
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        response = await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")
        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            # Presence-tracked, not merely non-empty: an unset workload is what
            # the executor rejects with INVALID_ARGUMENT rather than launching an
            # empty Pod, so "a workload was set" is the claim that matters.
            self.assertTrue(request.HasField("workload"))
            self.assertTrue(request.workload.operator_container.image)
            self.assertTrue(request.workload.sidecar_container.image)
            # The node's bind token is the one the real OpNet manager serves
            # for that node: this StartJob did not create the nodes, so the
            # launch fetched it with GetNodeBindToken.
            served = await self._opnet_manager_client.GetNodeBindToken(
                opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
                    cluster_id=str(self.cluster_id),
                    usecase="OPERATORS",
                    node_id=request.workload.runtime_identity.instance_id,
                )
            )
            self.assertTrue(served.node_bind_token)
            self.assertEqual(request.workload.node_bind_token, served.node_bind_token)
        metrics = server.getKubernetesLaunchMetrics()
        self.assertEqual(metrics.workloadLaunches, len(launchClient.launchRequests))

    def assertNamespaceQualifiedOpNetTarget(
        self,
        target: str,
        *,
        serviceHost: str,
        servicePort: int,
    ) -> None:
        """The target must name the Service *and* the control namespace.

        A property rather than equality with the qualified literal: equality
        would pass just as happily on the bare form if someone reverted the
        qualification and updated the literal, which is the regression this
        guards. The bare form is what the first Minikube smoke test shipped, and
        it NXDOMAINed from the operator namespace.
        """
        parsed = NetTarget.parseTarget(target)
        self.assertEqual(parsed.getPort(), servicePort)
        host = parsed.getHost()
        self.assertNotEqual(
            host,
            serviceHost,
            msg=f"{target} carries a bare Service name, which does not resolve "
            f"from {_KUBERNETES_OPERATOR_NAMESPACE}",
        )
        labels = host.split(".")
        self.assertEqual(labels[0], serviceHost, msg=target)
        # The control namespace, not the operator namespace the Pod runs in.
        self.assertEqual(labels[1], _KUBERNETES_CONTROL_NAMESPACE, msg=target)
        self.assertNotIn(_KUBERNETES_OPERATOR_NAMESPACE, labels, msg=target)

    async def test_startJobKubernetesWorkloadResolvesInClusterOpNetTargets(self) -> None:
        # Flow Server is configured exactly as the local provider configures it:
        # NodePorts on the node IP. The workload must still carry in-cluster
        # Service DNS, namespace-qualified, or the sidecar cannot even resolve
        # the name and every Pod crash-loops on Connect.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(runtimeClass="gvisor"),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            opnetControllerTarget="tcp://192.168.49.2:30052",
            sidecarBraftSubstrateTarget="tcp://192.168.49.2:30062",
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            workload = request.workload
            self.assertNamespaceQualifiedOpNetTarget(
                workload.opnet_targets.opnet_controller_target,
                serviceHost="opnet-server",
                servicePort=50052,
            )
            self.assertNamespaceQualifiedOpNetTarget(
                workload.opnet_targets.node_control_target,
                serviceHost="opnet-substrate-node",
                servicePort=50062,
            )
            self.assertNamespaceQualifiedOpNetTarget(
                workload.opnet_targets.data_plane_target,
                serviceHost="opnet-substrate-node",
                servicePort=50062,
            )
            self.assertEqual(
                workload.opnet_targets.sidecar_bind_target,
                "unix:///var/run/lumeflow/opnet/sidecar.sock",
            )
            sidecarArgv = " ".join(workload.sidecar_container.argv)
            self.assertNotIn("192.168.49.2", sidecarArgv)
            self.assertNotIn("30052", sidecarArgv)
            self.assertNotIn("30062", sidecarArgv)
            # The argv the kubelet would exec, checked for the bare form by name.
            self.assertNotIn("=tcp://opnet-server:50052", sidecarArgv)
            self.assertNotIn("=tcp://opnet-substrate-node:50062", sidecarArgv)
            self.assertIn(
                f"=tcp://opnet-server.{_KUBERNETES_CONTROL_NAMESPACE}:50052",
                sidecarArgv,
            )
            self.assertEqual(workload.kubernetes_placement.runtime_class, "gvisor")
            self.assertEqual(workload.job_id, str(jobId))
            self.assertEqual(workload.executor_id, request.executor_id)

    async def test_startJobPlacesEveryJobByTheOperatorClass(self) -> None:
        """A job is launched onto the operator class, never onto a pool.

        A job names no pool of its own and the pool placement is retired
        (cluster shapes design section 9): every operator Pod is placed by the
        operator class. Read off the LaunchRequest the executor really received,
        because the selector and the toleration are what decide where the Pod
        lands.
        """
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            identity = request.workload.kubernetes_placement.scheduling_identity
            self.assertEqual(
                dict(identity.node_selector), {"lumesof.dev/workload": "operator"}
            )
            self.assertEqual(
                (
                    identity.toleration.key,
                    identity.toleration.value,
                    identity.toleration.effect,
                ),
                ("lumesof.dev/workload", "operator", "NoSchedule"),
            )

    async def test_startJobKubernetesWorkloadUsesClusterControlledSidecarSettings(
        self,
    ) -> None:
        jobId = await self._async_createdKubernetesJob()
        sidecarImage = "registry.example/braft-opnet-sidecar@sha256:" + "c" * 64
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(sidecarImage=sidecarImage),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        for request in launchClient.launchRequests:
            workload = request.workload
            self.assertEqual(workload.sidecar_container.image, sidecarImage)
            self.assertEqual(workload.kubernetes_placement.operator_resources.cpu_request, "500m")
            self.assertEqual(workload.kubernetes_placement.operator_resources.memory_limit, "4Gi")
            self.assertEqual(
                list(workload.operator_container.argv),
                ["--sidecar-uri=unix:///var/run/lumeflow/opnet/sidecar.sock"],
            )

    async def test_startJobKubernetesFailsWhenSidecarImageIsNotConfigured(self) -> None:
        jobId = await self._async_createdKubernetesJob()
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        # No config service and no settings handed in: how a cluster that never
        # exported the settings looks from here. `launchSettings=None` is
        # explicit rather than defaulted, because the whole point of this case is
        # that nothing supplies them.
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            launchSettings=None,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn(
            flow_kubernetes_launch.SIDECAR_IMAGE_CONFIG_KEY,
            caught.exception.message or "",
        )
        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        # The job failed before any instance was launched.
        self.assertEqual(launchClient.launchRequests, [])

    async def test_startJobKubernetesSidecarCarriesNoOtlpEndpoint(self) -> None:
        # Two tests used to live here: one asserting the bare collector Service
        # name reached the sidecar namespace-qualified, one asserting an
        # internal load-balancer address passed through untouched. Both existed
        # because the sidecar exported its logs over OTLP. It does not any more
        # -- it writes JSON to stderr and the node's log agent collects it --
        # so the launched container must carry no endpoint at all, under either
        # spelling of the variable. Asserted through a real StartJob rather than
        # against buildSidecarEnv directly: what ships is the env on the launch
        # request, and only this path proves nothing puts it back further down.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            sidecarEnv = dict(request.workload.sidecar_container.env)
            self.assertNotIn("LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT", sidecarEnv)
            self.assertNotIn("OTEL_EXPORTER_OTLP_ENDPOINT", sidecarEnv)
            # The identity the sidecar's own JSON sink stamps on every line is
            # still supplied; losing it with the exporter would make the
            # sidecar's Cloud Logging entries anonymous.
            self.assertTrue(
                sidecarEnv["LUMESOF_OTEL_SERVICE_NAME"].startswith(
                    "braft-opnet-sidecar"
                ),
                msg=str(sidecarEnv),
            )

    async def test_startJobKubernetesSidecarVlogFlagIsOffUnlessTheClusterSetsIt(
        self,
    ) -> None:
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            argv = list(request.workload.sidecar_container.argv)
            self.assertEqual(
                [argument for argument in argv if argument.startswith("-v")],
                [],
                msg=str(argv),
            )

    async def test_startJobKubernetesSidecarVlogFlagComesFromClusterConfig(
        self,
    ) -> None:
        # The only test that exercises the whole path for this key: a real
        # `GetConfig` round trip for `executor.kubernetes.sidecar_vlog_level`,
        # through the settings reader, into the sidecar argv.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(sidecarVlogLevel="2"),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            argv = list(request.workload.sidecar_container.argv)
            self.assertIn("-v=2", argv, msg=str(argv))

    async def test_startJobKubernetesSidecarReconnectDeadlineComesFromClusterConfig(
        self,
    ) -> None:
        # The whole Flow Server path for the shape's reconnect attempt deadline:
        # a real `GetConfig` round trip, the settings reader, StartJob, and the
        # sidecar argv each Launch carries.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(sidecarReconnectAttemptDeadlineMs="2000"),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            argv = list(request.workload.sidecar_container.argv)
            self.assertIn(
                "--opnet_substrate_stream_reconnect_attempt_deadline_ms=2000", argv, msg=str(argv)
            )

    async def test_startJobKubernetesProviderPlacementComesFromClusterConfig(
        self,
    ) -> None:
        # The whole Flow Server path for the two provider placement keys: a real
        # `GetConfig` round trip, the settings reader, StartJob, and the workload
        # each Launch carries. GKE's and kubeconfig's values: the operator class
        # and the identity anti-affinity.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(
                operatorNodeClass="operator",
                identityAntiAffinity="true",
            ),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            placement = request.workload.kubernetes_placement
            identity = placement.scheduling_identity
            self.assertEqual(
                dict(identity.node_selector), {"lumesof.dev/workload": "operator"}
            )
            self.assertEqual(
                (
                    identity.toleration.key,
                    identity.toleration.value,
                    identity.toleration.effect,
                ),
                ("lumesof.dev/workload", "operator", "NoSchedule"),
            )
            self.assertTrue(placement.require_identity_anti_affinity)

    async def test_startJobKubernetesLocalPlacementIsTheClassWithoutAntiAffinity(
        self,
    ) -> None:
        # The local provider's export: the operator class and anti-affinity off.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(identityAntiAffinity="false"),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            placement = request.workload.kubernetes_placement
            self.assertEqual(
                dict(placement.scheduling_identity.node_selector),
                {"lumesof.dev/workload": "operator"},
            )
            self.assertFalse(placement.require_identity_anti_affinity)

    async def test_startJobKubernetesAbsentOperatorNodeClassIsRetryable(self) -> None:
        # Every provider exports `executor.kubernetes.operator_node_class`, so an
        # absent one is a snapshot from before the key arrived: UNAVAILABLE, the
        # job left startable, nothing launched.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(operatorNodeClass=""),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertIn(
            "executor.kubernetes.operator_node_class", caught.exception.message or ""
        )
        self.assertNotEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertEqual(launchClient.launchRequests, [])

    async def test_startJobKubernetesFailsOnAnUnknownOperatorNodeClass(self) -> None:
        # A class no node carries is permanent: FAILED_PRECONDITION naming the
        # key, the job failed, nothing launched.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(operatorNodeClass="pool"),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn(
            "executor.kubernetes.operator_node_class", caught.exception.message or ""
        )
        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertEqual(launchClient.launchRequests, [])

    async def test_startJobKubernetesIdentityAntiAffinityAbsenceIsRetryableAndNotCached(
        self,
    ) -> None:
        # Every provider exports `executor.kubernetes.identity_anti_affinity`, so
        # its absence is a snapshot from before the key existed, not "off":
        # UNAVAILABLE like the control namespace, the job left startable, and
        # nothing cached -- the same Flow Server launches once the key arrives.
        jobId = await self._async_createdKubernetesJob()
        udsPath = self._newConfigServicePath()
        staleConfig = await self._async_serveKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(
                operatorNodeClass="operator", identityAntiAffinity=""
            ),
            udsPath=udsPath,
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=f"unix://{udsPath}",
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertIn(
            "executor.kubernetes.identity_anti_affinity",
            caught.exception.message or "",
        )
        self.assertNotEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertEqual(launchClient.launchRequests, [])

        # The export arrives: the config service now serves the key.
        await self._async_stopConfigService(staleConfig, udsPath)
        await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(
                operatorNodeClass="operator", identityAntiAffinity="true"
            ),
            udsPath=udsPath,
        )
        # The refused attempt holds the job's start claim; a real retry comes
        # after its lease (180 s here) lapses. The same Flow Server instance
        # retries, so a cached "off" from the first read would show up as a
        # workload without the term.
        async with self.Session.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == jobId)
                .values(job_starter_ts=func.now() - text("INTERVAL '300 seconds'"))
            )

        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(launchClient.launchRequests)
        for request in launchClient.launchRequests:
            self.assertTrue(
                request.workload.kubernetes_placement.require_identity_anti_affinity
            )

    async def test_startJobKubernetesFailsWhenSidecarVlogLevelIsMalformed(self) -> None:
        # An authored value, so a malformed one is permanent: FAILED_PRECONDITION
        # naming the key rather than UNAVAILABLE, and no launch.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(sidecarVlogLevel="loud"),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn(
            flow_kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
            caught.exception.message or "",
        )
        self.assertEqual(launchClient.launchRequests, [])

    async def test_startJobKubernetesControlNamespaceAbsenceIsRetryable(self) -> None:
        # The cluster is fully configured except for `cluster.control_namespace`,
        # which the cluster manifest builder exports unconditionally rather than
        # an operator authoring it. Its absence therefore means the export has
        # not arrived, not that the cluster is misconfigured -- so UNAVAILABLE
        # and a job that stays startable, never FAILED_PRECONDITION.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(controlNamespace=""),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertIn(
            flow_kubernetes_launch.CONTROL_NAMESPACE_CONFIG_KEY,
            caught.exception.message or "",
        )
        # Retryable means the job is left startable and nothing was launched
        # against a name that cannot resolve.
        self.assertNotEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertEqual(launchClient.launchRequests, [])

    async def test_startJobKubernetesFailsWhenOperatorResourcesAreNotConfigured(
        self,
    ) -> None:
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService(
            snapshot=_buildKubernetesConfigSnapshot(operatorResources=False),
        )
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn(
            flow_kubernetes_launch.OPERATOR_CPU_REQUEST_CONFIG_KEY,
            caught.exception.message or "",
        )
        self.assertEqual(launchClient.launchRequests, [])

    async def test_startJobKubernetesLostLaunchResponseIsRetriedOnTheSameName(
        self,
    ) -> None:
        # A lost response is the one retryable backend cause. Retrying is safe
        # because names are deterministic, so the second attempt must carry a
        # byte-identical workload -- a different one would address, or try to
        # create, a different object.
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=1)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            lostLaunchResponses=1,
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        response = await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")
        requestsByExecutor = defaultdict(list)
        for request in launchClient.launchRequests:
            requestsByExecutor[request.executor_id].append(request)
        retried = [
            requests for requests in requestsByExecutor.values() if len(requests) > 1
        ]
        self.assertEqual(len(retried), 1)
        first, second = retried[0][0], retried[0][1]
        self.assertEqual(
            first.workload.SerializeToString(deterministic=True),
            second.workload.SerializeToString(deterministic=True),
        )
        self.assertEqual(
            server.getKubernetesLaunchMetrics().lostResponsesRetried, 1
        )

    async def test_startJobKubernetesSingleNonZeroRestartDoesNotFailTheJob(
        self,
    ) -> None:
        # The blocker this test exists for: the status mapper populates
        # `last_termination` on every restart, so a sidecar that crashed once
        # with a non-zero exit and was restarted by the kubelet carries a
        # non-zero exit code while its phase is still Running. That is the
        # single restart the design expects the operator to reconnect through --
        # "killing the sidecar causes a restart and operator reconnection" is a
        # stack completion metric -- so it must not be a terminal failure.
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=1)
        configTarget = await self._async_startKubernetesConfigService()
        restartedStatus = _buildKubernetesWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            phase="Running",
            reason="ContainersNotReady",
            sidecarRestarts=1,
            terminationExitCode=1,
        )
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[restartedStatus],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        # It times out waiting for the heartbeat, which is the correct outcome
        # for a workload that is alive but has not reported in -- not a terminal
        # container failure and not a restart loop.
        self.assertEqual(caught.exception.status, Status.DEADLINE_EXCEEDED)
        message = caught.exception.message or ""
        self.assertNotIn(
            flow_kubernetes_launch.REASON_TERMINAL_CONTAINER_FAILURE, message
        )
        self.assertNotIn(flow_kubernetes_launch.REASON_RESTART_LOOP, message)
        metrics = server.getKubernetesLaunchMetrics()
        self.assertEqual(metrics.terminalContainerFailures, 0)
        self.assertEqual(metrics.restartLoopsReported, 0)
        self.assertEqual(metrics.lastObservedSidecarRestarts, 1)
        self.assertGreater(metrics.notReadyObservations, 0)

    async def test_startJobKubernetesCrashLoopIsReportedAsARestartLoop(self) -> None:
        # The other half of the same defect: a real CrashLoopBackOff has non-zero
        # exits *and* a climbing restart count. It must reach the restart-loop
        # branch rather than being swallowed by the termination check, or
        # `restartLoopsReported` is dead for the only case that produces it.
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=3)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                    phase="Running",
                    reason="CrashLoopBackOff",
                    sidecarRestarts=5,
                    terminationExitCode=1,
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertIn(
            flow_kubernetes_launch.REASON_RESTART_LOOP,
            caught.exception.message or "",
        )
        metrics = server.getKubernetesLaunchMetrics()
        self.assertGreaterEqual(metrics.restartLoopsReported, 1)
        self.assertEqual(metrics.lastObservedSidecarRestarts, 5)
        launchesPerInstance = defaultdict(int)
        for request in launchClient.launchRequests:
            launchesPerInstance[request.executor_id] += 1
        for executorId, count in launchesPerInstance.items():
            self.assertEqual(count, 1, msg=f"executor {executorId} was relaunched")

    async def test_startJobKubernetesConfigServiceOutageIsRetryableNotFatal(
        self,
    ) -> None:
        # A config-service blip must not permanently fail the job. Swallowing it
        # would yield an empty sidecar image, which is indistinguishable from
        # "never configured" and lands as a non-retryable FAILED_PRECONDITION.
        jobId = await self._async_createdKubernetesJob()
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        # A config target pointing at a socket with nothing behind it: the
        # channel builds, the RPC fails, and the failure is not NOT_FOUND.
        deadTarget = f"unix:///{tempfile.gettempdir()}/flow-server-config-absent-{uuid.uuid4().hex}.sock"
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=deadTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        # Still startable: the job was not marked failed, because an unreachable
        # config service says nothing about whether the cluster is configured.
        self.assertNotEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertEqual(launchClient.launchRequests, [])

    async def test_teardownCountsAnIncompleteKubernetesDestroy(self) -> None:
        # PR 6's incomplete-teardown path does not raise: it returns
        # DESTROY_STATUS_FAILED. Treating that as success would mark the job torn
        # down with a Deployment possibly still running and a node still held.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            destroyStatus=executor_control_service_pb2.DESTROY_STATUS_FAILED,
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)
        await self._async_callStartJob(server=server, jobId=jobId)

        await server.async_cancelJob(
            _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
        )
        await server._async_finalizeCancelledJob(jobId)

        self.assertTrue(launchClient.destroyedExecutorIds)
        self.assertEqual(
            server.getKubernetesLaunchMetrics().destroyIncomplete,
            len(set(launchClient.destroyedExecutorIds)),
        )

    async def test_teardownCountsAKubernetesDestroyTimeout(self) -> None:
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            destroyError=GRPCError(Status.DEADLINE_EXCEEDED, "teardown wait expired"),
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobCleanupMaxAttempts=1,
        )
        self._stubNodeStatusesRunning(server=server)
        await self._async_callStartJob(server=server, jobId=jobId)

        await server.async_cancelJob(
            _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
        )
        await server._async_finalizeCancelledJob(jobId)

        self.assertGreaterEqual(
            server.getKubernetesLaunchMetrics().destroyTimeouts, 1
        )

    async def test_teardownDoesNotCountAnAlreadyAbsentExecutorAsAFailure(
        self,
    ) -> None:
        # NOT_FOUND is also what a benign second teardown of an
        # already-destroyed executor returns, so it must not be counted as a
        # timeout or as an incomplete destroy.
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            destroyError=GRPCError(Status.NOT_FOUND, "executor_id is not registered."),
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)
        await self._async_callStartJob(server=server, jobId=jobId)

        await server.async_cancelJob(
            _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
        )
        await server._async_finalizeCancelledJob(jobId)

        metrics = server.getKubernetesLaunchMetrics()
        self.assertEqual(metrics.destroyTimeouts, 0)
        self.assertEqual(metrics.destroyIncomplete, 0)

    async def test_startJobKubernetesRefusedLaunchIsNotRetried(self) -> None:
        # A canonical-spec conflict, or a refusal to recreate a deleted
        # Deployment, comes back as LAUNCH_STATUS_FAILED and is terminal by
        # design. Retrying would re-submit a spec the backend has already
        # refused, burning every remaining attempt.
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=3)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            launchStatus=executor_control_service_pb2.LAUNCH_STATUS_FAILED,
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)

        with self.assertRaises(GRPCError):
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        launchesPerInstance = defaultdict(int)
        for request in launchClient.launchRequests:
            launchesPerInstance[request.executor_id] += 1
        for executorId, count in launchesPerInstance.items():
            self.assertEqual(count, 1, msg=f"executor {executorId} was relaunched")
        self.assertGreaterEqual(server.getKubernetesLaunchMetrics().specConflicts, 1)

    async def test_startJobKubernetesImagePullFailureFailsWithoutRetrying(self) -> None:
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=3)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                    phase="Pending",
                    reason="ImagePullBackOff",
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn(
            flow_kubernetes_launch.REASON_IMAGE_PULL_FAILURE,
            caught.exception.message or "",
        )
        launchesPerInstance = defaultdict(int)
        for request in launchClient.launchRequests:
            launchesPerInstance[request.executor_id] += 1
        for executorId, count in launchesPerInstance.items():
            self.assertEqual(count, 1, msg=f"executor {executorId} was relaunched")
        self.assertGreaterEqual(
            server.getKubernetesLaunchMetrics().imagePullFailures, 1
        )

    async def test_startJobImagePullFailureIsBoundedEvenWithASidecarHeartbeat(
        self,
    ) -> None:
        """The bound must not depend on the operator having no heartbeat.

        On the local operator backend the sidecar is a separate subprocess
        started before the image is pulled, so it registers and heartbeats
        `NOT_STARTED` and is then torn down when the pull fails. A readiness loop
        that only consults workload state while the heartbeat is *absent* never
        classifies that failure at all: the job waits out the full readiness
        deadline with `ErrImagePull` sitting unread in the executor status.
        Reproduced here as a node that reports a heartbeat and `NOT_STARTED`
        while the executor reports the pull failure.
        """
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=3)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                    phase="Pending",
                    reason="ErrImagePull",
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )

        async def _async_getNodeStatuses(request):
            # A heartbeat exists -- the sidecar sent one before it was torn down
            # -- and the operator has not started, which is exactly the shape the
            # local backend produces on a failed pull.
            return _buildNodeStatusResponse(
                list(request.node_ids),
                has_heartbeat=True,
                default_status=opnet_types_pb2.NOT_STARTED,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn(
            flow_kubernetes_launch.REASON_IMAGE_PULL_FAILURE,
            caught.exception.message or "",
        )
        self.assertGreaterEqual(
            server.getKubernetesLaunchMetrics().imagePullFailures, 1
        )

    async def test_startJobRestartLoopWithAHeartbeatStillProceeds(self) -> None:
        """The boundary of the narrowing above, pinned rather than implied.

        Consulting workload state on every not-yet-ready poll must not also start
        acting on the restart-loop arm once a heartbeat exists. A Kubernetes
        operator whose container restarted past the threshold but has recovered
        and is heartbeating while it finishes initialising has always proceeded
        to readiness and succeeded; failing it with `RESTART_LOOP` would be a
        regression on the path this change is not meant to touch. The
        restart-loop arm still fires with no heartbeat --
        `test_startJobKubernetesRestartLoopIsReportedNotRetried` covers that.
        """
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=3)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
                    phase="Running",
                    sidecarRestarts=7,
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )

        pollsByNode: dict[str, int] = defaultdict(int)

        async def _async_getNodeStatuses(request):
            # Heartbeating throughout, still initialising for the first few
            # polls, then live. The restart count stays over the threshold the
            # whole time.
            statusByNode = {}
            for nodeId in request.node_ids:
                pollsByNode[nodeId] += 1
                statusByNode[nodeId] = (
                    opnet_types_pb2.RUNNING
                    if pollsByNode[nodeId] > 3
                    else opnet_types_pb2.NOT_STARTED
                )
            return _buildNodeStatusResponse(
                list(request.node_ids),
                has_heartbeat=True,
                status_by_node=statusByNode,
            )

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

        response = await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")
        # The not-ready polls really did happen, so the restart-loop arm really
        # was reachable and really was not taken.
        self.assertTrue(
            any(count > 3 for count in pollsByNode.values()),
            msg=f"no operator was polled while not ready: {dict(pollsByNode)}",
        )
        self.assertEqual(server.getKubernetesLaunchMetrics().restartLoopsReported, 0)

    async def test_startJobKubernetesRestartLoopIsReportedNotRetried(self) -> None:
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=3)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
                    phase="Running",
                    sidecarRestarts=7,
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertIn(
            flow_kubernetes_launch.REASON_RESTART_LOOP,
            caught.exception.message or "",
        )
        metrics = server.getKubernetesLaunchMetrics()
        self.assertGreaterEqual(metrics.restartLoopsReported, 1)
        self.assertEqual(metrics.lastObservedSidecarRestarts, 7)

    async def test_startJobKubernetesTerminalContainerFailureIsNotRetried(self) -> None:
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=3)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                    phase="Failed",
                    reason="Error",
                    terminationExitCode=137,
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertIn(
            flow_kubernetes_launch.REASON_TERMINAL_CONTAINER_FAILURE,
            caught.exception.message or "",
        )
        launchesPerInstance = defaultdict(int)
        for request in launchClient.launchRequests:
            launchesPerInstance[request.executor_id] += 1
        for executorId, count in launchesPerInstance.items():
            self.assertEqual(count, 1, msg=f"executor {executorId} was relaunched")
        self.assertGreaterEqual(
            server.getKubernetesLaunchMetrics().terminalContainerFailures, 1
        )

    async def test_startJobKubernetesSchedulingPendingKeepsWaiting(self) -> None:
        # A Pod pending on scheduling is a normal reportable state: it must keep
        # waiting until the readiness deadline, never fail fast.
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=1)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                    phase="Pending",
                    reason="Unschedulable",
                    schedulingReason="0/2 nodes are available",
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.DEADLINE_EXCEEDED)
        self.assertNotIn(
            flow_kubernetes_launch.REASON_IMAGE_PULL_FAILURE,
            caught.exception.message or "",
        )
        metrics = server.getKubernetesLaunchMetrics()
        self.assertGreater(metrics.schedulingPendingObservations, 1)
        self.assertEqual(metrics.terminalContainerFailures, 0)
        # Pending on scheduling, not running-but-not-ready: the design requires
        # the two to be distinguishable and this Pod never reached Running.
        self.assertEqual(metrics.notReadyObservations, 0)

    async def test_startJobKubernetesReadinessStillRequiresTheOpNetHeartbeat(self) -> None:
        # Deployment readiness is not Flow readiness. A workload reporting
        # Running with zero restarts and no failure must not be accepted as a
        # ready operator while the OpNet heartbeat is absent.
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=1)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
                    phase="Running",
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=1.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.DEADLINE_EXCEEDED)
        self.assertNotEqual(await self._async_getStatus(jobId), "STARTED")

    async def test_cancelJobDestroysKubernetesExecutors(self) -> None:
        jobId = await self._async_createdKubernetesJob()
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(self._executor_control_client)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
        )
        self._stubNodeStatusesRunning(server=server)
        await self._async_callStartJob(server=server, jobId=jobId)
        launchedExecutorIds = {
            request.executor_id for request in launchClient.launchRequests
        }

        await server.async_cancelJob(
            _UnaryStream(flow_server_pb2.CancelJobRequest(job_id=str(jobId))),
        )
        # The teardown itself runs on the create loop's CANCEL_PENDING branch;
        # this is the function that branch calls.
        await server._async_finalizeCancelledJob(jobId)

        self.assertEqual(set(launchClient.destroyedExecutorIds), launchedExecutorIds)

    async def test_startJobFailureWithDebugPreservesKubernetesResources(self) -> None:
        # An automatic startup failure with debug enabled preserves the operator
        # and OpNet resources: no Destroy is issued, the job is still FAILED, and
        # the preservation is counted rather than only logged.
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=1)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                    phase="Failed",
                    reason="Error",
                    terminationExitCode=1,
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError):
            await self._async_callStartJob(
                server=server,
                jobId=jobId,
                enableDebug=True,
            )

        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertEqual(launchClient.destroyedExecutorIds, [])
        metrics = server.getKubernetesLaunchMetrics()
        self.assertEqual(metrics.debugPreservedJobs, 1)
        self.assertGreater(metrics.debugPreservedExecutors, 0)

        # An explicit DeleteJob still removes them: debug mode is not a
        # protection against a deliberate request.
        launchedExecutorIds = {
            request.executor_id for request in launchClient.launchRequests
        }
        await server.async_deleteJob(
            _UnaryStream(flow_server_pb2.DeleteJobRequest(job_id=str(jobId))),
        )
        self.assertEqual(set(launchClient.destroyedExecutorIds), launchedExecutorIds)

    async def test_startJobFailureWithoutDebugDestroysKubernetesResources(self) -> None:
        jobId = await self._async_createdKubernetesJob(maxLaunchAttempts=1)
        configTarget = await self._async_startKubernetesConfigService()
        launchClient = _KubernetesExecutorControlClient(
            self._executor_control_client,
            statusResponses=[
                _buildKubernetesWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                    phase="Failed",
                    reason="Error",
                    terminationExitCode=1,
                )
            ],
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            executor_control_client=launchClient,
            configServiceTarget=configTarget,
            startJobOperatorReadyTimeoutSeconds=30.0,
            startJobOperatorReadyPollIntervalSeconds=0.05,
        )
        self._stubNodeStatusesWithoutHeartbeat(server=server)

        with self.assertRaises(GRPCError):
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertTrue(launchClient.destroyedExecutorIds)
        self.assertEqual(server.getKubernetesLaunchMetrics().debugPreservedJobs, 0)


if __name__ == "__main__":
    unittest.main()
