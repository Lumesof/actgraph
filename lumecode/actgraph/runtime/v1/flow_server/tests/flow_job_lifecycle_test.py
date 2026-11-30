import asyncio
import base64
import glob
import logging
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
import argparse
from unittest.mock import AsyncMock
from typing import Any, Callable, Dict, Sequence

import grpc
from google.protobuf import any_pb2
from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.server import Server
from opentelemetry.proto.collector.logs.v1 import logs_service_pb2, logs_service_pb2_grpc
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.flow.db_orm_models import (
    TabControllers,
    TabClusters,
    TabDagLinks,
    TabDagOperators,
    TabExecutors,
    TabFlowJobs,
    TabHeartbeatResponseOverrides,
    TabNodeHeartbeats,
    TabNodes,
    TabOperatorInstances,
)
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.executor import executor_control_service_grpc
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.operator.tests import (
    even_odd_operator_pb2,
    even_odd_status_collector_grpc,
    even_odd_status_collector_pb2,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_grpc, flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_grpc, opnet_controller_pb2, opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate import OpNetLinkCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import OpNetNodeCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import (
    OpNetControllerService,
    OpNetManagerService,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import (
    AsyncGeneratorAndVerifier,
    BasePublisher,
    FlowServerFactoryContext,
    StandaloneGraphRunContext,
    StandaloneGraphTestDriver,
    SyncGeneratorAndVerifier,
)
from lumecode.actgraph.runtime.v1.test_utils.test_registry import (
    loadImageForThisRun,
    removeRunImages,
    resolveTestRegistryEndpoint,
    startTestRegistry,
    waitForTestRegistryReady,
)
from python.runfiles import Runfiles

_TEST_CI: InmemoryDevClusterFlowDb | None = None
logger = logging.getLogger(__name__)
_TEST_PENDING_ACK_MAX_DURATION_MILLIS = 10_000
# An image load or push moves hundreds of MiB through the Docker daemon; a loaded
# CI host takes minutes (CLAUDE.md: image transfers get 600 s).
_IMAGE_TRANSFER_TIMEOUT_SECONDS = 600.0
# Each operator loader's image repository. The test loads every image under a tag
# unique to the run (`loadImageForThisRun`), never the loader's fixed `:latest`,
# which the CI slots sharing one Docker daemon would move and remove under each
# other.
_IMAGE_REPOSITORY_BY_LOADER = {
    "even_odd_sync_sorter_operator_test_load": "localhost/lumeflow-even-odd-sync-sorter",
    "even_odd_sync_verifier_operator_test_load": "localhost/lumeflow-even-odd-sync-verifier",
    "even_odd_async_sorter_operator_test_load": "localhost/lumeflow-even-odd-async-sorter",
    "even_odd_async_evaluator_operator_test_load": "localhost/lumeflow-even-odd-async-evaluator",
}


def _buildNodeStatusResponse(
    node_ids: list[str],
    *,
    default_status: int = opnet_types_pb2.RUNNING,
    status_by_node: dict[str, int] | None = None,
    has_heartbeat: bool = True,
) -> opnet_controller_pb2.OpNetGetNodeStatusesResponse:
    response = opnet_controller_pb2.OpNetGetNodeStatusesResponse()
    resolved_status_by_node = status_by_node or {}
    for node_id in node_ids:
        response.entries.add(
            node_id=node_id,
            status=resolved_status_by_node.get(node_id, default_status),
            has_heartbeat=has_heartbeat,
        )
    return response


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
    startTs = time.time()
    logging.info("flow_job_lifecycle_test: starting in-memory Flow DB")
    _TEST_CI = InmemoryDevClusterFlowDb()
    logging.info(
        "flow_job_lifecycle_test: in-memory Flow DB ready (%.2fs)",
        time.time() - startTs,
    )


def tearDownModule() -> None:
    global _TEST_CI
    try:
        if _TEST_CI is not None:
            _TEST_CI.tearDown()
    finally:
        _TEST_CI = None


def _findFreeTcpPort() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _buildUnixTarget(socketPath: str) -> str:
    return f"unix:///{socketPath}"


def _createRunfiles():
    return Runfiles.Create()


def _resolveRunfilePath(*, runfiles, candidateRunfilesPaths: Sequence[str]) -> str:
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
    raise RuntimeError(f"runfile path not found: checked={candidates}")


class _RecordingExecutorControlClient:
    def __init__(self, delegate, *, operatorEnv: Dict[str, str] | None = None) -> None:
        self._delegate = delegate
        # Added to every operator container's environment, the same way the
        # flow server's own connect settings reach it.
        self._operatorEnv = dict(operatorEnv or {})
        self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []

    async def Create(
        self,
        request: executor_control_service_pb2.CreateRequest,
    ) -> executor_control_service_pb2.CreateResponse:
        return await self._delegate.Create(request)

    async def Launch(
        self,
        request: executor_control_service_pb2.LaunchRequest,
    ) -> executor_control_service_pb2.LaunchResponse:
        request.workload.operator_container.env.update(self._operatorEnv)
        recordedRequest = executor_control_service_pb2.LaunchRequest()
        recordedRequest.CopyFrom(request)
        self.launchRequests.append(recordedRequest)
        return await self._delegate.Launch(request)

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)


class _OtelTestLogCollector(logs_service_pb2_grpc.LogsServiceServicer):
    def __init__(self, *, sinkLogger: logging.Logger) -> None:
        self._sinkLogger = sinkLogger
        self.receivedCount = 0

    @staticmethod
    def _anyValueToString(value) -> str:
        if value is None:
            return ""
        kind = value.WhichOneof("value")
        if kind == "string_value":
            return value.string_value
        if kind == "bool_value":
            return "true" if value.bool_value else "false"
        if kind == "int_value":
            return str(value.int_value)
        if kind == "double_value":
            return str(value.double_value)
        if kind == "bytes_value":
            try:
                return value.bytes_value.decode("utf-8", errors="replace")
            except Exception:
                return "<bytes>"
        if kind == "array_value":
            return f"<array:{len(value.array_value.values)}>"
        if kind == "kvlist_value":
            return f"<kvlist:{len(value.kvlist_value.values)}>"
        return ""

    @staticmethod
    def _extractResourceServiceName(resourceLogs) -> str:
        for attribute in resourceLogs.resource.attributes:
            if attribute.key == "service.name":
                return _OtelTestLogCollector._anyValueToString(attribute.value)
        return ""

    @staticmethod
    def _extractLogRecordAttribute(logRecord, key: str) -> str:
        for attribute in logRecord.attributes:
            if attribute.key == key:
                return _OtelTestLogCollector._anyValueToString(attribute.value)
        return ""

    @staticmethod
    def _emitCapturedLogToStream(*, streamName: str, line: str) -> None:
        if streamName.lower() == "stderr":
            sys.stderr.write(f"{line}\n")
            sys.stderr.flush()
            return
        sys.stdout.write(f"{line}\n")
        sys.stdout.flush()

    async def Export(self, request, context):  # type: ignore[override]
        try:
            for resourceLogs in request.resource_logs:
                serviceName = self._extractResourceServiceName(resourceLogs)
                for scopeLogs in resourceLogs.scope_logs:
                    for logRecord in scopeLogs.log_records:
                        self.receivedCount += 1
                        message = self._anyValueToString(logRecord.body)
                        streamName = self._extractLogRecordAttribute(logRecord, "stream")
                        severity = (
                            logRecord.severity_text
                            if logRecord.severity_text
                            else str(logRecord.severity_number)
                        )
                        self._sinkLogger.info(
                            "sidecar-otel-log service=%s stream=%s severity=%s message=%s",
                            serviceName or "unknown",
                            streamName or "unspecified",
                            severity,
                            message,
                        )
                        if streamName:
                            self._emitCapturedLogToStream(
                                streamName=streamName,
                                line=(
                                    f"sidecar-log service={serviceName or 'unknown'} "
                                    f"stream={streamName} "
                                    f"severity={severity} message={message}"
                                ),
                            )
            return logs_service_pb2.ExportLogsServiceResponse()
        except asyncio.CancelledError:
            raise
        except Exception:
            self._sinkLogger.exception(
                "flow_job_lifecycle_test: _OtelTestLogCollector Export exception trap hit"
            )
            raise


class _AsyncVerdictCollectorService(
    even_odd_status_collector_grpc.EvenOddStatusCollectorBase
):
    def __init__(self) -> None:
        self._reports: list[even_odd_status_collector_pb2.AsyncVerdictReport] = []
        self._condition = asyncio.Condition()

    async def ReportVerdict(self, stream) -> None:
        request = await stream.recv_message()
        if request is None:
            raise GRPCError(Status.INVALID_ARGUMENT, "ReportVerdict request missing payload.")
        copied = even_odd_status_collector_pb2.AsyncVerdictReport()
        copied.CopyFrom(request.report)
        logging.info(
            "flow_job_lifecycle_test: collector report received number=%s verdict=%s",
            copied.number,
            copied.verdict,
        )
        async with self._condition:
            self._reports.append(copied)
            self._condition.notify_all()
        await stream.send_message(even_odd_status_collector_pb2.ReportVerdictResponse())

    async def async_waitForReports(
        self,
        *,
        expectedCount: int,
        timeoutSeconds: float,
    ) -> list[even_odd_status_collector_pb2.AsyncVerdictReport]:
        startTs = time.time()
        logging.info(
            "flow_job_lifecycle_test: collector wait begin expected=%d timeout=%.1fs",
            expectedCount,
            timeoutSeconds,
        )
        async with self._condition:
            try:
                await asyncio.wait_for(
                    self._condition.wait_for(lambda: len(self._reports) >= expectedCount),
                    timeout=timeoutSeconds,
                )
            except asyncio.TimeoutError:
                logging.info(
                    "flow_job_lifecycle_test: collector wait timeout after %.2fs received=%d expected=%d",
                    time.time() - startTs,
                    len(self._reports),
                    expectedCount,
                )
                raise
            logging.info(
                "flow_job_lifecycle_test: collector wait complete after %.2fs received=%d",
                time.time() - startTs,
                len(self._reports),
            )
            return list(self._reports)

    async def async_getReportCount(self) -> int:
        async with self._condition:
            return len(self._reports)

    async def async_getReportsSnapshot(self) -> list[even_odd_status_collector_pb2.AsyncVerdictReport]:
        async with self._condition:
            return list(self._reports)


class _NoopPublisher(BasePublisher):
    async def publish(self) -> None:
        return


class _SyncEvenOddGeneratorAndVerifier(SyncGeneratorAndVerifier):
    def __init__(self, *, firstNumber: int, lastNumber: int) -> None:
        self._nextNumber = firstNumber
        self._lastNumber = lastNumber
        self._expectedNumber = firstNumber

    async def generate(self) -> any_pb2.Any | None:
        if self._nextNumber > self._lastNumber:
            return None
        numberMessage = even_odd_operator_pb2.NumberMessage(number=self._nextNumber)
        payload = any_pb2.Any()
        payload.Pack(numberMessage)
        self._nextNumber += 1
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        verdict = even_odd_operator_pb2.VerdictMessage()
        if not message.Unpack(verdict):
            return False
        if verdict.number != self._expectedNumber:
            return False
        if verdict.verdict != "pass":
            return False
        self._expectedNumber += 1
        return True


class _AsyncCollectorGeneratorAndVerifier(AsyncGeneratorAndVerifier):
    def __init__(self, *, firstNumber: int, lastNumber: int) -> None:
        self._firstNumber = firstNumber
        self._nextNumber = firstNumber
        self._lastNumber = lastNumber
        self._expectedCount = max(lastNumber - firstNumber + 1, 0)
        self._collectorPort: int | None = None
        self._collectorService = _AsyncVerdictCollectorService()
        self._collectorServer: Server | None = None
        self._runContext: StandaloneGraphRunContext | None = None
        self._verificationTimeoutSeconds = 180.0
        self._noReportDiagnosticThresholdSeconds = 30.0

    def setRunContext(self, runContext: StandaloneGraphRunContext) -> None:
        self._runContext = runContext

    async def startVerifier(self) -> None:
        self._collectorPort = _findFreeTcpPort()
        collectorServer = Server([self._collectorService])
        await NetTarget.parseTarget(
            f"tcp://0.0.0.0:{self._collectorPort}"
        ).withUdsMode(0o666).async_bindGrpclibServer(collectorServer)
        self._collectorServer = collectorServer

    async def generate(self) -> any_pb2.Any | None:
        if self._collectorPort is None:
            raise RuntimeError("Collector port is not initialized.")
        if self._nextNumber > self._lastNumber:
            return None
        payloadMessage = even_odd_operator_pb2.NumberWithPortMessage(
            number=self._nextNumber,
            port=self._collectorPort,
        )
        payload = any_pb2.Any()
        payload.Pack(payloadMessage)
        self._nextNumber += 1
        return payload

    async def getVerificationResult(self) -> bool:
        if self._collectorServer is None:
            return False
        try:
            startTs = time.monotonic()
            deadline = startTs + self._verificationTimeoutSeconds
            receivedNumbers: set[int] = set()
            while True:
                reports = await self._collectorService.async_getReportsSnapshot()
                receivedNumbers = set()
                for report in reports:
                    if report.verdict != "pass":
                        logging.warning(
                            "flow_job_lifecycle_test: async verifier saw non-pass verdict number=%s verdict=%s",
                            report.number,
                            report.verdict,
                        )
                        return False
                    try:
                        numberValue = int(report.number)
                    except ValueError:
                        logging.warning(
                            "flow_job_lifecycle_test: async verifier saw invalid report number=%s",
                            report.number,
                        )
                        return False
                    if numberValue < self._firstNumber or numberValue > self._lastNumber:
                        logging.warning(
                            "flow_job_lifecycle_test: async verifier saw out-of-range number=%d expected=[%d,%d]",
                            numberValue,
                            self._firstNumber,
                            self._lastNumber,
                        )
                        return False
                    receivedNumbers.add(numberValue)

                currentUniqueCount = len(receivedNumbers)
                if currentUniqueCount >= self._expectedCount:
                    break
                elapsed = time.monotonic() - startTs
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    await self._async_dumpDiagnostics(
                        reason="collector timeout",
                        elapsedSeconds=elapsed,
                        observedCount=currentUniqueCount,
                    )
                    return False
                if (
                    currentUniqueCount == 0
                    and elapsed >= self._noReportDiagnosticThresholdSeconds
                ):
                    await self._async_dumpDiagnostics(
                        reason="no collector reports",
                        elapsedSeconds=elapsed,
                        observedCount=currentUniqueCount,
                    )
                    return False
                await asyncio.sleep(min(2.0, remaining))

            for number in range(self._firstNumber, self._lastNumber + 1):
                if number not in receivedNumbers:
                    return False
            return True
        finally:
            self._collectorServer.close()
            await self._collectorServer.wait_closed()
            self._collectorServer = None

    async def _async_dumpDiagnostics(
        self,
        *,
        reason: str,
        elapsedSeconds: float,
        observedCount: int,
    ) -> None:
        logging.warning(
            "flow_job_lifecycle_test: async verifier diagnostic reason=%s elapsed=%.2fs observed=%d expected=%d",
            reason,
            elapsedSeconds,
            observedCount,
            self._expectedCount,
        )
        runContext = self._runContext
        if runContext is None:
            logging.warning(
                "flow_job_lifecycle_test: async verifier diagnostic missing run context"
            )
            return

        jobIdRaw = runContext.jobId.strip()
        if not jobIdRaw:
            logging.warning(
                "flow_job_lifecycle_test: async verifier diagnostic missing job_id"
            )
            return

        try:
            jobId = uuid.UUID(jobIdRaw)
        except ValueError:
            logging.warning(
                "flow_job_lifecycle_test: async verifier diagnostic invalid job_id=%s",
                jobIdRaw,
            )
            return

        try:
            jobStatus = await runContext.flowServerStub.GetJobStatus(
                flow_server_pb2.GetJobStatusRequest(job_id=jobIdRaw)
            )
            logging.warning(
                "flow_job_lifecycle_test: job status snapshot job_id=%s status=%s",
                jobIdRaw,
                flow_server_pb2.JobStatus.Name(jobStatus.status),
            )
        except Exception:
            logging.exception(
                "flow_job_lifecycle_test: failed retrieving job status snapshot"
            )

        nodeRows: list[tuple[uuid.UUID]] = []
        async with runContext.sessionMaker() as session:
            controllerRow = (
                await session.execute(
                    select(TabFlowJobs.controller_id)
                    .where(TabFlowJobs.id == jobId)
                    .limit(1)
                )
            ).one_or_none()
            controllerId = controllerRow[0] if controllerRow is not None else None
            if controllerId is None:
                logging.warning(
                    "flow_job_lifecycle_test: diagnostic controller_id missing job_id=%s",
                    jobIdRaw,
                )
                return

            nodeRows = (
                await session.execute(
                    select(TabNodes.id)
                    .where(TabNodes.controller_id == controllerId)
                    .order_by(TabNodes.created_at.asc())
                )
            ).all()
            nodeIds = [row[0] for row in nodeRows]
            if not nodeIds:
                logging.warning(
                    "flow_job_lifecycle_test: diagnostic found zero nodes controller_id=%s",
                    str(controllerId),
                )
                return

            heartbeatRows = (
                await session.execute(
                    select(
                        TabNodeHeartbeats.node_id,
                        TabNodeHeartbeats.ts,
                        TabNodeHeartbeats.heartbeat,
                    )
                    .where(TabNodeHeartbeats.node_id.in_(nodeIds))
                    .order_by(TabNodeHeartbeats.ts.desc())
                )
            ).all()

        nodeIdStrings = [str(row[0]) for row in nodeRows]
        try:
            statusResponse = await runContext.opnetManagerClient.GetNodeStatuses(
                opnet_controller_pb2.OpNetGetNodeStatusesRequest(node_ids=nodeIdStrings)
            )
            entriesByNode = {entry.node_id: entry for entry in statusResponse.entries}
            for nodeId in nodeIdStrings:
                entry = entriesByNode.get(nodeId)
                if entry is None:
                    logging.warning(
                        "flow_job_lifecycle_test: node status snapshot node_id=%s missing",
                        nodeId,
                    )
                    continue
                logging.warning(
                    "flow_job_lifecycle_test: node status snapshot node_id=%s status=%s has_heartbeat=%s",
                    nodeId,
                    opnet_types_pb2.OperatorStatus.Name(entry.status),
                    bool(entry.has_heartbeat),
                )
        except Exception:
            logging.exception(
                "flow_job_lifecycle_test: failed retrieving node status snapshot"
            )

        latestHeartbeatByNode: dict[uuid.UUID, tuple[Any, bytes]] = {}
        for nodeId, tsValue, heartbeatBytes in heartbeatRows:
            if nodeId in latestHeartbeatByNode:
                continue
            latestHeartbeatByNode[nodeId] = (tsValue, heartbeatBytes)

        for nodeId in (row[0] for row in nodeRows):
            latest = latestHeartbeatByNode.get(nodeId)
            if latest is None:
                logging.warning(
                    "flow_job_lifecycle_test: heartbeat snapshot node_id=%s missing",
                    str(nodeId),
                )
                continue
            tsValue, heartbeatBytes = latest
            hb = opnet_types_pb2.OpNetNodeToCtlHeartbeat()
            try:
                hb.ParseFromString(bytes(heartbeatBytes))
            except Exception:
                logging.exception(
                    "flow_job_lifecycle_test: failed parsing heartbeat payload node_id=%s",
                    str(nodeId),
                )
                continue
            logging.warning(
                "flow_job_lifecycle_test: heartbeat snapshot node_id=%s ts=%s operator_status=%s message=%s",
                str(nodeId),
                str(tsValue),
                opnet_types_pb2.OperatorStatus.Name(hb.operator_status),
                hb.operator_status_message or "",
            )


class _AsyncReplicaCountGeneratorAndVerifier(AsyncGeneratorAndVerifier):
    def __init__(
        self,
        *,
        expectedOperatorInstanceCounts: dict[str, int],
    ) -> None:
        self._expectedOperatorInstanceCounts = dict(expectedOperatorInstanceCounts)
        self._runContext: StandaloneGraphRunContext | None = None
        self._verificationResult = False
        self._evaluated = False

    def setRunContext(self, runContext: StandaloneGraphRunContext) -> None:
        self._runContext = runContext

    async def startVerifier(self) -> None:
        return

    async def generate(self) -> any_pb2.Any | None:
        if self._evaluated:
            return None
        self._evaluated = True
        if self._runContext is None:
            self._verificationResult = False
            return None

        jobId = uuid.UUID(self._runContext.jobId)
        async with self._runContext.sessionMaker() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.name,
                        func.count(TabOperatorInstances.id),
                    )
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == jobId)
                    .group_by(TabDagOperators.name)
                )
            ).all()
        operatorCounts = {name: int(count) for name, count in rows}
        self._verificationResult = operatorCounts == self._expectedOperatorInstanceCounts
        return None

    async def getVerificationResult(self) -> bool:
        return self._verificationResult


class FlowJobLifecycleTests(unittest.IsolatedAsyncioTestCase):
    _REAL_IMAGE_TEST_NAMES = {
        "test_flowJobLifecycleEvenOddPipelineSyncSubstrate",
        "test_flowJobLifecycleEvenOddSubmitTimeInitArgsOverride",
        "test_flowJobLifecycleEvenOddAsyncInjectMessage",
        "test_flowJobLifecycleEvenOddAsyncReplicasTwoPerOperator",
        "test_flowJobLifecycleSlowHandlerIsDeliveredOnce",
    }
    _registryManagedLabel = "lumesof.flow_job_lifecycle_test_registry=true"
    _registryContainerId = ""
    _registryContainerName = ""
    _registryRunId = ""
    _registryEndpoint = ""
    # This run's image tags by loader, and every image tag it created.
    _runRefByLoader: dict[str, str] = {}
    _createdImageRefs: list[str] = []

    @classmethod
    def setUpClass(cls):
        setupStartTs = time.time()
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )
        if _TEST_CI is None:
            raise RuntimeError("Test DB was not initialized in setUpModule.")
        cls.test_ci = _TEST_CI
        logging.info("flow_job_lifecycle_test: setUpClass begin")
        logging.info("flow_job_lifecycle_test: truncating flow DB tables")
        _truncatePublicTables(cls.test_ci)
        logging.info("flow_job_lifecycle_test: flow DB tables truncated")
        # Registry containers use unique names and Docker-assigned ports. Do not
        # remove every registry carrying the shared test label here: stacked CI
        # jobs run concurrently against the same Docker daemon, so global cleanup
        # can delete another invocation's live registry. Each invocation removes
        # its own container in tearDownClass, and --rm handles normal exits.
        try:
            logging.info("flow_job_lifecycle_test: starting local registry container")
            cls._startLocalRegistry()
            logging.info("flow_job_lifecycle_test: resolving local registry endpoint")
            cls._registryEndpoint = cls._resolveRegistryEndpoint()
            logging.info(
                "flow_job_lifecycle_test: registry endpoint resolved endpoint=%s",
                cls._registryEndpoint,
            )
            logging.info("flow_job_lifecycle_test: waiting for registry readiness")
            cls._waitForRegistryReady(cls._registryEndpoint)
            logging.info("flow_job_lifecycle_test: registry is ready")
            classRunfiles = _createRunfiles()
            logging.info(
                "flow_job_lifecycle_test: loading OCI image fixture=%s",
                "even_odd_sync_sorter_operator_test_load",
            )
            cls._runOciLoader(
                runfiles=classRunfiles,
                runfileName="even_odd_sync_sorter_operator_test_load",
            )
            logging.info(
                "flow_job_lifecycle_test: loaded OCI image fixture=%s",
                "even_odd_sync_sorter_operator_test_load",
            )
            logging.info(
                "flow_job_lifecycle_test: loading OCI image fixture=%s",
                "even_odd_sync_verifier_operator_test_load",
            )
            cls._runOciLoader(
                runfiles=classRunfiles,
                runfileName="even_odd_sync_verifier_operator_test_load",
            )
            logging.info(
                "flow_job_lifecycle_test: loaded OCI image fixture=%s",
                "even_odd_sync_verifier_operator_test_load",
            )
            logging.info(
                "flow_job_lifecycle_test: loading OCI image fixture=%s",
                "even_odd_async_sorter_operator_test_load",
            )
            cls._runOciLoader(
                runfiles=classRunfiles,
                runfileName="even_odd_async_sorter_operator_test_load",
            )
            logging.info(
                "flow_job_lifecycle_test: loaded OCI image fixture=%s",
                "even_odd_async_sorter_operator_test_load",
            )
            logging.info(
                "flow_job_lifecycle_test: loading OCI image fixture=%s",
                "even_odd_async_evaluator_operator_test_load",
            )
            cls._runOciLoader(
                runfiles=classRunfiles,
                runfileName="even_odd_async_evaluator_operator_test_load",
            )
            logging.info(
                "flow_job_lifecycle_test: loaded OCI image fixture=%s",
                "even_odd_async_evaluator_operator_test_load",
            )
        except Exception:
            # unittest skips tearDownClass when setUpClass raises, so remove the
            # run images already loaded here too.
            cls._cleanupLocalRegistry(bestEffort=True)
            removeRunImages(cls._createdImageRefs)
            cls._createdImageRefs = []
            cls._runRefByLoader = {}
            raise
        logging.info(
            "flow_job_lifecycle_test: setUpClass complete (%.2fs)",
            time.time() - setupStartTs,
        )

    @classmethod
    def tearDownClass(cls):
        try:
            _truncatePublicTables(cls.test_ci)
        finally:
            cls._cleanupLocalRegistry(bestEffort=True)
            # Only the image tags this run created; another slot's are its own.
            removeRunImages(cls._createdImageRefs)
            cls._createdImageRefs = []
            cls._runRefByLoader = {}

    async def asyncSetUp(self):
        self._sorterRegistryImageUrl = ""
        self._verifierRegistryImageUrl = ""
        self._asyncSorterRegistryImageUrl = ""
        self._asyncVerifierRegistryImageUrl = ""
        self._enableRegistryBackedImages = (
            self._testMethodName in self._REAL_IMAGE_TEST_NAMES
        )
        if self._enableRegistryBackedImages:
            self._prepareRegistryBackedOperatorImages()

    async def asyncTearDown(self):
        return

    @staticmethod
    def _runCommand(
        *,
        argv: Sequence[str],
        timeoutSeconds: float = 120.0,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        startTs = time.time()
        logging.info(
            "flow_job_lifecycle_test: command start timeout=%.1fs argv=%s",
            timeoutSeconds,
            list(argv),
        )
        result = subprocess.run(
            list(argv),
            check=False,
            capture_output=True,
            text=True,
            timeout=timeoutSeconds,
        )
        elapsedSeconds = time.time() - startTs
        if check and result.returncode != 0:
            logging.info(
                "flow_job_lifecycle_test: command failed exit=%d duration=%.2fs argv=%s",
                result.returncode,
                elapsedSeconds,
                list(argv),
            )
            raise RuntimeError(
                f"Command failed (exit={result.returncode}) argv={list(argv)} "
                f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
            )
        logging.info(
            "flow_job_lifecycle_test: command done exit=%d duration=%.2fs argv=%s",
            result.returncode,
            elapsedSeconds,
            list(argv),
        )
        return result

    @classmethod
    def _startLocalRegistry(cls) -> None:
        cls._registryRunId = uuid.uuid4().hex
        cls._registryContainerName = f"flow-lifecycle-registry-{cls._registryRunId[:12]}"
        runLabel = f"lumesof.flow_job_lifecycle_test_registry_run_id={cls._registryRunId}"
        registry = startTestRegistry(
            labels=[cls._registryManagedLabel, runLabel],
            name=cls._registryContainerName,
            removeOnExit=True,
        )
        cls._registryContainerId = registry.containerId

    @classmethod
    def _resolveRegistryEndpoint(cls) -> str:
        return resolveTestRegistryEndpoint(cls._registryContainerId)

    @staticmethod
    def _waitForRegistryReady(endpoint: str) -> None:
        logging.info(
            "flow_job_lifecycle_test: probing registry health url=%s",
            f"http://{endpoint}/v2/",
        )
        waitForTestRegistryReady(endpoint)

    @classmethod
    def _runOciLoader(cls, *, runfiles, runfileName: str) -> None:
        loaderPath = _resolveRunfilePath(
            runfiles=runfiles,
            candidateRunfilesPaths=(
                f"_main/lumecode/actgraph/runtime/v1/operator/{runfileName}.sh",
                f"_main/lumecode/actgraph/runtime/v1/operator/{runfileName}/load.sh",
                f"lumecode/actgraph/runtime/v1/operator/{runfileName}.sh",
                f"lumecode/actgraph/runtime/v1/operator/{runfileName}/load.sh",
            ),
        )
        runRef = loadImageForThisRun(loaderPath=loaderPath, repository=_IMAGE_REPOSITORY_BY_LOADER[runfileName])
        cls._createdImageRefs.append(runRef)
        cls._runRefByLoader[runfileName] = runRef

    @classmethod
    def _localOperatorImage(cls, *, runfileName: str) -> str:
        """This run's tag of the loader's image, loaded under it when this run has none yet."""

        runRef = cls._runRefByLoader.get(runfileName)
        if runRef is None:
            cls._runOciLoader(runfiles=_createRunfiles(), runfileName=runfileName)
            runRef = cls._runRefByLoader[runfileName]
        return runRef

    def _prepareRegistryBackedOperatorImages(self) -> None:
        perTestTag = uuid.uuid4().hex
        maxAttempts = 5
        retrySleepSeconds = 5.0
        for attempt in range(1, maxAttempts + 1):
            registryEndpoint = self.__class__._registryEndpoint
            if not registryEndpoint:
                self.__class__._startLocalRegistry()
                self.__class__._registryEndpoint = self.__class__._resolveRegistryEndpoint()
                self.__class__._waitForRegistryReady(self.__class__._registryEndpoint)
                registryEndpoint = self.__class__._registryEndpoint
            self._sorterRegistryImageUrl = (
                f"{registryEndpoint}/lumeflow-even-odd-sync-sorter:{perTestTag}"
            )
            self._verifierRegistryImageUrl = (
                f"{registryEndpoint}/lumeflow-even-odd-sync-verifier:{perTestTag}"
            )
            self._asyncSorterRegistryImageUrl = (
                f"{registryEndpoint}/lumeflow-even-odd-async-sorter:{perTestTag}"
            )
            self._asyncVerifierRegistryImageUrl = (
                f"{registryEndpoint}/lumeflow-even-odd-async-evaluator:{perTestTag}"
            )
            try:
                localSorter = self.__class__._localOperatorImage(
                    runfileName="even_odd_sync_sorter_operator_test_load",
                )
                localVerifier = self.__class__._localOperatorImage(
                    runfileName="even_odd_sync_verifier_operator_test_load",
                )
                localAsyncSorter = self.__class__._localOperatorImage(
                    runfileName="even_odd_async_sorter_operator_test_load",
                )
                localAsyncVerifier = self.__class__._localOperatorImage(
                    runfileName="even_odd_async_evaluator_operator_test_load",
                )
                self.__class__._createdImageRefs.extend(
                    [
                        self._sorterRegistryImageUrl,
                        self._verifierRegistryImageUrl,
                        self._asyncSorterRegistryImageUrl,
                        self._asyncVerifierRegistryImageUrl,
                    ]
                )
                self._runCommand(
                    argv=["docker", "tag", localSorter, self._sorterRegistryImageUrl],
                    check=True,
                )
                self._runCommand(
                    argv=["docker", "tag", localVerifier, self._verifierRegistryImageUrl],
                    check=True,
                )
                self._runCommand(
                    argv=["docker", "tag", localAsyncSorter, self._asyncSorterRegistryImageUrl],
                    check=True,
                )
                self._runCommand(
                    argv=["docker", "tag", localAsyncVerifier, self._asyncVerifierRegistryImageUrl],
                    check=True,
                )
                self.__class__._waitForRegistryReady(registryEndpoint)
                self._runCommand(
                    argv=["docker", "push", self._sorterRegistryImageUrl],
                    timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS,
                    check=True,
                )
                self._runCommand(
                    argv=["docker", "push", self._verifierRegistryImageUrl],
                    timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS,
                    check=True,
                )
                self._runCommand(
                    argv=["docker", "push", self._asyncSorterRegistryImageUrl],
                    timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS,
                    check=True,
                )
                self._runCommand(
                    argv=["docker", "push", self._asyncVerifierRegistryImageUrl],
                    timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS,
                    check=True,
                )
                return
            except RuntimeError as exc:
                if attempt == maxAttempts:
                    raise
                logger.info(
                    "Registry push failed (attempt %d/%d); sleeping %.1fs then restarting registry. error=%s",
                    attempt,
                    maxAttempts,
                    retrySleepSeconds,
                    exc,
                )
                time.sleep(retrySleepSeconds)
                self.__class__._cleanupLocalRegistry(bestEffort=True)
                self.__class__._startLocalRegistry()
                self.__class__._registryEndpoint = self.__class__._resolveRegistryEndpoint()
                self.__class__._waitForRegistryReady(self.__class__._registryEndpoint)

    @classmethod
    def _cleanupLocalRegistry(cls, *, bestEffort: bool) -> None:
        targets: list[str] = []
        if cls._registryContainerId:
            targets.append(cls._registryContainerId)
        if cls._registryContainerName:
            targets.append(cls._registryContainerName)
        for target in targets:
            try:
                cls._runCommand(argv=["docker", "rm", "-f", target], check=False)
            except Exception:
                if not bestEffort:
                    raise
        cls._registryContainerId = ""
        cls._registryContainerName = ""
        cls._registryEndpoint = ""

    def _buildFlowServerFactory(
        self,
        *,
        recordingClientBox: dict[str, _RecordingExecutorControlClient],
        operatorEnv: Dict[str, str] | None = None,
    ) -> Callable[[FlowServerFactoryContext], FlowServerService]:
        def _factory(context: FlowServerFactoryContext) -> FlowServerService:
            recordingClient = recordingClientBox.get("client")
            if recordingClient is None:
                recordingClient = _RecordingExecutorControlClient(
                    context.executorControlClient,
                    operatorEnv=operatorEnv,
                )
                recordingClientBox["client"] = recordingClient
            return FlowServerService(
                session_maker=context.sessionMaker,
                cluster_id=context.clusterId,
                opnet_manager_client=context.opnetManagerClient,
                executor_control_client=recordingClient,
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

    def _stubNodeStatusesRunning(self, *, server: FlowServerService) -> None:
        async def _async_getNodeStatuses(request):
            return _buildNodeStatusResponse(list(request.node_ids))

        server._opnet_manager_client.GetNodeStatuses = AsyncMock(
            side_effect=_async_getNodeStatuses
        )

    def _buildLifecycleDag(self, *, includeLoop: bool = False) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "lifecycle-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        dag.allow_loops = includeLoop

        payload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )

        operator_a = dag.operators.add()
        operator_a.name = "operator-a"
        operator_a.image_url = "image://operator-a"
        port_a_in = operator_a.ports.add()
        port_a_in.name = "in"
        port_a_in.direction = dag_pb2.Port.INGRESS
        port_a_in.payload_type.CopyFrom(payload)
        port_a_out = operator_a.ports.add()
        port_a_out.name = "out"
        port_a_out.direction = dag_pb2.Port.EGRESS
        port_a_out.payload_type.CopyFrom(payload)

        operator_b = dag.operators.add()
        operator_b.name = "operator-b"
        operator_b.image_url = "image://operator-b"
        port_b_in = operator_b.ports.add()
        port_b_in.name = "in"
        port_b_in.direction = dag_pb2.Port.INGRESS
        port_b_in.payload_type.CopyFrom(payload)
        port_b_out = operator_b.ports.add()
        port_b_out.name = "out"
        port_b_out.direction = dag_pb2.Port.EGRESS
        port_b_out.payload_type.CopyFrom(payload)

        operator_c = dag.operators.add()
        operator_c.name = "operator-c"
        operator_c.image_url = "image://operator-c"
        port_c_in = operator_c.ports.add()
        port_c_in.name = "in"
        port_c_in.direction = dag_pb2.Port.INGRESS
        port_c_in.payload_type.CopyFrom(payload)

        inject_link = dag.links.add()
        inject_link.name = "link-inject"
        inject_link.link_type = dag_pb2.Link.ASYNC_INJECTOR
        inject_link.ingress_operator = "operator-a"
        inject_link.ingress_port = "in"
        inject_link.payload_type.CopyFrom(payload)

        link_ab = dag.links.add()
        link_ab.name = "link-ab"
        link_ab.link_type = dag_pb2.Link.REGULAR
        link_ab.egress_endpoints.add(port={"operator": "operator-a", "port": "out"})
        link_ab.ingress_operator = "operator-b"
        link_ab.ingress_port = "in"
        link_ab.payload_type.CopyFrom(payload)

        link_bc = dag.links.add()
        link_bc.name = "link-bc"
        link_bc.link_type = dag_pb2.Link.REGULAR
        link_bc.egress_endpoints.add(port={"operator": "operator-b", "port": "out"})
        link_bc.ingress_operator = "operator-c"
        link_bc.ingress_port = "in"
        link_bc.payload_type.CopyFrom(payload)

        dag.dag_ingress.operator = "operator-a"
        dag.dag_ingress.port = "in"

        if includeLoop:
            port_b_in_loop = operator_b.ports.add()
            port_b_in_loop.name = "in-loop"
            port_b_in_loop.direction = dag_pb2.Port.INGRESS
            port_b_in_loop.payload_type.CopyFrom(payload)

            port_c_out = operator_c.ports.add()
            port_c_out.name = "out"
            port_c_out.direction = dag_pb2.Port.EGRESS
            port_c_out.payload_type.CopyFrom(payload)

            link_cb = dag.links.add()
            link_cb.name = "link-cb"
            link_cb.link_type = dag_pb2.Link.REGULAR
            link_cb.egress_endpoints.add(port={"operator": "operator-c", "port": "out"})
            link_cb.ingress_operator = "operator-b"
            link_cb.ingress_port = "in-loop"
            link_cb.payload_type.CopyFrom(payload)
        return dag

    def _buildEvenOddDag(
        self,
        *,
        sorterImageUrl: str = "image://even-odd-sync-sorter",
        verifierImageUrl: str = "image://even-odd-sync-verifier",
    ) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "even-odd-lifecycle-dag"
        dag.graph_type = dag_pb2.GraphType.SYNC

        numberPayload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name,
        )
        verdictPayload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=even_odd_operator_pb2.VerdictMessage.DESCRIPTOR.full_name,
        )

        sorter = dag.operators.add()
        sorter.name = "even-odd-sync-sorter"
        sorter.image_url = sorterImageUrl
        sorterInput = sorter.ports.add()
        sorterInput.name = "input"
        sorterInput.direction = dag_pb2.Port.INGRESS
        sorterInput.payload_type.CopyFrom(numberPayload)
        sorterEvenOut = sorter.ports.add()
        sorterEvenOut.name = "even_out"
        sorterEvenOut.direction = dag_pb2.Port.EGRESS
        sorterEvenOut.payload_type.CopyFrom(numberPayload)
        sorterOddOut = sorter.ports.add()
        sorterOddOut.name = "odd_out"
        sorterOddOut.direction = dag_pb2.Port.EGRESS
        sorterOddOut.payload_type.CopyFrom(numberPayload)

        verifier = dag.operators.add()
        verifier.name = "even-odd-sync-verifier"
        verifier.image_url = verifierImageUrl
        verifierEvenIn = verifier.ports.add()
        verifierEvenIn.name = "even_in"
        verifierEvenIn.direction = dag_pb2.Port.INGRESS
        verifierEvenIn.payload_type.CopyFrom(numberPayload)
        verifierOddIn = verifier.ports.add()
        verifierOddIn.name = "odd_in"
        verifierOddIn.direction = dag_pb2.Port.INGRESS
        verifierOddIn.payload_type.CopyFrom(numberPayload)
        verifierOutput = verifier.ports.add()
        verifierOutput.name = "output"
        verifierOutput.direction = dag_pb2.Port.EGRESS
        verifierOutput.payload_type.CopyFrom(verdictPayload)

        linkInput = dag.links.add()
        linkInput.name = "link-input"
        linkInput.link_type = dag_pb2.Link.SYNC_INJECTOR
        linkInput.ingress_operator = "even-odd-sync-sorter"
        linkInput.ingress_port = "input"
        linkInput.payload_type.CopyFrom(numberPayload)

        linkEven = dag.links.add()
        linkEven.name = "link-even"
        linkEven.egress_endpoints.add(port={"operator": "even-odd-sync-sorter", "port": "even_out"})
        linkEven.ingress_operator = "even-odd-sync-verifier"
        linkEven.ingress_port = "even_in"
        linkEven.payload_type.CopyFrom(numberPayload)

        linkOdd = dag.links.add()
        linkOdd.name = "link-odd"
        linkOdd.egress_endpoints.add(port={"operator": "even-odd-sync-sorter", "port": "odd_out"})
        linkOdd.ingress_operator = "even-odd-sync-verifier"
        linkOdd.ingress_port = "odd_in"
        linkOdd.payload_type.CopyFrom(numberPayload)

        linkOutput = dag.links.add()
        linkOutput.name = "link-output"
        linkOutput.link_type = dag_pb2.Link.SYNC_RETRIEVER
        linkOutput.egress_endpoints.add(port={"operator": "even-odd-sync-verifier", "port": "output"})
        linkOutput.payload_type.CopyFrom(verdictPayload)

        dag.dag_ingress.operator = "even-odd-sync-sorter"
        dag.dag_ingress.port = "input"
        dag.dag_egress.operator = "even-odd-sync-verifier"
        dag.dag_egress.port = "output"
        return dag

    def _buildAsyncEvenOddDag(
        self,
        *,
        sorterImageUrl: str = "image://even-odd-async-sorter",
        verifierImageUrl: str = "image://even-odd-async-verifier",
    ) -> dag_pb2.Dag:
        dag = dag_pb2.Dag()
        dag.name = "even-odd-async-lifecycle-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC

        numberPayload = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=(
                "type.googleapis.com/"
                f"{even_odd_operator_pb2.NumberWithPortMessage.DESCRIPTOR.full_name}"
            ),
        )

        sorter = dag.operators.add()
        sorter.name = "even-odd-async-sorter"
        sorter.image_url = sorterImageUrl
        sorterInput = sorter.ports.add()
        sorterInput.name = "input"
        sorterInput.direction = dag_pb2.Port.INGRESS
        sorterInput.payload_type.CopyFrom(numberPayload)
        sorterEvenOut = sorter.ports.add()
        sorterEvenOut.name = "even_out"
        sorterEvenOut.direction = dag_pb2.Port.EGRESS
        sorterEvenOut.payload_type.CopyFrom(numberPayload)
        sorterOddOut = sorter.ports.add()
        sorterOddOut.name = "odd_out"
        sorterOddOut.direction = dag_pb2.Port.EGRESS
        sorterOddOut.payload_type.CopyFrom(numberPayload)

        verifier = dag.operators.add()
        verifier.name = "even-odd-async-verifier"
        verifier.image_url = verifierImageUrl
        verifierEvenIn = verifier.ports.add()
        verifierEvenIn.name = "even_in"
        verifierEvenIn.direction = dag_pb2.Port.INGRESS
        verifierEvenIn.payload_type.CopyFrom(numberPayload)
        verifierOddIn = verifier.ports.add()
        verifierOddIn.name = "odd_in"
        verifierOddIn.direction = dag_pb2.Port.INGRESS
        verifierOddIn.payload_type.CopyFrom(numberPayload)

        linkInput = dag.links.add()
        linkInput.name = "link-input"
        linkInput.ingress_operator = "even-odd-async-sorter"
        linkInput.ingress_port = "input"
        linkInput.payload_type.CopyFrom(numberPayload)
        linkInput.link_type = dag_pb2.Link.ASYNC_INJECTOR

        linkEven = dag.links.add()
        linkEven.name = "link-even"
        linkEven.egress_endpoints.add(port={"operator": "even-odd-async-sorter", "port": "even_out"})
        linkEven.ingress_operator = "even-odd-async-verifier"
        linkEven.ingress_port = "even_in"
        linkEven.payload_type.CopyFrom(numberPayload)

        linkOdd = dag.links.add()
        linkOdd.name = "link-odd"
        linkOdd.egress_endpoints.add(port={"operator": "even-odd-async-sorter", "port": "odd_out"})
        linkOdd.ingress_operator = "even-odd-async-verifier"
        linkOdd.ingress_port = "odd_in"
        linkOdd.payload_type.CopyFrom(numberPayload)

        dag.dag_ingress.operator = "even-odd-async-sorter"
        dag.dag_ingress.port = "input"
        return dag

    async def _async_insertJobWithDag(
        self,
        *,
        dag: dag_pb2.Dag,
        containsLoops: bool,
        appId: str | None = None,
    ) -> uuid.UUID:
        job_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabFlowJobs).values(
                    id=job_id,
                    serialized_dag=base64.b64encode(dag.SerializeToString()).decode("ascii"),
                    owner="owner@example.com",
                    cluster_id=self.cluster_id,
                    status="SUBMITTED",
                    contains_loops=containsLoops,
                    app_id=appId,
                    last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
                )
            )
        return job_id

    async def _async_insertLifecycleJob(self, *, includeLoop: bool = False) -> uuid.UUID:
        dag = self._buildLifecycleDag(includeLoop=includeLoop)
        return await self._async_insertJobWithDag(dag=dag, containsLoops=includeLoop)

    async def _async_callStartJob(self, *, server: FlowServerService, job_id: uuid.UUID) -> flow_server_pb2.StartJobResponse:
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

        stream = _Stream(flow_server_pb2.StartJobRequest(job_id=str(job_id)))
        await server.async_startJob(stream)
        return stream.response

    async def _async_callCancelJob(
        self,
        *,
        server: FlowServerService,
        job_id: uuid.UUID,
        reason: str,
    ) -> flow_server_pb2.CancelJobResponse:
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
            flow_server_pb2.CancelJobRequest(
                job_id=str(job_id),
                reason=reason,
            )
        )
        await server.async_cancelJob(stream)
        return stream.response

    async def _async_getNodeIdsByOperatorName(self, *, job_id: uuid.UUID) -> Dict[str, uuid.UUID]:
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
        return {name: node_id for name, node_id in rows}

    async def _async_getExecutorIdsByOperatorName(self, *, job_id: uuid.UUID) -> Dict[str, uuid.UUID]:
        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.name,
                        TabOperatorInstances.executor_id,
                    )
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                )
            ).all()
        return {name: executor_id for name, executor_id in rows if executor_id is not None}

    async def _async_getOperatorInstanceCountsByOperatorName(self, *, job_id: uuid.UUID) -> Dict[str, int]:
        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.name,
                        func.count(TabOperatorInstances.id),
                    )
                    .join(TabOperatorInstances, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .where(TabDagOperators.flow_job_id == job_id)
                    .group_by(TabDagOperators.name)
                )
            ).all()
        return {name: int(count) for name, count in rows}

    @staticmethod
    def _buildLaunchRequestByExecutorId(
        *,
        launchRequests: list[executor_control_service_pb2.LaunchRequest],
    ) -> dict[str, executor_control_service_pb2.LaunchRequest]:
        return {request.executor_id: request for request in launchRequests}

    @staticmethod
    def _extractDockerImageFromLaunchRequest(
        *,
        launchRequest: executor_control_service_pb2.LaunchRequest,
    ) -> str:
        """The operator image, read off the typed workload.

        It used to be scraped out of the sidecar's argv, because the sidecar was
        the thing that ran `docker run`. It no longer is: the workload names the
        operator image as a field, and the backend -- Pod or local container --
        launches it.
        """
        return launchRequest.workload.operator_container.image

    @staticmethod
    def _extractOperatorInitArgsFromLaunchRequest(
        *,
        launchRequest: executor_control_service_pb2.LaunchRequest,
    ) -> dict[str, str] | None:
        """Return the init_args carried in a launch request, or None if absent.

        Read from the **operator's own argv** on the typed workload, because that
        is where they now are. Nothing expands them later: the sidecar launches no
        operator process on this path, so Flow Server renders the final tokens and
        the operator's argparse is the only consumer.

        Both flags that once carried an unexpanded payload are refused rather than
        accepted as a fallback. `--operator-init-args` is the non-braft form no
        braft sidecar consumes, and `--braft_opnet_sidecar_operator_init_args`
        asks a sidecar to expand something into a container it does not launch.
        Either appearing here means init_args are being handed to a step that will
        silently drop them, which is exactly the regression this assertion exists
        to catch.
        """
        argv = list(launchRequest.workload.operator_container.argv)
        if not argv:
            return None
        for rejected in (
            "--operator-init-args",
            "--braft_opnet_sidecar_operator_init_args",
        ):
            if rejected in argv:
                raise AssertionError(
                    f"operator argv carried {rejected}, which nothing expands on "
                    "this path; init_args must be rendered as flags"
                )
        initArgs: dict[str, str] = {}
        index = 0
        while index < len(argv):
            token = argv[index]
            if token.startswith("--sidecar-uri"):
                index += 1
                continue
            if token.startswith("--") and index + 1 < len(argv):
                initArgs[token[2:]] = argv[index + 1]
                index += 2
                continue
            index += 1
        return initArgs or None

    @staticmethod
    def _createChannelForSidecarUri(sidecarUri: str) -> Channel:
        if sidecarUri.startswith("unix:///"):
            return Channel(path=sidecarUri[len("unix:///") :])
        if sidecarUri.startswith("tcp://"):
            rest = sidecarUri[len("tcp://") :]
            host, _, portRaw = rest.rpartition(":")
            if not host or not portRaw:
                raise RuntimeError(f"Invalid tcp sidecar uri: {sidecarUri}")
            return Channel(host=host, port=int(portRaw))
        raise RuntimeError(f"Unsupported sidecar uri: {sidecarUri}")

    async def _async_startFlowServerRpcServer(
        self,
        *,
        flowServer: FlowServerService,
    ) -> tuple[Server, str, Channel, flow_server_grpc.FlowServerStub]:
        flowServerUdsPath = os.path.join(
            tempfile.gettempdir(),
            f"flow-server-{uuid.uuid4().hex}.sock",
        )
        try:
            os.unlink(flowServerUdsPath)
        except FileNotFoundError:
            pass
        flowServerGrpcServer = Server([flowServer])
        await NetTarget.parseTarget(flowServerUdsPath).withUdsMode(0o666).async_bindGrpclibServer(
            flowServerGrpcServer
        )
        flowServerChannel = Channel(path=flowServerUdsPath)
        flowServerStub = flow_server_grpc.FlowServerStub(flowServerChannel)
        return flowServerGrpcServer, flowServerUdsPath, flowServerChannel, flowServerStub

    async def _async_waitForJobStatus(
        self,
        *,
        flowServerStub: flow_server_grpc.FlowServerStub,
        jobId: str,
        expectedStatus: int,
        timeoutSeconds: float = 30.0,
    ) -> flow_server_pb2.GetJobStatusResponse:
        logging.info(
            "flow_job_lifecycle_test: waitForJobStatus begin job_id=%s expected=%d timeout=%.1fs",
            jobId,
            expectedStatus,
            timeoutSeconds,
        )
        deadline = asyncio.get_running_loop().time() + timeoutSeconds
        lastResponse: flow_server_pb2.GetJobStatusResponse | None = None
        pollCount = 0
        lastLoggedStatus: int | None = None
        while asyncio.get_running_loop().time() < deadline:
            pollCount += 1
            response = await flowServerStub.GetJobStatus(
                flow_server_pb2.GetJobStatusRequest(job_id=jobId)
            )
            lastResponse = response
            if response.status != lastLoggedStatus:
                logging.info(
                    "flow_job_lifecycle_test: waitForJobStatus poll=%d job_id=%s status=%d",
                    pollCount,
                    jobId,
                    response.status,
                )
                lastLoggedStatus = response.status
            if response.status == expectedStatus:
                logging.info(
                    "flow_job_lifecycle_test: waitForJobStatus complete poll=%d job_id=%s status=%d",
                    pollCount,
                    jobId,
                    response.status,
                )
                return response
            await asyncio.sleep(0.1)
        logging.info(
            "flow_job_lifecycle_test: waitForJobStatus timeout job_id=%s expected=%d last=%s polls=%d",
            jobId,
            expectedStatus,
            (lastResponse.status if lastResponse else "none"),
            pollCount,
        )
        raise TimeoutError(
            f"job_id={jobId} did not reach expected status={expectedStatus}; "
            f"last_status={(lastResponse.status if lastResponse else 'none')}"
        )

    async def test_flowJobLifecycleEvenOddPipelineSyncSubstrate(self) -> None:
        dag = self._buildEvenOddDag(
            sorterImageUrl=self._sorterRegistryImageUrl,
            verifierImageUrl=self._verifierRegistryImageUrl,
        )
        # threshold 0 routes every number, so init_args ride the launch path
        # without changing pipeline behaviour.
        sorterOperator = next(op for op in dag.operators if op.name == "even-odd-sync-sorter")
        sorterOperator.init_args["threshold"] = "0"
        recordingClientBox: dict[str, _RecordingExecutorControlClient] = {}
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.test_ci.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            graphObject=dag,
            publisher=_NoopPublisher(),
            generatorAndVerifier=_SyncEvenOddGeneratorAndVerifier(firstNumber=1, lastNumber=10),
            testClassName=self.__class__.__name__,
            appId=f"sync-app-{uuid.uuid4().hex}",
            flowServerFactory=self._buildFlowServerFactory(
                recordingClientBox=recordingClientBox,
            ),
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=_TEST_PENDING_ACK_MAX_DURATION_MILLIS,
        )
        await driver.async_run()
        recordingClient = recordingClientBox["client"]

        launchRequestByExecutorId = self._buildLaunchRequestByExecutorId(
            launchRequests=recordingClient.launchRequests,
        )
        dockerImages = {
            self._extractDockerImageFromLaunchRequest(launchRequest=launchRequest)
            for launchRequest in recordingClient.launchRequests
        }
        self.assertIn(self._sorterRegistryImageUrl, dockerImages)
        self.assertIn(self._verifierRegistryImageUrl, dockerImages)

        # The sorter's authored init_args survive persistence and reach the
        # executor launch argv. Only the sorter declares init_args, so asserting
        # on every payload present also proves no other operator picked any up.
        # Correlating by docker image would be unreliable: image urls are empty
        # unless registry-backed images are enabled for the run.
        observedInitArgs = [
            self._extractOperatorInitArgsFromLaunchRequest(launchRequest=launchRequest)
            for launchRequest in launchRequestByExecutorId.values()
        ]
        presentInitArgs = [initArgs for initArgs in observedInitArgs if initArgs is not None]
        self.assertTrue(presentInitArgs, "no launch request carried operator init_args")
        for initArgs in presentInitArgs:
            self.assertEqual(initArgs, {"threshold": "0"})

    async def test_flowJobLifecycleEvenOddSubmitTimeInitArgsOverride(self) -> None:
        """A submit-time override reaches the launch argv, not the authored value.

        Covers the whole override path: SubmitJob merge, persistence in
        serialized_dag, StartJob reconstruction, and executor launch argv.
        """
        dag = self._buildEvenOddDag(
            sorterImageUrl=self._sorterRegistryImageUrl,
            verifierImageUrl=self._verifierRegistryImageUrl,
        )
        sorterOperator = next(op for op in dag.operators if op.name == "even-odd-sync-sorter")
        sorterOperator.init_args["threshold"] = "0"
        recordingClientBox: dict[str, _RecordingExecutorControlClient] = {}
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.test_ci.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            graphObject=dag,
            publisher=_NoopPublisher(),
            generatorAndVerifier=_SyncEvenOddGeneratorAndVerifier(firstNumber=1, lastNumber=10),
            testClassName=self.__class__.__name__,
            appId=f"sync-app-{uuid.uuid4().hex}",
            flowServerFactory=self._buildFlowServerFactory(
                recordingClientBox=recordingClientBox,
            ),
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=_TEST_PENDING_ACK_MAX_DURATION_MILLIS,
            # Threshold 1 still routes every number in 1..10, so the pipeline
            # verifies as usual while the value provably differs from the
            # authored 0. Only keys EvenOddSyncSorterOperator declares are used:
            # this test can launch real containers when registry-backed images
            # are enabled, and runMain rejects undeclared flags.
            operatorInitArgsOverrides={"even-odd-sync-sorter": {"threshold": "1"}},
        )
        await driver.async_run()
        recordingClient = recordingClientBox["client"]

        launchRequestByExecutorId = self._buildLaunchRequestByExecutorId(
            launchRequests=recordingClient.launchRequests,
        )
        presentInitArgs = [
            initArgs
            for initArgs in (
                self._extractOperatorInitArgsFromLaunchRequest(launchRequest=launchRequest)
                for launchRequest in launchRequestByExecutorId.values()
            )
            if initArgs is not None
        ]
        self.assertTrue(presentInitArgs, "no launch request carried operator init_args")
        for initArgs in presentInitArgs:
            # The override value reached the launch argv, not the authored "0".
            # Per-key merge with a surviving authored key is asserted in
            # flow_server_test, which never launches operator containers.
            self.assertEqual(initArgs, {"threshold": "1"})

    async def test_flowJobLifecycleEvenOddAsyncInjectMessage(self) -> None:
        dag = self._buildAsyncEvenOddDag(
            sorterImageUrl=self._asyncSorterRegistryImageUrl,
            verifierImageUrl=self._asyncVerifierRegistryImageUrl,
        )
        recordingClientBox: dict[str, _RecordingExecutorControlClient] = {}
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.test_ci.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            graphObject=dag,
            publisher=_NoopPublisher(),
            generatorAndVerifier=_AsyncCollectorGeneratorAndVerifier(firstNumber=1, lastNumber=100),
            testClassName=self.__class__.__name__,
            flowServerFactory=self._buildFlowServerFactory(
                recordingClientBox=recordingClientBox,
            ),
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=_TEST_PENDING_ACK_MAX_DURATION_MILLIS,
        )
        await driver.async_run()
        recordingClient = recordingClientBox["client"]

        dockerImages = {
            self._extractDockerImageFromLaunchRequest(launchRequest=launchRequest)
            for launchRequest in recordingClient.launchRequests
        }
        self.assertIn(self._asyncSorterRegistryImageUrl, dockerImages)
        self.assertIn(self._asyncVerifierRegistryImageUrl, dockerImages)

    async def test_flowJobLifecycleEvenOddAsyncReplicasTwoPerOperator(self) -> None:
        dag = self._buildAsyncEvenOddDag(
            sorterImageUrl=self._asyncSorterRegistryImageUrl,
            verifierImageUrl=self._asyncVerifierRegistryImageUrl,
        )
        for operator in dag.operators:
            if operator.name == "even-odd-async-sorter":
                operator.instance_policy.num_min_instances = 2
                operator.instance_policy.num_max_instances = 2
            elif operator.name == "even-odd-async-verifier":
                operator.instance_policy.num_min_instances = 1
                operator.instance_policy.num_max_instances = 1

        recordingClientBox: dict[str, _RecordingExecutorControlClient] = {}
        generatorAndVerifier = _AsyncReplicaCountGeneratorAndVerifier(
            expectedOperatorInstanceCounts={
                "even-odd-async-sorter": 2,
                "even-odd-async-verifier": 1,
            },
        )
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.test_ci.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            graphObject=dag,
            publisher=_NoopPublisher(),
            generatorAndVerifier=generatorAndVerifier,
            testClassName=self.__class__.__name__,
            flowServerFactory=self._buildFlowServerFactory(
                recordingClientBox=recordingClientBox,
            ),
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=_TEST_PENDING_ACK_MAX_DURATION_MILLIS,
        )
        await driver.async_run()

    async def test_flowJobLifecycleSlowHandlerIsDeliveredOnce(self) -> None:
        """A handler that runs for three ack windows is invoked once.

        The sorter sleeps 3 x the substrate ack window. The operator runtime
        extends the delivery's ack window every 500 ms while the handler runs,
        so the substrate never auto-nacks it. Without extending, the input is
        redelivered after one window and the sorter runs it again; each run
        logs one "handleInput invoked" line to the instance's operator.log.
        """
        windowMillis = 2000
        dag = self._buildEvenOddDag(
            sorterImageUrl=self._sorterRegistryImageUrl,
            verifierImageUrl=self._verifierRegistryImageUrl,
        )
        sorterOperator = next(op for op in dag.operators if op.name == "even-odd-sync-sorter")
        sorterOperator.init_args["threshold"] = "0"
        sorterOperator.init_args["handle_delay_ms"] = str(3 * windowMillis)
        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        instanceRoot = tempfile.mkdtemp(prefix="lg-a3-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        recordingClientBox: dict[str, _RecordingExecutorControlClient] = {}
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.test_ci.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            graphObject=dag,
            publisher=_NoopPublisher(),
            generatorAndVerifier=_SyncEvenOddGeneratorAndVerifier(firstNumber=1, lastNumber=1),
            testClassName=self.__class__.__name__,
            appId=f"slow-handler-app-{uuid.uuid4().hex}",
            flowServerFactory=self._buildFlowServerFactory(
                recordingClientBox=recordingClientBox,
            ),
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=windowMillis,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()

        invocationCount = 0
        sorterLogCount = 0
        for logPath in glob.glob(os.path.join(instanceRoot, "*", "operator.log")):
            with open(logPath, encoding="utf-8", errors="replace") as logFile:
                logText = logFile.read()
            if "EvenOddSyncSorterOperator" not in logText:
                continue
            sorterLogCount += 1
            invocationCount += logText.count("EvenOddSyncSorterOperator handleInput invoked")
        self.assertEqual(sorterLogCount, 1, f"expected one sorter operator.log under {instanceRoot}")
        self.assertEqual(invocationCount, 1)


if __name__ == "__main__":
    unittest.main()
