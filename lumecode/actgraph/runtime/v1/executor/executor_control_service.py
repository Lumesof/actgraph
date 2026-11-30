from __future__ import annotations

import asyncio
import logging
import secrets
import uuid
from dataclasses import dataclass, field
from functools import wraps
from typing import Any, Dict, Optional

from grpclib import GRPCError
from grpclib.const import Status
from grpclib.server import Stream
from sqlalchemy import delete, insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils
from lumecode.crdb.schemas.flow.db_orm_models import TabExecutors
from lumecode.actgraph.runtime.v1.executor.executor import Executor
from lumecode.actgraph.runtime.v1.executor.controller import ExecutorController
from lumecode.actgraph.runtime.v1.executor import (
    executor_control_service_grpc,
    executor_control_service_pb2,
)
from lumecode.actgraph.runtime.v1.executor.workload_lifecycle import (
    ReconcileSnapshot,
    WorkloadIdentity,
)

#: The executor types that speak the typed `OperatorWorkload` contract.
#:
#: There is one launch contract now, so this is no longer a discriminator
#: between backends -- it is the admission test for the single dispatch branch,
#: and Launch, GetStatus, and Destroy each ask it. It stays one named set rather
#: than a tuple restated at each of the three, because that is exactly how it
#: went wrong before: the tuple was written out separately at each site and the
#: Destroy dispatch was left as an equality test against `KUBERNETES_EXECUTOR`
#: alone. A `LOCAL_EXECUTOR` then fell out of that branch, matched nothing
#: further down, and had its metadata deleted with the sidecar process and the
#: operator container still running. A set every site shares cannot acquire a
#: member that disagrees with the others.
_WORKLOAD_CONTRACT_EXECUTOR_TYPES = frozenset(
    (
        executor_control_service_pb2.KUBERNETES_EXECUTOR,
        executor_control_service_pb2.LOCAL_EXECUTOR,
    )
)
logger = logging.getLogger(__name__)
structuredLogger = lumesof_logging.getLogger(__name__)


def _rpcExceptionTrap(rpcName: str):
    def _decorator(rpcMethod):
        @wraps(rpcMethod)
        async def _wrapped(self, *args, **kwargs):
            try:
                return await rpcMethod(self, *args, **kwargs)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "ExecutorControlService rpc exception trap service=%s rpc=%s",
                    self.__class__.__name__,
                    rpcName,
                )
                raise

        return _wrapped

    return _decorator


def _cloneRuntimeIdentity(
    runtimeIdentity: executor_control_service_pb2.OperatorRuntimeIdentity | None,
) -> executor_control_service_pb2.OperatorRuntimeIdentity:
    cloned = executor_control_service_pb2.OperatorRuntimeIdentity()
    if runtimeIdentity is not None:
        cloned.CopyFrom(runtimeIdentity)
    return cloned


def _importKubernetesExecutorModule():
    """Import the Kubernetes backend on first use, for the error types alone.

    The lifecycle dataclasses both backends exchange are imported outright, from
    `executor/workload_lifecycle.py`. What is still fetched from here is the set
    of Kubernetes-specific exceptions the launch and destroy paths name in their
    except clauses.

    Deferred rather than imported at module scope because Flow Server and the
    runtime test utilities link this service module, and neither should acquire
    the Kubernetes client dependency in order to speak the executor contract.
    The Executor Control binary imports the Kubernetes controller at startup, so
    a genuinely missing dependency still fails there -- at process start, loudly
    -- rather than silently disabling the backend until the first Kubernetes
    launch arrives.
    """
    try:
        from lumecode.actgraph.runtime.v1.executor.kubernetes import (  # noqa: PLC0415
            kubernetes_executor,
        )
    except ImportError as exc:
        logger.exception("ExecutorControlService Kubernetes backend unavailable")
        raise GRPCError(
            Status.FAILED_PRECONDITION,
            f"Kubernetes executor backend is unavailable: {exc}",
        ) from exc
    return kubernetes_executor


class _ReconcileStateWriter:
    """Persists the reconciliation state transitions the executor orders.

    The executor decides *when* each transition happens relative to the API
    calls, because that ordering is the whole restart-recovery argument. This
    class only performs the write, so the two concerns stay separable and the
    executor stays testable without a database.
    """

    def __init__(
        self,
        *,
        service: "ExecutorControlService",
        metadata: "_ExecutorMetadata",
    ) -> None:
        self._service = service
        self._metadata = metadata

    async def async_recordIntended(
        self,
        *,
        namespace: str,
        deploymentName: str,
        canonicalSpecHash: str,
    ) -> None:
        self._metadata.reconcileState = executor_control_service_pb2.RECONCILE_INTENDED
        self._metadata.kubernetesNamespace = namespace
        self._metadata.kubernetesDeploymentName = deploymentName
        self._metadata.canonicalSpecHash = canonicalSpecHash
        await self._service._async_persistExecutorSnapshotFromMetadata(self._metadata)

    async def async_recordObserved(self) -> None:
        self._metadata.reconcileState = executor_control_service_pb2.RECONCILE_OBSERVED
        await self._service._async_persistExecutorSnapshotFromMetadata(self._metadata)

    async def async_recordDestroying(self) -> None:
        self._metadata.reconcileState = (
            executor_control_service_pb2.RECONCILE_DESTROYING
        )
        await self._service._async_persistExecutorSnapshotFromMetadata(self._metadata)

    async def async_readSnapshot(self) -> ReconcileSnapshot:
        """The row as it stands now, for a backend that has just taken its lock.

        Read from the cached `_ExecutorMetadata`, which is the same object every
        call for this executor holds and the same object `async_recordIntended`
        mutated: an in-flight Launch's namespace is visible here the moment it
        persisted, which is what makes the re-read worth doing at all.
        """
        return self._service._buildReconcileSnapshot(self._metadata)


class ExecutorControlService(executor_control_service_grpc.ExecutorControlServiceBase):
    """grpclib service handler for executor lifecycle control-plane calls."""

    def __init__(
        self,
        controller: ExecutorController,
        *,
        session_maker: async_sessionmaker[AsyncSession],
        controllerConfig: dict[str, Any] | None = None,
    ) -> None:
        self._controller = controller
        self._session_maker = session_maker
        self._controllerConfig = self._normalizeControllerConfig(controllerConfig)
        self._executorMetadata: Dict[str, _ExecutorMetadata] = {}
        self._executorNames: Dict[str, str] = {}
        self._jobExecutors: Dict[str, str] = {}
        logger.info(
            f"ExecutorControlService initialized executor_type={self.getExecutorType()} "
            f"controller_config_keys={sorted(self._controllerConfig.keys())}"
        )

    def getExecutorType(self) -> int:
        return self._controller.getExecutorType()

    @staticmethod
    def _buildExecutorLogAttrs(
        *,
        executorId: str = "",
        executorName: str = "",
        jobId: str = "",
        executorType: int | None = None,
    ) -> dict[str, Any]:
        attrs: dict[str, Any] = {}
        if executorId:
            attrs[lumesof_logging.LUMESOF_EXECUTOR_ID] = executorId
        if executorName:
            attrs[lumesof_logging.LUMESOF_EXECUTOR_NAME] = executorName
        if jobId:
            attrs[lumesof_logging.LUMESOF_JOB_ID] = jobId
        if executorType is not None:
            attrs[lumesof_logging.LUMESOF_EXECUTOR_TYPE] = executorType
        return attrs

    @_rpcExceptionTrap("Create")
    async def Create(
        self,
        stream: Stream[
            executor_control_service_pb2.CreateRequest,
            executor_control_service_pb2.CreateResponse,
        ],
    ) -> None:
        """Create an executor handle and metadata without starting any processes."""
        await self.async_create(stream)

    async def async_create(
        self,
        stream: Stream[
            executor_control_service_pb2.CreateRequest,
            executor_control_service_pb2.CreateResponse,
        ],
    ) -> None:
        """Create an executor handle and metadata without starting processes."""
        request = await stream.recv_message()
        if request is None:
            logger.warning("ExecutorControlService Create missing request payload")
            raise GRPCError(Status.INVALID_ARGUMENT, "Create request payload missing.")

        executor_name = request.executor_name or self._buildExecutorName()
        requestJobId = (request.job_id or "").strip()
        executor_type = self.getExecutorType()
        createContextAttrs = {
            lumesof_logging.RPC_METHOD: "Create",
            **self._buildExecutorLogAttrs(
                executorName=executor_name,
                jobId=requestJobId,
                executorType=executor_type,
            ),
        }
        with lumesof_logging.loggingContext(**createContextAttrs):
            structuredLogger.info(
                "ExecutorControlService Create request received",
                event="lumeflow.executor.create.received",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "start",
                },
            )
        existing = self._getCachedExecutorMetadata(
            executor_name=executor_name,
            job_id=requestJobId or None,
        )
        if existing is None and request.executor_name:
            if requestJobId:
                existing = await self._async_tryLoadExecutorMetadataByNameForFlowJob(
                    executor_name=executor_name,
                    flow_job_id=requestJobId,
                )
            else:
                existing = await self._async_tryLoadExecutorMetadataByName(executor_name)
        if existing is None:
            if not request.job_id:
                logger.warning(
                    f"ExecutorControlService Create missing job_id executor_name={executor_name}"
                )
                raise GRPCError(Status.INVALID_ARGUMENT, "job_id must be provided.")
            logger.info(
                f"ExecutorControlService Create allocating executor executor_name={executor_name} "
                f"job_id={request.job_id} executor_type={executor_type}"
            )
            executor = await self._controller.async_createExecutor(
                executor_name,
                executor_config=self._buildExecutorConfig(
                    controllerConfig=self._buildControllerConfig(),
                    jobId=request.job_id,
                ),
            )
            flow_job_id = self._resolveFlowJobId(request.job_id)
            snapshot = self._buildExecutorSnapshot(
                executor_id="",
                executor_name=executor_name,
                executor_type=executor_type,
                job_id=request.job_id,
                runtimeIdentity=request.runtime_identity,
            )
            executor_id = await self.async_persistExecutorMetadata(
                executor_name=executor_name,
                executor_type=executor_type,
                serialized_executor=snapshot.SerializeToString(),
                flow_job_id=flow_job_id,
            )
            snapshot.executor_id = str(executor_id)
            await self.async_updateExecutorMetadataSnapshot(
                executor_id=executor_id,
                snapshot=snapshot,
            )
            existing = _ExecutorMetadata(
                executor_id=str(executor_id),
                executor_name=executor_name,
                executor_type=executor_type,
                executor=executor,
                job_id=request.job_id,
                runtimeIdentity=_cloneRuntimeIdentity(request.runtime_identity),
            )
            self._cacheExecutorMetadata(existing)
            structuredLogger.info(
                f"ExecutorControlService Create persisted executor "
                f"executor_type={existing.executor_type}",
                event="lumeflow.executor.create.completed",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "success",
                    lumesof_logging.RPC_METHOD: "Create",
                    **self._buildExecutorLogAttrs(
                        executorId=existing.executor_id,
                        executorName=executor_name,
                        jobId=request.job_id,
                        executorType=existing.executor_type,
                    ),
                },
            )
        else:
            structuredLogger.info(
                f"ExecutorControlService Create reused executor "
                f"executor_type={existing.executor_type}",
                event="lumeflow.executor.create.completed",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "success",
                    lumesof_logging.RPC_METHOD: "Create",
                    **self._buildExecutorLogAttrs(
                        executorId=existing.executor_id,
                        executorName=executor_name,
                        jobId=existing.job_id or "",
                        executorType=existing.executor_type,
                    ),
                },
            )

        await stream.send_message(
            executor_control_service_pb2.CreateResponse(
                executor_name=existing.executor_name,
                executor_id=existing.executor_id,
                job_id=existing.job_id or "",
            )
        )

    @_rpcExceptionTrap("Launch")
    async def Launch(
        self,
        stream: Stream[
            executor_control_service_pb2.LaunchRequest,
            executor_control_service_pb2.LaunchResponse,
        ],
    ) -> None:
        """Launch the executor workload through the configured backend."""
        await self.async_launch(stream)

    async def async_launch(
        self,
        stream: Stream[
            executor_control_service_pb2.LaunchRequest,
            executor_control_service_pb2.LaunchResponse,
        ],
    ) -> None:
        """Launch the executor workload via the local executor proxy."""
        request = await stream.recv_message()
        if request is None:
            logger.warning("ExecutorControlService Launch missing request payload")
            raise GRPCError(Status.INVALID_ARGUMENT, "Launch request payload missing.")

        if not request.executor_id:
            logger.warning("ExecutorControlService Launch missing executor_id")
            raise GRPCError(Status.INVALID_ARGUMENT, "executor_id must be provided.")

        metadata = self._executorMetadata.get(request.executor_id)
        if metadata is None:
            metadata = await self._async_tryLoadExecutorMetadataByExecutorId(request.executor_id)
        if metadata is None:
            logger.warning(
                f"ExecutorControlService Launch executor not found executor_id={request.executor_id}"
            )
            raise GRPCError(Status.NOT_FOUND, "executor_id is not registered.")

        # Message-field presence, not a oneof discriminator: there is one
        # payload, and an unset workload has to stay distinguishable from an
        # empty one so it is refused rather than launched as an empty Pod.
        if not request.HasField("workload"):
            logger.warning(
                f"ExecutorControlService Launch missing workload executor_id={request.executor_id}"
            )
            raise GRPCError(Status.INVALID_ARGUMENT, "workload must be provided.")
        self._requireWorkloadContractExecutor(
            executorType=metadata.executor_type,
            executorId=request.executor_id,
        )
        launchContextAttrs = {
            lumesof_logging.RPC_METHOD: "Launch",
            **self._buildExecutorLogAttrs(
                executorId=request.executor_id,
                executorName=metadata.executor_name,
                jobId=metadata.job_id or "",
                executorType=metadata.executor_type,
            ),
        }
        with lumesof_logging.loggingContext(**launchContextAttrs):
            structuredLogger.info(
                "ExecutorControlService Launch request received",
                event="lumeflow.executor.launch.received",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "start",
                },
            )
            structuredLogger.info(
                "ExecutorControlService Launch begin",
                event="lumeflow.executor.launch.begin",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "start",
                },
            )
            response = await self._async_launchWorkload(
                metadata,
                requestExecutorId=request.executor_id,
                workload=request.workload,
            )
            metadata.job_id = response.job_id
            self._jobExecutors[response.job_id] = metadata.executor_id
            await self.async_updateExecutorMetadataSnapshot(
                executor_id=uuid.UUID(metadata.executor_id),
                snapshot=self._buildExecutorSnapshotFromMetadata(metadata),
            )
            structuredLogger.info(
                f"ExecutorControlService Launch done status={response.status}",
                event="lumeflow.executor.launch.completed",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "success",
                    lumesof_logging.RPC_METHOD: "Launch",
                    **self._buildExecutorLogAttrs(
                        executorId=metadata.executor_id,
                        executorName=metadata.executor_name,
                        jobId=response.job_id,
                        executorType=metadata.executor_type,
                    ),
                },
            )
            await stream.send_message(response)

    @_rpcExceptionTrap("GetStatus")
    async def GetStatus(
        self,
        stream: Stream[
            executor_control_service_pb2.GetStatusRequest,
            executor_control_service_pb2.GetStatusResponse,
        ],
    ) -> None:
        """Return read-only executor/job status for polling."""
        await self.async_getStatus(stream)

    async def async_getStatus(
        self,
        stream: Stream[
            executor_control_service_pb2.GetStatusRequest,
            executor_control_service_pb2.GetStatusResponse,
        ],
    ) -> None:
        """Return read-only executor/job status for polling."""
        request = await stream.recv_message()
        if request is None:
            logger.warning("ExecutorControlService GetStatus missing request payload")
            raise GRPCError(Status.INVALID_ARGUMENT, "GetStatus request payload missing.")

        if not request.executor_id:
            logger.warning("ExecutorControlService GetStatus missing executor_id")
            raise GRPCError(Status.INVALID_ARGUMENT, "executor_id must be provided.")

        metadata = self._executorMetadata.get(request.executor_id)
        if metadata is None:
            metadata = await self._async_tryLoadExecutorMetadataByExecutorId(request.executor_id)
        if metadata is None:
            logger.warning(
                f"ExecutorControlService GetStatus executor not found executor_id={request.executor_id}"
            )
            raise GRPCError(Status.NOT_FOUND, "executor_id is not registered.")

        job_id = metadata.job_id
        if not job_id:
            logger.warning(
                f"ExecutorControlService GetStatus missing job_id executor_id={request.executor_id}"
            )
            raise GRPCError(Status.NOT_FOUND, "job_id is not registered.")
        getStatusContextAttrs = {
            lumesof_logging.RPC_METHOD: "GetStatus",
            **self._buildExecutorLogAttrs(
                executorId=request.executor_id,
                executorName=metadata.executor_name,
                jobId=job_id,
                executorType=metadata.executor_type,
            ),
        }
        with lumesof_logging.loggingContext(**getStatusContextAttrs):
            structuredLogger.info(
                "ExecutorControlService GetStatus request received",
                event="lumeflow.executor.get_status.received",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "start",
                },
            )
        self._requireWorkloadContractExecutor(
            executorType=metadata.executor_type,
            executorId=request.executor_id,
        )
        workloadStatus = await self._async_getWorkloadStatus(metadata)
        response = executor_control_service_pb2.GetStatusResponse(
            executor_type=metadata.executor_type,
            job_id=job_id,
            # There is no process group: the workload is a container, and the
            # process ids inside it are not the executor's to report.
            process_group_id=0,
            status=workloadStatus.runtimeStatus,
            message=workloadStatus.message,
        )
        if workloadStatus.detail is not None:
            response.workload_detail.CopyFrom(workloadStatus.detail)

        structuredLogger.info(
            f"ExecutorControlService GetStatus done status={response.status}",
            event="lumeflow.executor.get_status.completed",
            attrs={
                lumesof_logging.EVENT_OUTCOME: "success",
                lumesof_logging.RPC_METHOD: "GetStatus",
                **self._buildExecutorLogAttrs(
                    executorId=request.executor_id,
                    executorName=metadata.executor_name,
                    jobId=job_id,
                    executorType=metadata.executor_type,
                ),
            },
        )
        await stream.send_message(response)

    @_rpcExceptionTrap("Destroy")
    async def Destroy(
        self,
        stream: Stream[
            executor_control_service_pb2.DestroyRequest,
            executor_control_service_pb2.DestroyResponse,
        ],
    ) -> None:
        """Terminate the executor and clean up all runtime state."""
        await self.async_destroy(stream)

    async def async_destroy(
        self,
        stream: Stream[
            executor_control_service_pb2.DestroyRequest,
            executor_control_service_pb2.DestroyResponse,
        ],
    ) -> None:
        """Terminate the executor and clean up all runtime state."""
        request = await stream.recv_message()
        if request is None:
            logger.warning("ExecutorControlService Destroy missing request payload")
            raise GRPCError(Status.INVALID_ARGUMENT, "Destroy request payload missing.")

        if not request.executor_id:
            logger.warning("ExecutorControlService Destroy missing executor_id")
            raise GRPCError(Status.INVALID_ARGUMENT, "executor_id must be provided.")

        metadata = self._executorMetadata.get(request.executor_id)
        if metadata is None:
            metadata = await self._async_tryLoadExecutorMetadataByExecutorId(request.executor_id)
        if metadata is None:
            logger.warning(
                f"ExecutorControlService Destroy executor not found executor_id={request.executor_id}"
            )
            raise GRPCError(Status.NOT_FOUND, "executor_id is not registered.")

        job_id = metadata.job_id
        destroyContextAttrs = {
            lumesof_logging.RPC_METHOD: "Destroy",
            **self._buildExecutorLogAttrs(
                executorId=request.executor_id,
                executorName=metadata.executor_name,
                jobId=job_id or "",
                executorType=metadata.executor_type,
            ),
        }
        with lumesof_logging.loggingContext(**destroyContextAttrs):
            structuredLogger.info(
                "ExecutorControlService Destroy request received",
                event="lumeflow.executor.destroy.received",
                attrs={
                    lumesof_logging.EVENT_OUTCOME: "start",
                },
            )
        if metadata.executor_type in _WORKLOAD_CONTRACT_EXECUTOR_TYPES:
            # Driven off the durable resource reference rather than the in-process
            # job registry, so a Destroy that resumes after a restart -- or one
            # issued for an executor this process never launched -- still finds
            # what to tear down.
            if not await self._async_destroyWorkload(metadata):
                structuredLogger.warning(
                    "ExecutorControlService Destroy retained metadata after an "
                    "incomplete workload teardown",
                    event="lumeflow.executor.destroy.incomplete",
                    attrs={
                        lumesof_logging.EVENT_OUTCOME: "failure",
                        lumesof_logging.RPC_METHOD: "Destroy",
                        **self._buildExecutorLogAttrs(
                            executorId=request.executor_id,
                            executorName=metadata.executor_name,
                            jobId=job_id or "",
                            executorType=metadata.executor_type,
                        ),
                    },
                )
                await stream.send_message(
                    executor_control_service_pb2.DestroyResponse(
                        status=executor_control_service_pb2.DESTROY_STATUS_FAILED,
                    )
                )
                return

        try:
            executor_uuid = uuid.UUID(metadata.executor_id)
        except ValueError as exc:
            logger.error(
                f"ExecutorControlService Destroy invalid stored executor id "
                f"executor_id={metadata.executor_id}"
            )
            raise GRPCError(Status.INTERNAL, "Stored executor_id is not a valid UUID.") from exc

        await self.async_deleteExecutorMetadata(executor_id=executor_uuid)
        self._removeExecutorMetadataFromCaches(metadata)
        structuredLogger.info(
            "ExecutorControlService Destroy done",
            event="lumeflow.executor.destroy.completed",
            attrs={
                lumesof_logging.EVENT_OUTCOME: "success",
                lumesof_logging.RPC_METHOD: "Destroy",
                **self._buildExecutorLogAttrs(
                    executorId=request.executor_id,
                    executorName=metadata.executor_name,
                    jobId=job_id or "",
                    executorType=metadata.executor_type,
                ),
            },
        )
        await stream.send_message(
            executor_control_service_pb2.DestroyResponse(
                status=executor_control_service_pb2.DESTROY_STATUS_SUCCESS,
            )
        )

    @staticmethod
    def _buildExecutorName() -> str:
        token = secrets.token_urlsafe(6).rstrip("=")
        return f"executor-{token[:8]}"

    async def _async_tryLoadExecutorMetadataByName(
        self,
        executor_name: str,
    ) -> "_ExecutorMetadata | None":
        try:
            return await self.async_loadExecutorMetadata(executor_name)
        except GRPCError as exc:
            if exc.status == Status.NOT_FOUND:
                return None
            raise

    async def _async_tryLoadExecutorMetadataByNameForFlowJob(
        self,
        *,
        executor_name: str,
        flow_job_id: str,
    ) -> "_ExecutorMetadata | None":
        try:
            return await self.async_loadExecutorMetadataForFlowJob(
                executor_name=executor_name,
                flow_job_id=flow_job_id,
            )
        except GRPCError as exc:
            if exc.status == Status.NOT_FOUND:
                return None
            raise

    async def _async_tryLoadExecutorMetadataByExecutorId(
        self,
        executor_id: str,
    ) -> "_ExecutorMetadata | None":
        try:
            return await self.async_loadExecutorMetadataByExecutorId(executor_id)
        except GRPCError as exc:
            if exc.status == Status.NOT_FOUND:
                return None
            raise

    @staticmethod
    def _normalizeControllerConfig(
        controllerConfig: dict[str, Any] | None,
    ) -> dict[str, Any]:
        if controllerConfig is None:
            return {}
        if not isinstance(controllerConfig, dict):
            raise TypeError("controllerConfig must be a dictionary when provided.")
        normalized: dict[str, Any] = {}
        for key, value in controllerConfig.items():
            if not isinstance(key, str):
                raise TypeError("controllerConfig keys must be strings.")
            normalized[key] = value
        return normalized

    def _buildControllerConfig(self) -> dict[str, Any] | None:
        if not self._controllerConfig:
            return None
        return dict(self._controllerConfig)

    @staticmethod
    def _buildExecutorConfig(
        *,
        controllerConfig: dict[str, Any] | None,
        jobId: str | None,
    ) -> dict[str, Any] | None:
        mergedConfig = dict(controllerConfig) if controllerConfig is not None else {}
        if jobId:
            mergedConfig["job_id"] = jobId
        return mergedConfig or None

    def _getCachedExecutorMetadata(
        self,
        *,
        executor_name: str,
        job_id: str | None,
    ) -> "_ExecutorMetadata | None":
        if not executor_name:
            return None
        if job_id:
            for metadata in self._executorMetadata.values():
                if metadata.executor_name != executor_name:
                    continue
                if metadata.job_id != job_id:
                    continue
                return metadata
            return None
        executor_id = self._executorNames.get(executor_name)
        if not executor_id:
            return None
        return self._executorMetadata.get(executor_id)

    def _buildExecutorSnapshot(
        self,
        *,
        executor_id: str,
        executor_name: str,
        executor_type: int,
        job_id: str,
        runtimeIdentity: executor_control_service_pb2.OperatorRuntimeIdentity | None = None,
        reconcileState: int = executor_control_service_pb2.RECONCILE_UNKNOWN,
        kubernetesNamespace: str = "",
        kubernetesDeploymentName: str = "",
        canonicalSpecHash: str = "",
    ) -> executor_control_service_pb2.ExecutorMetadata:
        snapshot_kwargs: dict[str, str | int] = dict(
            executor_id=executor_id,
            executor_name=executor_name,
            executor_type=executor_type,
            job_id=job_id,
            reconcile_state=reconcileState,
            canonical_spec_hash=canonicalSpecHash,
        )
        snapshot = executor_control_service_pb2.ExecutorMetadata(**snapshot_kwargs)
        if runtimeIdentity is not None:
            snapshot.runtime_identity.CopyFrom(runtimeIdentity)
        if kubernetesNamespace or kubernetesDeploymentName:
            snapshot.kubernetes_resource.namespace = kubernetesNamespace
            snapshot.kubernetes_resource.deployment_name = kubernetesDeploymentName
        return snapshot

    def _buildExecutorSnapshotFromMetadata(
        self,
        metadata: "_ExecutorMetadata",
    ) -> executor_control_service_pb2.ExecutorMetadata:
        """Rebuild the persisted snapshot from the in-memory record.

        Every writer goes through here so that no single update can drop a field
        another lifecycle step already wrote. The reconciliation state and the
        Kubernetes resource reference are exactly the fields a partial rebuild
        would silently lose, and losing either makes restart recovery undecidable.
        """
        return self._buildExecutorSnapshot(
            executor_id=metadata.executor_id,
            executor_name=metadata.executor_name,
            executor_type=metadata.executor_type,
            job_id=metadata.job_id or "",
            runtimeIdentity=metadata.runtimeIdentity,
            reconcileState=metadata.reconcileState,
            kubernetesNamespace=metadata.kubernetesNamespace,
            kubernetesDeploymentName=metadata.kubernetesDeploymentName,
            canonicalSpecHash=metadata.canonicalSpecHash,
        )

    async def _async_persistExecutorSnapshotFromMetadata(
        self,
        metadata: "_ExecutorMetadata",
    ) -> None:
        await self.async_updateExecutorMetadataSnapshot(
            executor_id=uuid.UUID(metadata.executor_id),
            snapshot=self._buildExecutorSnapshotFromMetadata(metadata),
        )
        if metadata.job_id:
            self._jobExecutors[metadata.job_id] = metadata.executor_id

    def _cacheExecutorMetadata(self, metadata: "_ExecutorMetadata") -> None:
        self._executorMetadata[metadata.executor_id] = metadata
        self._executorNames[metadata.executor_name] = metadata.executor_id

    def _removeExecutorMetadataFromCaches(self, metadata: "_ExecutorMetadata") -> None:
        self._executorMetadata.pop(metadata.executor_id, None)
        if self._executorNames.get(metadata.executor_name) == metadata.executor_id:
            self._executorNames.pop(metadata.executor_name, None)
        if metadata.job_id:
            if self._jobExecutors.get(metadata.job_id) == metadata.executor_id:
                self._jobExecutors.pop(metadata.job_id, None)

    @staticmethod
    def _parseExecutorSnapshot(
        serialized_executor: bytes,
    ) -> executor_control_service_pb2.ExecutorMetadata:
        snapshot = executor_control_service_pb2.ExecutorMetadata()
        try:
            snapshot.ParseFromString(serialized_executor)
        except Exception as exc:
            raise GRPCError(
                Status.INTERNAL,
                "stored executor metadata could not be decoded.",
            ) from exc
        return snapshot

    @staticmethod
    def _parseExecutorType(raw_value: str) -> int:
        normalized = raw_value.strip().upper()
        if normalized == "PROCESS_GROUP_EXECUTOR":
            return executor_control_service_pb2.LOCAL_EXECUTOR
        if normalized == "LOCAL_EXECUTOR":
            return executor_control_service_pb2.LOCAL_EXECUTOR
        if normalized == "KUBERNETES_EXECUTOR":
            return executor_control_service_pb2.KUBERNETES_EXECUTOR
        if normalized == "UNKNOWN_EXECUTOR":
            return executor_control_service_pb2.UNKNOWN_EXECUTOR
        return executor_control_service_pb2.UNKNOWN_EXECUTOR

    @staticmethod
    def _resolveFlowJobId(job_id: str) -> uuid.UUID:
        raw_value = job_id or ""
        if not raw_value:
            raise GRPCError(Status.INVALID_ARGUMENT, "job_id must be provided.")
        try:
            return uuid.UUID(raw_value)
        except ValueError as exc:
            raise GRPCError(Status.INVALID_ARGUMENT, "job_id must be a UUID.") from exc

    async def async_close(self) -> None:
        return

    # -------------------------------------------------- Workload lifecycle

    def _requireWorkloadContractExecutor(
        self,
        *,
        executorType: int,
        executorId: str,
    ) -> None:
        """Refuse an executor type that does not speak the workload contract.

        There is one launch contract and one dispatch branch, so this is an
        admission test rather than a choice between backends. An unrecognized
        type -- a stale persisted row, or a misspelled configuration value that
        `_parseExecutorType` mapped to `UNKNOWN_EXECUTOR` -- is refused rather
        than defaulted onto a substrate nobody asked for.
        """
        if executorType in _WORKLOAD_CONTRACT_EXECUTOR_TYPES:
            return
        logger.error(
            "ExecutorControlService executor type does not speak the workload "
            f"contract executor_id={executorId} executor_type={executorType}"
        )
        raise GRPCError(
            Status.FAILED_PRECONDITION,
            f"executor_type {executorType} does not speak the workload contract.",
        )

    def _buildReconcileSnapshot(
        self,
        metadata: "_ExecutorMetadata",
    ) -> ReconcileSnapshot:
        return ReconcileSnapshot(
            reconcileState=metadata.reconcileState,
            namespace=metadata.kubernetesNamespace,
            deploymentName=metadata.kubernetesDeploymentName,
            canonicalSpecHash=metadata.canonicalSpecHash,
        )

    def _buildWorkloadIdentity(
        self,
        metadata: "_ExecutorMetadata",
    ) -> WorkloadIdentity:
        return WorkloadIdentity(
            jobId=metadata.job_id or "",
            executorId=metadata.executor_id,
            operatorName=metadata.runtimeIdentity.operator_name,
        )

    def _requireWorkloadExecutor(self, metadata: "_ExecutorMetadata"):
        executor = self._requireExecutor(metadata)
        for methodName in (
            "async_launchWorkload",
            "async_getWorkloadStatus",
            "async_destroyWorkload",
        ):
            if not callable(getattr(executor, methodName, None)):
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    "configured executor does not implement the workload "
                    f"lifecycle: {methodName} is missing.",
                )
        return executor

    async def _async_launchWorkload(
        self,
        metadata: "_ExecutorMetadata",
        *,
        requestExecutorId: str,
        workload: executor_control_service_pb2.OperatorWorkload,
    ) -> executor_control_service_pb2.LaunchResponse:
        kubernetes_executor = _importKubernetesExecutorModule()
        executor = self._requireWorkloadExecutor(metadata)
        jobId = metadata.job_id or ""
        if not jobId:
            raise GRPCError(Status.FAILED_PRECONDITION, "job_id is not registered.")
        self._requireWorkloadIdentityAgrees(
            workload=workload,
            requestExecutorId=requestExecutorId,
            jobId=jobId,
        )
        # The workload is what the Deployment is rendered from, so the row must
        # record the operator identity it was rendered with. Create is allowed to
        # have carried none: the launch is where that identity first exists.
        if workload.HasField("runtime_identity"):
            metadata.runtimeIdentity = _cloneRuntimeIdentity(workload.runtime_identity)
        stateWriter = _ReconcileStateWriter(service=self, metadata=metadata)
        try:
            outcome = await executor.async_launchWorkload(
                workload=workload,
                snapshot=self._buildReconcileSnapshot(metadata),
                stateWriter=stateWriter,
            )
        except kubernetes_executor.KubernetesSpecConflictError as exc:
            # Terminal by design: the executor never patches, never deletes and
            # recreates, and never adopts a divergent object. It is reported as a
            # failed launch rather than an RPC error because a launch outcome is
            # what the caller is asking for, and this one will not become
            # successful on retry.
            logger.error(
                "ExecutorControlService Launch canonical spec conflict "
                f"executor_id={metadata.executor_id} namespace={exc.namespace} "
                f"name={exc.deploymentName} intended_hash={exc.intendedSpecHash} "
                f"observed_hash={exc.observedSpecHash} "
                f"identity_matches={exc.identityMatches}"
            )
            return executor_control_service_pb2.LaunchResponse(
                job_id=jobId,
                status=executor_control_service_pb2.LAUNCH_STATUS_FAILED,
            )
        except kubernetes_executor.KubernetesTerminalWorkloadError as exc:
            logger.error(
                "ExecutorControlService Launch refused to recreate a deleted "
                f"Deployment executor_id={metadata.executor_id}: {exc}"
            )
            return executor_control_service_pb2.LaunchResponse(
                job_id=jobId,
                status=executor_control_service_pb2.LAUNCH_STATUS_FAILED,
            )
        except kubernetes_executor.KubernetesReconcileStateError as exc:
            raise GRPCError(Status.FAILED_PRECONDITION, str(exc)) from exc
        except kubernetes_executor.KubernetesApiTimeoutError as exc:
            # The call may or may not have landed, so this is explicitly not a
            # failed launch, and a retry is safe either way. A timed-out
            # Deployment create leaves the row at INTENDED, and the retry is
            # resolved by the 409 path; a timed-out bind-token Secret create
            # comes after the observation, so the row is at OBSERVED and the
            # retry adopts the Deployment and creates the Secret again
            # (AlreadyExists is success). Report a retryable status rather than
            # letting it escape as UNKNOWN. GetStatus and Destroy map it the
            # same way.
            logger.warning(
                "ExecutorControlService Launch kubernetes API timed out "
                f"executor_id={metadata.executor_id} operation={exc.operation} "
                f"timeout_seconds={exc.timeoutSeconds}"
            )
            raise GRPCError(Status.UNAVAILABLE, str(exc)) from exc
        except ValueError as exc:
            # Workload validation runs before any API call, so an invalid workload
            # never reached the cluster and never advanced the reconcile state.
            raise GRPCError(Status.INVALID_ARGUMENT, str(exc)) from exc

        logger.info(
            "ExecutorControlService Launch kubernetes workload reconciled "
            f"executor_id={metadata.executor_id} namespace={outcome.namespace} "
            f"name={outcome.deploymentName} spec_hash={outcome.canonicalSpecHash} "
            f"outcome={outcome.message}"
        )
        return executor_control_service_pb2.LaunchResponse(
            job_id=jobId,
            status=outcome.launchStatus,
        )

    @staticmethod
    def _requireWorkloadIdentityAgrees(
        *,
        workload: executor_control_service_pb2.OperatorWorkload,
        requestExecutorId: str,
        jobId: str,
    ) -> None:
        """Refuse a workload whose ids disagree with the request's.

        The workload restates the executor id the request already carries, so the
        two can disagree, and neither value may be preferred over the other:
        guessing would attach a Deployment to an executor record that never asked
        for it, and because the object name, its labels, and therefore its spec
        hash are all derived from these ids, the mismatch would be baked into the
        object. The same argument applies to the job id.
        """
        workloadExecutorId = (workload.executor_id or "").strip()
        if workloadExecutorId and workloadExecutorId != requestExecutorId:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "workload.executor_id does not match LaunchRequest.executor_id.",
            )
        workloadJobId = (workload.job_id or "").strip()
        if workloadJobId and workloadJobId != jobId:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "workload.job_id does not match the registered job id.",
            )

    async def _async_getWorkloadStatus(
        self,
        metadata: "_ExecutorMetadata",
    ):
        """The backend's status read, with its faults mapped to gRPC statuses.

        `KubernetesReconcileStateError` is mapped the same way `Launch` maps
        it: `FAILED_PRECONDITION`. It means the persisted reconcile state and
        the cluster disagree in a way this executor will not resolve on its own
        -- an object at the managed name that is not ours, a state row that
        cannot be advanced -- so it is a precondition of the call that is not
        met, and it will be unmet on every retry until a human resolves it.
        Left unmapped it fell through to the catch-all below and became
        `INTERNAL` on *every* poll of that executor, which reads as a server
        fault in this service rather than as a state the cluster is in.

        What Flow Server does with it today: nothing specific.
        `_async_getExecutorRuntimeStatus` in `flow_server.py` catches every
        exception from `GetStatus` and returns `None`, so the poll falls back
        to the OpNet heartbeat and the operator's readiness wait times out on
        its own deadline. That is a deliberate statement of the *current*
        behaviour and not an endorsement of it -- the status this call returns
        is what a Flow Server that wanted to fail such a job fast would branch
        on, and `FAILED_PRECONDITION` is the status it would have to branch on.
        `Launch` is the call whose `FAILED_PRECONDITION` Flow Server does act
        on, through `_classifyStartupFailure`.
        """
        # Bound before the try, because the except clauses below name it. Without
        # this the first exception from any workload backend raised NameError
        # while *evaluating* the except clause, which turned every backend fault
        # into an opaque one.
        kubernetes_executor = _importKubernetesExecutorModule()
        executor = self._requireWorkloadExecutor(metadata)
        try:
            return await executor.async_getWorkloadStatus(
                identity=self._buildWorkloadIdentity(metadata),
                snapshot=self._buildReconcileSnapshot(metadata),
            )
        except GRPCError:
            raise
        except kubernetes_executor.KubernetesReconcileStateError as exc:
            logger.warning(
                "ExecutorControlService status read hit an unresolvable "
                f"reconcile state executor_id={metadata.executor_id}: {exc}"
            )
            raise GRPCError(Status.FAILED_PRECONDITION, str(exc)) from exc
        except kubernetes_executor.KubernetesApiTimeoutError as exc:
            # A timeout is retryable and carries no status: the call may or may
            # not have landed. UNAVAILABLE rather than INTERNAL so the caller
            # retries instead of treating it as a permanent server fault.
            logger.warning(
                "ExecutorControlService Kubernetes API timed out "
                f"executor_id={metadata.executor_id} operation={exc.operation} "
                f"timeout_seconds={exc.timeoutSeconds}"
            )
            raise GRPCError(Status.UNAVAILABLE, str(exc)) from exc
        except Exception as exc:
            logger.exception(
                "ExecutorControlService Kubernetes status read failed "
                f"executor_id={metadata.executor_id}"
            )
            raise GRPCError(
                Status.INTERNAL,
                f"Kubernetes workload status read failed: {exc}",
            ) from exc

    async def _async_destroyWorkload(
        self,
        metadata: "_ExecutorMetadata",
    ) -> bool:
        """Tear down the Deployment. Returns whether metadata may be deleted.

        Metadata is the only record of what to clean up, so it survives a timeout
        or an API failure and the Destroy stays retryable. Deleting it first would
        turn a transient API failure into a permanent orphan.
        """
        # Bound before the try, for the same reason as in the status read: the
        # except clauses below name it.
        kubernetes_executor = _importKubernetesExecutorModule()
        executor = self._requireWorkloadExecutor(metadata)
        stateWriter = _ReconcileStateWriter(service=self, metadata=metadata)
        try:
            outcome = await executor.async_destroyWorkload(
                identity=self._buildWorkloadIdentity(metadata),
                snapshot=self._buildReconcileSnapshot(metadata),
                stateWriter=stateWriter,
            )
        except GRPCError:
            raise
        except kubernetes_executor.KubernetesApiTimeoutError as exc:
            # A timeout is retryable and carries no status: the call may or may
            # not have landed. UNAVAILABLE rather than INTERNAL so the caller
            # retries instead of treating it as a permanent server fault.
            logger.warning(
                "ExecutorControlService Kubernetes API timed out "
                f"executor_id={metadata.executor_id} operation={exc.operation} "
                f"timeout_seconds={exc.timeoutSeconds}"
            )
            raise GRPCError(Status.UNAVAILABLE, str(exc)) from exc
        except Exception as exc:
            logger.exception(
                "ExecutorControlService Kubernetes destroy failed "
                f"executor_id={metadata.executor_id}"
            )
            raise GRPCError(
                Status.INTERNAL,
                f"Kubernetes workload destroy failed: {exc}",
            ) from exc
        if outcome.orphanAtManagedName:
            # Distinct from a transient failure: this will refuse identically on
            # every retry until a human resolves it, because the object at the
            # managed name is not ours to delete (§7.8).
            structuredLogger.error(
                "ExecutorControlService Destroy refused: the resource at the "
                "managed name is not owned by this executor and was left "
                f"untouched executor_id={metadata.executor_id} "
                f"reason={outcome.message}",
                event="lumeflow.executor.destroy.orphan_at_managed_name",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
        elif not outcome.completed:
            logger.warning(
                "ExecutorControlService Kubernetes destroy incomplete; metadata "
                f"is retained executor_id={metadata.executor_id} "
                f"reason={outcome.message}"
            )
        return outcome.completed

    def _requireExecutor(self, metadata: "_ExecutorMetadata") -> Executor:
        if metadata.executor is None:
            raise GRPCError(Status.FAILED_PRECONDITION, "executor instance is not available.")
        return metadata.executor

    async def async_persistExecutorMetadata(
        self,
        *,
        executor_name: str,
        executor_type: int,
        serialized_executor: bytes,
        flow_job_id: uuid.UUID,
    ) -> uuid.UUID:
        logger.info(
            f"ExecutorControlService persist metadata begin executor_name={executor_name} "
            f"flow_job_id={flow_job_id}"
        )
        async def _attemptPersist() -> uuid.UUID:
            async with self._session_maker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as tx_ctx:
                    try:
                        row = (
                            await tx_ctx.session.execute(
                                insert(TabExecutors)
                                .values(
                                    flow_job_id=flow_job_id,
                                    name=executor_name,
                                    executor_type=str(executor_type),
                                    serialized_executor=serialized_executor,
                                )
                                .returning(TabExecutors.id)
                            )
                        ).one()
                    except IntegrityError:
                        logger.warning(
                            f"ExecutorControlService persist metadata duplicate executor_name={executor_name} "
                            f"flow_job_id={flow_job_id}"
                        )
                        existing = (
                            await tx_ctx.session.execute(
                                select(TabExecutors.id).where(
                                    TabExecutors.flow_job_id == flow_job_id,
                                    TabExecutors.name == executor_name,
                                )
                            )
                        ).one()
                        (executor_id,) = existing
                        return executor_id
                    except Exception as exc:
                        logger.exception(
                            f"ExecutorControlService persist metadata failed executor_name={executor_name} "
                            f"flow_job_id={flow_job_id}"
                        )
                        raise GRPCError(Status.INTERNAL, f"Failed to persist executor metadata: {exc}") from exc
            (executor_id,) = row
            return executor_id

        executor_id = await sqldb_utils.async_runWithSerializationRetries(
            _attemptPersist,
            is_retryable=sqldb_utils.isRetryableSerializationError,
        )
        logger.info(
            f"ExecutorControlService persist metadata done executor_name={executor_name} "
            f"executor_id={executor_id} flow_job_id={flow_job_id}"
        )
        return executor_id

    async def async_updateExecutorMetadataSnapshot(
        self,
        *,
        executor_id: uuid.UUID,
        snapshot: executor_control_service_pb2.ExecutorMetadata,
    ) -> None:
        logger.info(f"ExecutorControlService update metadata begin executor_id={executor_id}")

        async def _attemptUpdate() -> None:
            async with self._session_maker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as tx_ctx:
                    try:
                        await tx_ctx.session.execute(
                            update(TabExecutors)
                            .where(TabExecutors.id == executor_id)
                            .values(serialized_executor=snapshot.SerializeToString())
                        )
                    except Exception as exc:
                        logger.exception(
                            f"ExecutorControlService update metadata failed executor_id={executor_id}"
                        )
                        raise GRPCError(Status.INTERNAL, f"Failed to update executor metadata: {exc}") from exc

        await sqldb_utils.async_runWithSerializationRetries(
            _attemptUpdate,
            is_retryable=sqldb_utils.isRetryableSerializationError,
        )
        logger.info(f"ExecutorControlService update metadata done executor_id={executor_id}")

    async def async_deleteExecutorMetadata(self, *, executor_id: uuid.UUID) -> None:
        logger.info(f"ExecutorControlService delete metadata begin executor_id={executor_id}")
        async def _attemptDelete() -> None:
            async with self._session_maker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as tx_ctx:
                    try:
                        await tx_ctx.session.execute(
                            delete(TabExecutors).where(TabExecutors.id == executor_id)
                        )
                    except Exception as exc:
                        logger.exception(
                            f"ExecutorControlService delete metadata failed executor_id={executor_id}"
                        )
                        raise GRPCError(Status.INTERNAL, f"Failed to delete executor metadata: {exc}") from exc

        await sqldb_utils.async_runWithSerializationRetries(
            _attemptDelete,
            is_retryable=sqldb_utils.isRetryableSerializationError,
        )
        logger.info(f"ExecutorControlService delete metadata done executor_id={executor_id}")

    async def async_loadExecutorMetadata(self, executor_name: str) -> _ExecutorMetadata:
        # validate executor_name (non-empty)
        if not isinstance(executor_name, str) or not executor_name.strip():
            logger.warning("ExecutorControlService load metadata rejected empty executor_name")
            raise GRPCError(Status.INVALID_ARGUMENT, "executor_name must be provided.")
        logger.info(f"ExecutorControlService load metadata begin executor_name={executor_name}")
        # query TabExecutors by name
        async with self._session_maker() as session:
            stmt = select(TabExecutors).where(TabExecutors.name == executor_name)
            result = await session.execute(stmt)
            row = result.scalar_one_or_none()

        if row is None:
            logger.warning(
                f"ExecutorControlService load metadata executor not found executor_name={executor_name}"
            )
            raise GRPCError(Status.NOT_FOUND, "executor_name is not registered.")
        return await self._async_loadExecutorMetadataRow(row)

    async def async_loadExecutorMetadataForFlowJob(
        self,
        *,
        executor_name: str,
        flow_job_id: str,
    ) -> _ExecutorMetadata:
        if not isinstance(executor_name, str) or not executor_name.strip():
            logger.warning("ExecutorControlService load metadata rejected empty executor_name")
            raise GRPCError(Status.INVALID_ARGUMENT, "executor_name must be provided.")
        try:
            flowJobUuid = uuid.UUID(flow_job_id)
        except ValueError as exc:
            raise GRPCError(Status.INVALID_ARGUMENT, "job_id must be a valid UUID.") from exc

        async with self._session_maker() as session:
            stmt = select(TabExecutors).where(
                TabExecutors.name == executor_name,
                TabExecutors.flow_job_id == flowJobUuid,
            )
            result = await session.execute(stmt)
            row = result.scalar_one_or_none()

        if row is None:
            raise GRPCError(Status.NOT_FOUND, "executor_name is not registered for job_id.")
        return await self._async_loadExecutorMetadataRow(row)

    async def async_loadExecutorMetadataByExecutorId(
        self,
        executor_id: str,
    ) -> _ExecutorMetadata:
        if not isinstance(executor_id, str) or not executor_id.strip():
            raise GRPCError(Status.INVALID_ARGUMENT, "executor_id must be provided.")
        try:
            executorUuid = uuid.UUID(executor_id)
        except ValueError as exc:
            raise GRPCError(Status.INVALID_ARGUMENT, "executor_id must be a valid UUID.") from exc

        async with self._session_maker() as session:
            stmt = select(TabExecutors).where(TabExecutors.id == executorUuid)
            result = await session.execute(stmt)
            row = result.scalar_one_or_none()

        if row is None:
            raise GRPCError(Status.NOT_FOUND, "executor_id is not registered.")
        return await self._async_loadExecutorMetadataRow(row)

    async def _async_loadExecutorMetadataRow(self, row) -> _ExecutorMetadata:
        stored_name = row.name or ""
        cached = self._executorMetadata.get(str(row.id))
        if cached is not None:
            return cached

        raw_executor_type = getattr(row, "executor_type", "") or ""
        if isinstance(raw_executor_type, str) and raw_executor_type.isdigit():
            executor_type = int(raw_executor_type)
        elif raw_executor_type:
            executor_type = self._parseExecutorType(raw_executor_type)
        else:
            executor_type = self.getExecutorType()
        expected_executor_type = self.getExecutorType()
        if executor_type != expected_executor_type:
            logger.warning(
                f"ExecutorControlService metadata type mismatch executor_name={stored_name} "
                f"stored_executor_type={executor_type} "
                f"expected_executor_type={expected_executor_type}"
            )
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "stored executor_type does not match the configured controller.",
            )
        snapshot = self._parseExecutorSnapshot(getattr(row, "serialized_executor", b"") or b"")
        controllerConfig = self._buildControllerConfig()
        executor = await self._controller.async_createExecutor(
            stored_name,
            executor_config=self._buildExecutorConfig(
                controllerConfig=controllerConfig,
                jobId=snapshot.job_id or None,
            ),
        )
        # reconstruct metadata
        metadata = _ExecutorMetadata(
            executor_id=str(row.id),
            executor_name=stored_name,
            executor_type=executor_type,
            executor=executor,
            job_id=snapshot.job_id or None,
            runtimeIdentity=_cloneRuntimeIdentity(getattr(snapshot, "runtime_identity", None)),
            # Restart recovery reads these back rather than scanning the cluster.
            # Without them a reloaded row would land on RECONCILE_UNKNOWN and an
            # interrupted Destroy would be re-diagnosed as a launch that never ran.
            reconcileState=int(snapshot.reconcile_state),
            kubernetesNamespace=snapshot.kubernetes_resource.namespace,
            kubernetesDeploymentName=snapshot.kubernetes_resource.deployment_name,
            canonicalSpecHash=snapshot.canonical_spec_hash,
        )
        self._cacheExecutorMetadata(metadata)
        if metadata.job_id:
            self._jobExecutors[metadata.job_id] = metadata.executor_id
        logger.info(
            f"ExecutorControlService load metadata done executor_name={stored_name} "
            f"executor_id={metadata.executor_id}"
        )
        return metadata


@dataclass
class _ExecutorMetadata:
    executor_id: str
    executor_name: str
    executor_type: int
    executor: Executor | None = None
    job_id: Optional[str] = None
    runtimeIdentity: executor_control_service_pb2.OperatorRuntimeIdentity = field(
        default_factory=executor_control_service_pb2.OperatorRuntimeIdentity
    )
    # Kubernetes reconciliation state. RECONCILE_UNKNOWN is the correct value for
    # every other backend and for a Kubernetes executor that was created and
    # never launched, so no branch is needed to initialize it.
    reconcileState: int = executor_control_service_pb2.RECONCILE_UNKNOWN
    kubernetesNamespace: str = ""
    kubernetesDeploymentName: str = ""
    canonicalSpecHash: str = ""
