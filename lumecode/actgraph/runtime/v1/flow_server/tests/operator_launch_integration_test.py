import asyncio
import base64
from collections import defaultdict
from dataclasses import dataclass
import unittest
import uuid

from grpclib import GRPCError
from grpclib.const import Status
from sqlalchemy import func, select, text

from lumecode.crdb.schemas.flow.db_orm_models import (
    TabDagOperators,
    TabExecutors,
    TabFlowJobs,
    TabNodes,
    TabOperatorInstances,
)
from lumecode.base.python.net.retry_until_ready import (
    RetryUntilReady,
    RetryUntilReadyConfig,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server import flow_server as flow_server_module
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_pb2, opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_server_substrate as opnet_server_module
from lumecode.actgraph.runtime.v1.flow_server.tests import flow_server_test as flow_server_test_module


def setUpModule() -> None:
    flow_server_test_module.setUpModule()


def tearDownModule() -> None:
    flow_server_test_module.tearDownModule()


@dataclass(frozen=True)
class _PlannedNodeStatus:
    status: int
    detailMessage: str = ""
    hasHeartbeat: bool = True
    statusSource: int = opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PAYLOAD


class _StatefulExecutorControlClient:
    def __init__(
        self,
        realClient,
        *,
        launchDelaySeconds: float = 0.0,
    ) -> None:
        self._realClient = realClient
        self._launchDelaySeconds = launchDelaySeconds
        self.createRequests: list[executor_control_service_pb2.CreateRequest] = []
        self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []
        self.destroyRequests: list[executor_control_service_pb2.DestroyRequest] = []
        self.executorIdByName: dict[str, str] = {}
        self.executorNameById: dict[str, str] = {}
        self.activeLaunches = 0
        self.maxActiveLaunches = 0

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def Create(self, request):
        recorded = executor_control_service_pb2.CreateRequest()
        recorded.CopyFrom(request)
        self.createRequests.append(recorded)
        response = await self._realClient.Create(request)
        self.executorIdByName[request.executor_name] = response.executor_id
        self.executorNameById[response.executor_id] = request.executor_name
        return response

    async def Launch(self, request):
        recorded = executor_control_service_pb2.LaunchRequest()
        recorded.CopyFrom(request)
        self.launchRequests.append(recorded)
        self.activeLaunches += 1
        self.maxActiveLaunches = max(self.maxActiveLaunches, self.activeLaunches)
        try:
            if self._launchDelaySeconds > 0.0:
                await asyncio.sleep(self._launchDelaySeconds)
        finally:
            self.activeLaunches -= 1
        return executor_control_service_pb2.LaunchResponse(
            job_id=request.executor_id,
            status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        )

    async def Destroy(self, request):
        recorded = executor_control_service_pb2.DestroyRequest()
        recorded.CopyFrom(request)
        self.destroyRequests.append(recorded)
        return await self._realClient.Destroy(request)


class _StatefulOpNetManagerClient:
    def __init__(
        self,
        realClient,
        *,
        statusPlanByPhysicalName: dict[str, list[_PlannedNodeStatus]] | None = None,
    ) -> None:
        self._realClient = realClient
        self._statusPlanByPhysicalName = {
            name: list(plan)
            for name, plan in (statusPlanByPhysicalName or {}).items()
        }
        self._statusRequestCountByPhysicalName: defaultdict[str, int] = defaultdict(int)
        self.nodeIdByName: dict[str, str] = {}
        self.nodeNameById: dict[str, str] = {}
        self.createNodeRequests: list[opnet_controller_pb2.OpNetCreateNodesRequest] = []
        self.deleteNodeRequests: list[opnet_controller_pb2.OpNetDeleteNodesRequest] = []
        # What the real manager answered: the token CreateNodes returned for
        # each node, and every GetNodeBindToken request with the token served.
        self.createdTokenByNodeId: dict[str, str] = {}
        self.getNodeBindTokenRequests: list[opnet_controller_pb2.OpNetGetNodeBindTokenRequest] = []
        self.servedTokenByNodeId: dict[str, str] = {}

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def CreateNodes(self, request):
        recorded = opnet_controller_pb2.OpNetCreateNodesRequest()
        recorded.CopyFrom(request)
        self.createNodeRequests.append(recorded)
        response = await self._realClient.CreateNodes(request)
        for nodeSpec, nodeId in zip(request.nodes, response.node_ids, strict=True):
            self.nodeIdByName[nodeSpec.name] = nodeId
            self.nodeNameById[nodeId] = nodeSpec.name
        for entry in response.node_bind_tokens:
            self.createdTokenByNodeId[entry.node_id] = entry.node_bind_token
        return response

    def _recordGetNodeBindToken(self, request) -> None:
        recorded = opnet_controller_pb2.OpNetGetNodeBindTokenRequest()
        recorded.CopyFrom(request)
        self.getNodeBindTokenRequests.append(recorded)

    async def GetNodeBindToken(self, request):
        self._recordGetNodeBindToken(request)
        response = await self._realClient.GetNodeBindToken(request)
        self.servedTokenByNodeId[request.node_id] = response.node_bind_token
        return response

    async def DeleteNodes(self, request):
        recorded = opnet_controller_pb2.OpNetDeleteNodesRequest()
        recorded.CopyFrom(request)
        self.deleteNodeRequests.append(recorded)
        return await self._realClient.DeleteNodes(request)

    async def GetNodeStatuses(self, request):
        response = opnet_controller_pb2.OpNetGetNodeStatusesResponse()
        for nodeId in request.node_ids:
            physicalName = self.nodeNameById.get(nodeId, "")
            plan = self._statusPlanByPhysicalName.get(physicalName)
            if not plan:
                plannedStatus = _PlannedNodeStatus(status=opnet_types_pb2.RUNNING)
            else:
                requestCount = self._statusRequestCountByPhysicalName[physicalName]
                plannedStatus = plan[min(requestCount, len(plan) - 1)]
                self._statusRequestCountByPhysicalName[physicalName] += 1
            response.entries.add(
                node_id=nodeId,
                status=plannedStatus.status,
                has_heartbeat=plannedStatus.hasHeartbeat,
                detail_message=plannedStatus.detailMessage,
                status_source=plannedStatus.statusSource,
            )
        return response


class _EmptyNodeBindTokenOpNetManagerClient(_StatefulOpNetManagerClient):
    """Answers `GetNodeBindToken` OK with no token; everything else goes to the
    real manager. The real manager never answers that way (it raises INTERNAL
    when the substrate returns no token), so Flow Server's empty-answer guard
    has no real trigger: this fake exists for that one test."""

    async def GetNodeBindToken(self, request):
        self._recordGetNodeBindToken(request)
        return opnet_controller_pb2.OpNetGetNodeBindTokenResponse()


class OperatorLaunchIntegrationTests(flow_server_test_module.FlowServerCreateFlowJobTests):
    def _buildSerializedThreeOperatorDag(self) -> str:
        dag = dag_pb2.Dag()
        dag.name = "three-operator-dag"
        dag.graph_type = dag_pb2.GraphType.ASYNC
        payloadType = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url="lumecode.test.Message",
        )
        source = dag.operators.add()
        source.name = "source"
        source.image_url = "image://source"
        sourceInjectPort = source.ports.add()
        sourceInjectPort.name = "inject-in"
        sourceInjectPort.direction = dag_pb2.Port.INGRESS
        sourceInjectPort.payload_type.CopyFrom(payloadType)
        sourceOutPort = source.ports.add()
        sourceOutPort.name = "out"
        sourceOutPort.direction = dag_pb2.Port.EGRESS
        sourceOutPort.payload_type.CopyFrom(payloadType)

        middle = dag.operators.add()
        middle.name = "middle"
        middle.image_url = "image://middle"
        middleInPort = middle.ports.add()
        middleInPort.name = "in"
        middleInPort.direction = dag_pb2.Port.INGRESS
        middleInPort.payload_type.CopyFrom(payloadType)
        middleOutPort = middle.ports.add()
        middleOutPort.name = "out"
        middleOutPort.direction = dag_pb2.Port.EGRESS
        middleOutPort.payload_type.CopyFrom(payloadType)

        sink = dag.operators.add()
        sink.name = "sink"
        sink.image_url = "image://sink"
        sinkInPort = sink.ports.add()
        sinkInPort.name = "in"
        sinkInPort.direction = dag_pb2.Port.INGRESS
        sinkInPort.payload_type.CopyFrom(payloadType)

        injectLink = dag.links.add()
        injectLink.name = "inject-link"
        injectLink.link_type = dag_pb2.Link.ASYNC_INJECTOR
        injectLink.ingress_operator = source.name
        injectLink.ingress_port = sourceInjectPort.name
        injectLink.payload_type.CopyFrom(payloadType)

        sourceToMiddle = dag.links.add()
        sourceToMiddle.name = "source-to-middle"
        sourceToMiddle.link_type = dag_pb2.Link.REGULAR
        sourceToMiddle.egress_endpoints.add(port={"operator": source.name, "port": sourceOutPort.name})
        sourceToMiddle.ingress_operator = middle.name
        sourceToMiddle.ingress_port = middleInPort.name
        sourceToMiddle.payload_type.CopyFrom(payloadType)

        middleToSink = dag.links.add()
        middleToSink.name = "middle-to-sink"
        middleToSink.link_type = dag_pb2.Link.REGULAR
        middleToSink.egress_endpoints.add(port={"operator": middle.name, "port": middleOutPort.name})
        middleToSink.ingress_operator = sink.name
        middleToSink.ingress_port = sinkInPort.name
        middleToSink.payload_type.CopyFrom(payloadType)

        dag.dag_ingress.operator = source.name
        dag.dag_ingress.port = sourceInjectPort.name
        return base64.b64encode(dag.SerializeToString()).decode("ascii")

    async def _async_getInstanceSnapshot(
        self,
        *,
        jobId: uuid.UUID,
        operatorName: str,
        slotIndex: int = 0,
    ) -> tuple[int, str, uuid.UUID, uuid.UUID]:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabOperatorInstances.attempt,
                        TabNodes.name,
                        TabOperatorInstances.node_id,
                        TabOperatorInstances.executor_id,
                    )
                    .join(TabDagOperators, TabOperatorInstances.operator_id == TabDagOperators.id)
                    .join(TabNodes, TabNodes.id == TabOperatorInstances.node_id)
                    .where(TabDagOperators.flow_job_id == jobId)
                    .where(TabDagOperators.name == operatorName)
                    .where(TabOperatorInstances.slot_index == slotIndex)
                )
            ).one()
        attempt, physicalName, nodeId, executorId = row
        return attempt, physicalName, nodeId, executorId

    async def _async_getNodeCount(self, *, nodeId: uuid.UUID) -> int:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count()).select_from(TabNodes).where(TabNodes.id == nodeId)
                )
            ).scalar_one()

    async def _async_getExecutorCount(self, *, executorId: uuid.UUID) -> int:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count()).select_from(TabExecutors).where(TabExecutors.id == executorId)
                )
            ).scalar_one()

    async def test_startJobRetriesLaunchFailureByReplacingLogicalInstance(self) -> None:
        opnetClient = _StatefulOpNetManagerClient(
            self._opnet_manager_client,
            statusPlanByPhysicalName={
                "producer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)],
                "producer-0-attempt-2": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
                "consumer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
            },
        )
        executorClient = _StatefulExecutorControlClient(self._executor_control_client)
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={
                "max_launch_attempts": 2,
                "replacement_backoff_ms": 0,
            },
        )
        creator = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        self.assertEqual(await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED)

        originalAttempt, originalPhysicalName, originalNodeId, originalExecutorId = await self._async_getInstanceSnapshot(
            jobId=jobId,
            operatorName="producer",
        )
        self.assertEqual(originalAttempt, 1)
        self.assertEqual(originalPhysicalName, "producer-0-attempt-1")

        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )

        response = await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))

        producerAttempt, producerPhysicalName, producerNodeId, producerExecutorId = await self._async_getInstanceSnapshot(
            jobId=jobId,
            operatorName="producer",
        )
        consumerAttempt, consumerPhysicalName, _, _ = await self._async_getInstanceSnapshot(
            jobId=jobId,
            operatorName="consumer",
        )
        self.assertEqual(producerAttempt, 2)
        self.assertEqual(producerPhysicalName, "producer-0-attempt-2")
        self.assertNotEqual(producerNodeId, originalNodeId)
        self.assertNotEqual(producerExecutorId, originalExecutorId)
        self.assertEqual(consumerAttempt, 1)
        self.assertEqual(consumerPhysicalName, "consumer-0-attempt-1")
        self.assertEqual(await self._async_getNodeCount(nodeId=originalNodeId), 0)
        self.assertEqual(await self._async_getExecutorCount(executorId=originalExecutorId), 0)
        self.assertIn(str(originalNodeId), opnetClient.deleteNodeRequests[0].node_ids)
        self.assertIn(str(originalExecutorId), [request.executor_id for request in executorClient.destroyRequests])
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")
        # Every node, the replacement included, names its logical operator so
        # the OpNet server binds it to that operator's Promise namespace.
        self.assertEqual(
            sorted(
                (spec.name, spec.logical_operator_name)
                for request in opnetClient.createNodeRequests
                for spec in request.nodes
            ),
            [
                ("consumer-0-attempt-1", "consumer"),
                ("producer-0-attempt-1", "producer"),
                ("producer-0-attempt-2", "producer"),
            ],
        )

    async def test_startJobCopiesKvStoresIntoEveryNodeOfTheOperator(self) -> None:
        # Dataflow model §6.1: the DAG operator's declared KV stores reach the
        # node spec of every replica, the replacement after a launch failure
        # included, so Connect can return them to the node's sidecar.
        dag = dag_pb2.Dag()
        dag.ParseFromString(base64.b64decode(self._buildSerializedDagWithLink()))
        producer = next(operator for operator in dag.operators if operator.name == "producer")
        producer.kv_stores.extend(["checkpoints", "threads"])
        opnetClient = _StatefulOpNetManagerClient(
            self._opnet_manager_client,
            statusPlanByPhysicalName={
                "producer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)],
                "producer-0-attempt-2": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
                "consumer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
            },
        )
        executorClient = _StatefulExecutorControlClient(self._executor_control_client)
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=base64.b64encode(dag.SerializeToString()).decode("ascii"),
            startup_policy={
                "max_launch_attempts": 2,
                "replacement_backoff_ms": 0,
            },
        )
        creator = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        self.assertEqual(await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        response = await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))

        self.assertEqual(
            sorted(
                (spec.name, tuple(spec.kv_stores))
                for request in opnetClient.createNodeRequests
                for spec in request.nodes
            ),
            [
                ("consumer-0-attempt-1", ()),
                ("producer-0-attempt-1", ("checkpoints", "threads")),
                ("producer-0-attempt-2", ("checkpoints", "threads")),
            ],
        )

    async def test_startJobRetriesProcessCrashDuringStartupByReplacingLogicalInstance(self) -> None:
        opnetClient = _StatefulOpNetManagerClient(
            self._opnet_manager_client,
            statusPlanByPhysicalName={
                "producer-0-attempt-1": [
                    _PlannedNodeStatus(
                        status=opnet_types_pb2.PROCESS_CRASHED,
                        detailMessage="operator container stopped status=exited exit_code=137",
                    )
                ],
                "producer-0-attempt-2": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
                "consumer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
            },
        )
        executorClient = _StatefulExecutorControlClient(self._executor_control_client)
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={
                "max_launch_attempts": 2,
                "replacement_backoff_ms": 0,
            },
        )
        creator = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        self.assertEqual(await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED)

        originalAttempt, _, originalNodeId, originalExecutorId = await self._async_getInstanceSnapshot(
            jobId=jobId,
            operatorName="producer",
        )
        self.assertEqual(originalAttempt, 1)

        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )

        response = await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))

        producerAttempt, producerPhysicalName, _, producerExecutorId = await self._async_getInstanceSnapshot(
            jobId=jobId,
            operatorName="producer",
        )
        self.assertEqual(producerAttempt, 2)
        self.assertEqual(producerPhysicalName, "producer-0-attempt-2")
        self.assertNotEqual(producerExecutorId, originalExecutorId)
        self.assertEqual(await self._async_getNodeCount(nodeId=originalNodeId), 0)
        self.assertIn(str(originalExecutorId), [request.executor_id for request in executorClient.destroyRequests])
        self.assertEqual(len(executorClient.launchRequests), 3)
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")

    async def test_startJobFailsAfterLaunchRetryBudgetExhausted(self) -> None:
        opnetClient = _StatefulOpNetManagerClient(
            self._opnet_manager_client,
            statusPlanByPhysicalName={
                "producer-0-attempt-1": [
                    _PlannedNodeStatus(
                        status=opnet_types_pb2.PROCESS_CRASHED,
                        detailMessage="operator container stopped status=exited exit_code=137",
                    )
                ],
                "producer-0-attempt-2": [
                    _PlannedNodeStatus(
                        status=opnet_types_pb2.PROCESS_CRASHED,
                        detailMessage="operator container stopped status=exited exit_code=137",
                    )
                ],
                "consumer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
            },
        )
        executorClient = _StatefulExecutorControlClient(self._executor_control_client)
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={
                "max_launch_attempts": 2,
                "replacement_backoff_ms": 0,
            },
        )
        creator = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        self.assertEqual(await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED)

        _, _, originalNodeId, originalExecutorId = await self._async_getInstanceSnapshot(
            jobId=jobId,
            operatorName="producer",
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )

        with self.assertRaises(GRPCError) as ctx:
            await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("operator=producer", ctx.exception.message)
        self.assertIn("attempt=2", ctx.exception.message)
        self.assertIn("PROCESS_CRASHED", ctx.exception.message)
        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        terminationReason = await self._async_getTerminationReason(jobId)
        self.assertIsNotNone(terminationReason)
        self.assertIn("operator=producer", terminationReason)
        self.assertIn("attempt=2", terminationReason)
        self.assertIn("PROCESS_CRASHED", terminationReason)
        self.assertEqual(await self._async_getNodeCount(nodeId=originalNodeId), 0)
        self.assertIn(str(originalExecutorId), [request.executor_id for request in executorClient.destroyRequests])

    async def test_startJobLaunchesAcrossDagLevelsConcurrently(self) -> None:
        opnetClient = _StatefulOpNetManagerClient(
            self._opnet_manager_client,
            statusPlanByPhysicalName={
                "source-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
                "middle-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
                "sink-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
            },
        )
        executorClient = _StatefulExecutorControlClient(
            self._executor_control_client,
            launchDelaySeconds=0.05,
        )
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedThreeOperatorDag(),
            startup_policy={
                "max_concurrent_launches": 3,
                "max_launch_attempts": 1,
            },
        )
        creator = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        self.assertEqual(await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED)
        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )

        response = await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))
        self.assertEqual(len(executorClient.launchRequests), 3)
        self.assertGreaterEqual(executorClient.maxActiveLaunches, 2)
        launchedExecutorNames = {
            executorClient.executorNameById[request.executor_id]
            for request in executorClient.launchRequests
        }
        self.assertEqual(
            launchedExecutorNames,
            {"source-0-attempt-1", "middle-0-attempt-1", "sink-0-attempt-1"},
        )
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")

    # --- node bind tokens (substrate design §16, execution design §10.6) -----

    async def _async_flowDbRowsAsText(self) -> list[str]:
        """Every row of every Flow DB table, as PostgreSQL renders it to text.

        A generic read -- the catalog and a row-to-text cast -- rather than one
        ORM query per model, so a column added later is covered without anyone
        remembering to add it here.
        """
        async with self.Session() as session:
            tableNames = (
                await session.execute(
                    text(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"
                    )
                )
            ).scalars().all()
            self.assertIn("tab_operator_instances", tableNames)
            rows: list[str] = []
            for tableName in tableNames:
                rows.extend(
                    (
                        await session.execute(
                            text(f'SELECT CAST(t AS text) FROM public."{tableName}" AS t')
                        )
                    ).scalars().all()
                )
        return rows

    def _assertTokenNeverLeaked(
        self,
        *,
        tokens: list[str],
        records: list,
        rows: list[str],
    ) -> None:
        self.assertTrue(rows)
        self.assertTrue(records)
        for token in tokens:
            encodings = (token, token.encode("utf-8").hex())
            for row in rows:
                for encoded in encodings:
                    self.assertNotIn(encoded, row, "a node bind token was persisted")
            for record in records:
                rendered = " ".join(
                    [record.getMessage(), *(str(value) for value in record.__dict__.values())]
                )
                self.assertNotIn(token, rendered, "a node bind token was logged")

    async def test_startJobLaunchesEachNodeWithItsOwnBindTokenAndNeverPersistsIt(
        self,
    ) -> None:
        opnetClient = _StatefulOpNetManagerClient(self._opnet_manager_client)
        executorClient = _StatefulExecutorControlClient(self._executor_control_client)
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
        )
        with self.assertLogs(level="DEBUG") as captured:
            creator = self._buildFlowServer(
                enableCreateLoop=False,
                opnet_manager_client=opnetClient,
                executor_control_client=executorClient,
            )
            self.assertEqual(
                await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED
            )
            # A separate StartJob, as in production: the process that created
            # the nodes is not the one holding their tokens now.
            server = self._buildFlowServer(
                enableCreateLoop=False,
                opnet_manager_client=opnetClient,
                executor_control_client=executorClient,
            )
            response = await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(response, flow_server_pb2.StartJobResponse(job_id=str(jobId)))

        _, _, producerNodeId, _ = await self._async_getInstanceSnapshot(
            jobId=jobId, operatorName="producer"
        )
        _, _, consumerNodeId, _ = await self._async_getInstanceSnapshot(
            jobId=jobId, operatorName="consumer"
        )
        nodeIds = {str(producerNodeId), str(consumerNodeId)}
        self.assertEqual(len(executorClient.launchRequests), 2)
        launchedTokenByNode = {
            request.workload.runtime_identity.instance_id: request.workload.node_bind_token
            for request in executorClient.launchRequests
        }
        self.assertEqual(set(launchedTokenByNode), nodeIds)
        # Each launch carries the token the real manager served for its node,
        # the same one its CreateNodes returned.
        for nodeId, token in launchedTokenByNode.items():
            self.assertTrue(token)
            self.assertEqual(token, opnetClient.servedTokenByNodeId[nodeId])
            self.assertEqual(token, opnetClient.createdTokenByNodeId[nodeId])
        self.assertEqual(len(set(launchedTokenByNode.values())), 2)
        # Fetched from the manager for exactly these nodes, in this cluster.
        self.assertEqual(
            sorted(request.node_id for request in opnetClient.getNodeBindTokenRequests),
            sorted(nodeIds),
        )
        for request in opnetClient.getNodeBindTokenRequests:
            self.assertEqual(request.cluster_id, str(self.cluster_id))
            self.assertEqual(request.usecase, "OPERATORS")
        # In its own field only.
        for request in executorClient.launchRequests:
            workload = request.workload
            for container in (workload.operator_container, workload.sidecar_container):
                self.assertNotIn(workload.node_bind_token, " ".join(container.argv))
                self.assertNotIn(workload.node_bind_token, " ".join(container.env.values()))

        self._assertTokenNeverLeaked(
            tokens=list(launchedTokenByNode.values()),
            records=captured.records,
            rows=await self._async_flowDbRowsAsText(),
        )

    async def test_aReplacementNodeIsLaunchedWithTheTokenCreateNodesReturned(
        self,
    ) -> None:
        opnetClient = _StatefulOpNetManagerClient(
            self._opnet_manager_client,
            statusPlanByPhysicalName={
                "producer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)],
                "producer-0-attempt-2": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
                "consumer-0-attempt-1": [_PlannedNodeStatus(status=opnet_types_pb2.RUNNING)],
            },
        )
        executorClient = _StatefulExecutorControlClient(self._executor_control_client)
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 2, "replacement_backoff_ms": 0},
        )
        creator = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        self.assertEqual(
            await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        with self.assertLogs(level="DEBUG") as captured:
            await self._async_callStartJob(server=server, jobId=jobId)

        _, physicalName, replacementNodeId, _ = await self._async_getInstanceSnapshot(
            jobId=jobId, operatorName="producer"
        )
        self.assertEqual(physicalName, "producer-0-attempt-2")
        replacementLaunch = executorClient.launchRequests[-1]
        self.assertEqual(
            replacementLaunch.workload.runtime_identity.instance_id, str(replacementNodeId)
        )
        self.assertTrue(replacementLaunch.workload.node_bind_token)
        self.assertEqual(
            replacementLaunch.workload.node_bind_token,
            opnetClient.createdTokenByNodeId[str(replacementNodeId)],
        )
        # Taken from the CreateNodes answer this process holds, not fetched.
        self.assertNotIn(
            str(replacementNodeId),
            [request.node_id for request in opnetClient.getNodeBindTokenRequests],
        )
        self._assertTokenNeverLeaked(
            tokens=[request.workload.node_bind_token for request in executorClient.launchRequests],
            records=captured.records,
            rows=await self._async_flowDbRowsAsText(),
        )

    async def _async_startJobWhileTheManagerRefusesTheToken(
        self,
        *,
        program,
        retryDeadlineSeconds: float | None = None,
        opnetClientClass: type[_StatefulOpNetManagerClient] = _StatefulOpNetManagerClient,
    ):
        """CreateFlowJob normally, then StartJob with `GetNodeBindToken` failing.

        `program(opnetClient)` runs between the two and makes the manager
        refuse. Returns the StartJob error, the job id, the OpNet client and the
        log records captured around StartJob.
        """
        opnetClient = opnetClientClass(self._opnet_manager_client)
        executorClient = _StatefulExecutorControlClient(self._executor_control_client)
        jobId = await self._async_insertJob(
            status="SUBMITTED",
            last_action_ts=func.now() - text("INTERVAL '120 seconds'"),
            serialized_dag=self._buildSerializedDagWithLink(),
            startup_policy={"max_launch_attempts": 2, "replacement_backoff_ms": 0},
        )
        creator = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        self.assertEqual(
            await creator.async_createFlowJob(jobId), flow_server_pb2.JOB_STATUS_CREATED
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )
        if retryDeadlineSeconds is not None:
            # The dependency retry's deadline, shortened to the caller's value
            # (3.0 s in the UNAVAILABLE test: longer than one manager call,
            # which spends about 2.25 s on its own substrate retries, so the
            # node is asked again); classification is the production one.
            server._dependencyRetry = RetryUntilReady(
                config=RetryUntilReadyConfig(
                    backoffMs=10, deadlineSeconds=retryDeadlineSeconds
                ),
                isRetryableError=flow_server_module._isRetryableDependencyError,
            )
        program(opnetClient)
        createNodeCountBefore = len(opnetClient.createNodeRequests)
        with self.assertLogs(level="DEBUG") as captured:
            with self.assertRaises(GRPCError) as ctx:
                await self._async_callStartJob(server=server, jobId=jobId)
        # No replacement node was created: the refusal is not a startup
        # failure the retry loop replaces, it fails the start.
        self.assertEqual(len(opnetClient.createNodeRequests), createNodeCountBefore)
        self.assertEqual(executorClient.launchRequests, [])
        return ctx.exception, jobId, opnetClient, captured.records

    async def _async_assertRefusalLogsNameTheNodeAndNoToken(
        self, *, records, opnetClient
    ) -> None:
        refusalLines = [
            record.getMessage()
            for record in records
            if "node bind token" in record.getMessage()
        ]
        self.assertTrue(refusalLines)
        requestedNodeIds = {request.node_id for request in opnetClient.getNodeBindTokenRequests}
        for line in refusalLines:
            self.assertTrue(
                any(f"node_id={nodeId}" in line for nodeId in requestedNodeIds), line
            )
        self.assertTrue(opnetClient.createdTokenByNodeId)
        self._assertTokenNeverLeaked(
            tokens=list(opnetClient.createdTokenByNodeId.values()),
            records=records,
            rows=await self._async_flowDbRowsAsText(),
        )

    async def test_aManagerThatStaysUnavailablePastTheDeadlineFailsTheStart(self) -> None:
        substrate = self._substrate_manager_service

        def program(opnetClient):
            # The substrate manager has no leader: the real OpNet manager
            # retries it, then answers UNAVAILABLE.
            del opnetClient
            substrate._handleGetNodeBindToken = lambda request: (
                opnet_server_module.opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse(
                    result=substrate._buildResult(
                        opnet_server_module.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
                        "write requires leader",
                    )
                )
            )

        # Longer than one manager call, which spends its own substrate retries
        # (about 2.25 s) before answering, so Flow Server asks again.
        error, jobId, opnetClient, records = (
            await self._async_startJobWhileTheManagerRefusesTheToken(
                program=program, retryDeadlineSeconds=3.0
            )
        )
        self.assertEqual(error.status, Status.UNAVAILABLE)
        self.assertIn("not ready to issue the bind token", error.message)
        # Retried until the deadline, not once: the nodes are asked
        # concurrently, so the total count proves nothing; one node must have
        # been asked more than once.
        requestCountByNode: dict[str, int] = defaultdict(int)
        for request in opnetClient.getNodeBindTokenRequests:
            requestCountByNode[request.node_id] += 1
        self.assertGreater(max(requestCountByNode.values(), default=0), 1, requestCountByNode)
        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        await self._async_assertRefusalLogsNameTheNodeAndNoToken(
            records=records, opnetClient=opnetClient
        )

    async def test_anEmptyTokenFromTheManagerFailsTheStartAsAPrecondition(self) -> None:
        error, jobId, opnetClient, records = (
            await self._async_startJobWhileTheManagerRefusesTheToken(
                program=lambda opnetClient: None,
                opnetClientClass=_EmptyNodeBindTokenOpNetManagerClient,
            )
        )
        self.assertEqual(error.status, Status.FAILED_PRECONDITION)
        self.assertIn("OpNet manager returned no bind token for operator", error.message)
        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        await self._async_assertRefusalLogsNameTheNodeAndNoToken(
            records=records, opnetClient=opnetClient
        )

    async def test_aNotFoundFromTheManagerIsPassedThroughAndFailsTheStart(self) -> None:
        substrate = self._substrate_manager_service

        def program(opnetClient):
            # The substrate no longer knows the operator nodes: the real OpNet
            # manager's fetch is refused NOT_FOUND.
            for nodeId in opnetClient.nodeNameById:
                substrate._nodeIds.discard(nodeId)

        error, jobId, opnetClient, records = (
            await self._async_startJobWhileTheManagerRefusesTheToken(program=program)
        )
        self.assertEqual(error.status, Status.NOT_FOUND)
        self.assertEqual(error.message, "GetNodeBindToken failed in substrate manager.")
        # Not retryable: asked once per node that was tried.
        self.assertGreaterEqual(len(opnetClient.getNodeBindTokenRequests), 1)
        self.assertLessEqual(len(opnetClient.getNodeBindTokenRequests), 2)
        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        await self._async_assertRefusalLogsNameTheNodeAndNoToken(
            records=records, opnetClient=opnetClient
        )


def load_tests(loader, tests, pattern):
    del tests, pattern
    suite = unittest.TestSuite()
    for testName in (
        "test_startJobRetriesLaunchFailureByReplacingLogicalInstance",
        "test_startJobRetriesProcessCrashDuringStartupByReplacingLogicalInstance",
        "test_startJobFailsAfterLaunchRetryBudgetExhausted",
        "test_startJobLaunchesAcrossDagLevelsConcurrently",
        "test_startJobLaunchesEachNodeWithItsOwnBindTokenAndNeverPersistsIt",
        "test_aReplacementNodeIsLaunchedWithTheTokenCreateNodesReturned",
        "test_aManagerThatStaysUnavailablePastTheDeadlineFailsTheStart",
        "test_anEmptyTokenFromTheManagerFailsTheStartAsAPrecondition",
        "test_aNotFoundFromTheManagerIsPassedThroughAndFailsTheStart",
    ):
        suite.addTest(OperatorLaunchIntegrationTests(testName))
    return suite


if __name__ == "__main__":
    unittest.main()
