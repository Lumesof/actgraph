"""Integration test for operator placement, submission to rendered Pod.

Covers: a submitted job -> the Security Controller's admission and identity
resolution -> the typed operator workload's `kubernetes_placement` -> the Pod
the real Deployment builder renders, for each provider's placement settings
(cluster shapes design sections 6.3 and 8; operator execution design §14.4).

The pool placement is retired (cluster shapes design section 9): every operator
Pod is placed by the operator class on every provider. The file, class and
target keep their node-pool names from the pool placement they once covered.

No live cluster is required. A disposable in-memory instance of the flow
schema's own engine -- PostgreSQL, which is the flow schema's dialect -- stands
behind it, so SubmitJob really writes the job row.

The job is submitted the way a real submitter submits one: with no id at all --
the flow database generates it -- and with a capability token bound to the exact
DAG bytes the request carries, a real token from the real minter admitted by a
real Security Controller behind `SecurityControllerHarness`. With the harness
the workload this test inspects is the one a Kubernetes cluster would receive:
identity placement resolved from the real admission API, and the provider
placement alongside it.
"""

from __future__ import annotations

import dataclasses
import logging
import shutil
import tempfile
import unittest
import uuid

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.flow.db_orm_models import TabClusters
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.cluster import kubernetes_executor_provisioning
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    KubernetesDeploymentBuilder,
)
from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.actgraph.runtime.v1.flow_server import (
    dag_pb2,
    flow_server_pb2,
    kubernetes_launch,
)
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.actgraph.runtime.v1.flow_server.security_controller_client import (
    ProjectedServiceAccountToken,
    SecurityControllerClient,
)
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    CONTROL_NAMESPACE,
    DEFAULT_OWNER,
    SecurityControllerHarness,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2

logger = logging.getLogger(__name__)

_TEST_CI: InmemoryDevClusterFlowDb | None = None

_OPNET_TARGET = "unix:///tmp/lumesof-node-pool-opnet.sock"

#: Handed in rather than resolved from a config service, for the reason
#: `FlowServerService.launchSettings` exists: this test stands up no cluster, and
#: the config round trip has its own coverage in `flow_server_test`.
_LAUNCH_SETTINGS = kubernetes_launch.KubernetesLaunchSettings(
    sidecarImage="registry.example/lumeflow/opnet-sidecar@sha256:" + "d" * 64,
    # The Security Controller derives every identity namespace from its own
    # control namespace, so Flow Server has to be configured with the same one.
    controlNamespace=CONTROL_NAMESPACE,
    operatorNodeClass="operator",
    operatorResources=kubernetes_launch.ContainerResourceSettings(
        cpuRequest="100m",
        memoryRequest="128Mi",
        cpuLimit="2",
        memoryLimit="2Gi",
    ),
    # A subprocess-on-this-machine sidecar, so the configured unix targets are
    # the only reachable ones and must not be rewritten onto Service DNS.
    inClusterOpNetTargets=False,
)


def setUpModule() -> None:
    global _TEST_CI
    logging.basicConfig(level=logging.INFO, force=True)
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

    async def async_sendMessage(self, response) -> None:
        self.response = response


def _buildDag() -> dag_pb2.Dag:
    """The smallest DAG the launch builder accepts.

    A workload with no operator port is refused, so the operator that carries
    the placement needs a real one, and an ASYNC DAG needs an injector link to
    supply `dag_ingress`.
    """
    dag = dag_pb2.Dag()
    dag.name = "node-pool-integration"
    dag.graph_type = dag_pb2.GraphType.ASYNC
    payload = opnet_types_pb2.OpNetPayloadType(
        serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
        type_url="lumecode.test.Message",
    )

    producer = dag.operators.add()
    producer.name = "entry"
    producer.image_url = "registry.example/entry:v1"
    injectPort = producer.ports.add()
    injectPort.name = "inject-in"
    injectPort.direction = dag_pb2.Port.INGRESS
    injectPort.payload_type.CopyFrom(payload)
    egressPort = producer.ports.add()
    egressPort.name = "out"
    egressPort.direction = dag_pb2.Port.EGRESS
    egressPort.payload_type.CopyFrom(payload)

    consumer = dag.operators.add()
    consumer.name = "sink"
    consumer.image_url = "registry.example/sink:v1"
    consumerPort = consumer.ports.add()
    consumerPort.name = "in"
    consumerPort.direction = dag_pb2.Port.INGRESS
    consumerPort.payload_type.CopyFrom(payload)

    link = dag.links.add()
    link.name = "link-1"
    link.link_type = dag_pb2.Link.REGULAR
    link.egress_endpoints.add(port={"operator": "entry", "port": "out"})
    link.ingress_operator = "sink"
    link.ingress_port = "in"
    link.payload_type.CopyFrom(payload)

    injectLink = dag.links.add()
    injectLink.name = "inject-link"
    injectLink.link_type = dag_pb2.Link.ASYNC_INJECTOR
    injectLink.ingress_operator = "entry"
    injectLink.ingress_port = "inject-in"
    injectLink.payload_type.CopyFrom(payload)

    dag.dag_ingress.operator = "entry"
    dag.dag_ingress.port = "inject-in"
    return dag


class NodePoolIntegrationTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if _TEST_CI is None:
            raise RuntimeError("Test DB was not initialized in setUpModule.")
        cls.test_ci = _TEST_CI

    async def asyncSetUp(self) -> None:
        self.clusterId = uuid.uuid4()
        self.engine = create_async_engine(
            self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            async_creator=self.__class__.test_ci.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        self.Session = async_sessionmaker(
            self.engine, expire_on_commit=False, class_=AsyncSession
        )
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabClusters).values(
                    id=self.clusterId,
                    name=f"cluster-{self.clusterId.hex[:8]}",
                )
            )
        # A real Security Controller, so submission is really admitted and the
        # launch really resolves an identity namespace the controller created.
        self.harness = SecurityControllerHarness()
        await self.harness.async_start()
        self.addAsyncCleanup(self.harness.async_close)
        self.defaultIdentity = self.harness.principal("default")

        tokenDirectory = tempfile.mkdtemp(prefix="node_pool_identity_")
        self.addCleanup(shutil.rmtree, tokenDirectory, True)
        # The bearer is not handed over: the client reads the projected
        # ServiceAccount token the fake API server issued from its file and
        # presents it, as the deployed one does.
        self.securityControllerClient = SecurityControllerClient(
            target=self.harness.target(),
            bearer=ProjectedServiceAccountToken(
                token_path=self.harness.writeFlowServerProjectedToken(
                    tokenDirectory
                )
            ),
        )
        self.addAsyncCleanup(self.securityControllerClient.async_close)

        self.service = FlowServerService(
            session_maker=self.Session,
            cluster_id=self.clusterId,
            opnet_manager_client=object(),
            executor_control_client=object(),
            enableCreateLoop=False,
            opnetControllerTarget=_OPNET_TARGET,
            sidecarBraftSubstrateTarget=_OPNET_TARGET,
            sidecarBraftControlTarget=_OPNET_TARGET,
            launchSettings=_LAUNCH_SETTINGS,
            securityControllerClient=self.securityControllerClient,
            clusterDefaultWorkloadIdentity=self.defaultIdentity,
        )

    async def asyncTearDown(self) -> None:
        await self.service.async_close()
        await self.engine.dispose()

    def _useProviderPlacement(self, providerId: str) -> None:
        """Rebuild the service with one provider's placement settings.

        The values are the ones the cluster package renders into that
        provider's cluster config, so the provider decision is the deploy's,
        not this test's.
        """
        settings = dataclasses.replace(
            _LAUNCH_SETTINGS,
            operatorNodeClass=kubernetes_executor_provisioning.resolveOperatorNodeClass(
                provider_id=providerId
            ),
            identityAntiAffinity=(
                kubernetes_executor_provisioning.resolveIdentityAntiAffinity(
                    provider_id=providerId
                )
            ),
        )
        self.service = FlowServerService(
            session_maker=self.Session,
            cluster_id=self.clusterId,
            opnet_manager_client=object(),
            executor_control_client=object(),
            enableCreateLoop=False,
            opnetControllerTarget=_OPNET_TARGET,
            sidecarBraftSubstrateTarget=_OPNET_TARGET,
            sidecarBraftControlTarget=_OPNET_TARGET,
            launchSettings=settings,
            securityControllerClient=self.securityControllerClient,
            clusterDefaultWorkloadIdentity=self.defaultIdentity,
        )

    async def _async_submitJob(self) -> uuid.UUID:
        """Submit exactly what the CLI sends.

        No id -- the flow database generates it -- and a token minted over the
        same DAG bytes the request carries. The graph names no identity, so the
        only principal the token has to grant is the cluster default.
        """
        dag = _buildDag()
        dagBytes = dag.SerializeToString()
        request = flow_server_pb2.SubmitJobRequest(
            app_id=f"app-{uuid.uuid4().hex[:8]}",
            owner=DEFAULT_OWNER,
            cluster_id=str(self.clusterId),
            serialized_dag=dagBytes,
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=jobSubmissionHashHex(serialized_dag=dagBytes),
                service_principals=[self.defaultIdentity],
            ),
        )
        stream = _UnaryStream(request)
        await self.service.async_submitJob(stream)
        return uuid.UUID(stream.response.job_id)

    async def _async_buildWorkload(self, *, jobId: uuid.UUID, dag: dag_pb2.Dag):
        # The call StartJob makes for each operator.
        operator = next(op for op in dag.operators if op.name == "entry")
        request = await self.service._async_buildKubernetesLaunchRequest(
            jobId=jobId,
            sidecarJobId=uuid.uuid4(),
            executorId="executor-1",
            nodeId="node-1",
            nodeBindToken="nbt-node-1",
            operator=operator,
            dag=dag,
            substrate="braft",
            loggingAppId="",
        )
        return request.workload

    def _renderedPodSpec(self, workload):
        return (
            KubernetesDeploymentBuilder(namespace="unused-configured-namespace")
            .buildIntendedDeployment(workload)
            .deployment.spec.template.spec
        )

    def _assertPlacedByTheOperatorClass(self, podSpec) -> None:
        self.assertEqual(podSpec.node_selector, {"lumesof.dev/workload": "operator"})
        self.assertEqual(
            [(t.key, t.operator, t.value, t.effect) for t in podSpec.tolerations],
            [("lumesof.dev/workload", "Equal", "operator", "NoSchedule")],
        )

    async def test_gkeOperatorPodIsPlacedByTheClassAndKeptOffOtherIdentities(
        self,
    ) -> None:
        """GKE's provider placement, from submission to the rendered Pod.

        A job admitted by the real Security Controller, built into the
        workload, and rendered by the real Deployment builder Executor Control
        runs. The Pod selects and tolerates the operator class and not any
        pool, and its required anti-affinity excludes every identity but the
        one the controller resolved for it.
        """
        await self.service.async_close()
        self._useProviderPlacement("gke")
        dag = _buildDag()
        jobId = await self._async_submitJob()

        workload = await self._async_buildWorkload(jobId=jobId, dag=dag)
        identityNamespace = await self.harness.async_namespaceFor(self.defaultIdentity)
        self.assertEqual(
            workload.kubernetes_placement.identity_namespace, identityNamespace
        )

        deployment = (
            KubernetesDeploymentBuilder(namespace="unused-configured-namespace")
            .buildIntendedDeployment(workload)
            .deployment
        )
        self.assertEqual(deployment.metadata.namespace, identityNamespace)
        podSpec = deployment.spec.template.spec
        self.assertEqual(podSpec.node_selector, {"lumesof.dev/workload": "operator"})
        self.assertEqual(
            [(t.key, t.operator, t.value, t.effect) for t in podSpec.tolerations],
            [("lumesof.dev/workload", "Equal", "operator", "NoSchedule")],
        )
        required = (
            podSpec.affinity.pod_anti_affinity
            .required_during_scheduling_ignored_during_execution
        )
        self.assertEqual(len(required), 1)
        term = required[0]
        self.assertEqual(term.topology_key, "kubernetes.io/hostname")
        self.assertEqual(
            term.namespace_selector.match_labels,
            {"lumesof.dev/identity-namespace": "true"},
        )
        # The key the controller drew for this identity is the suffix of the
        # namespace it created; the Pod's label carries it and the term
        # excludes everything else.
        ownKey = deployment.spec.template.metadata.labels["lumeflow-identity"]
        self.assertTrue(identityNamespace.endswith(f"-id-{ownKey}"))
        self.assertEqual(
            [
                (e.key, e.operator, list(e.values))
                for e in term.label_selector.match_expressions
            ],
            [("lumeflow-identity", "NotIn", [ownKey])],
        )

    async def test_localOperatorPodIsPlacedByTheClassWithNoAntiAffinity(self) -> None:
        await self.service.async_close()
        self._useProviderPlacement("local")
        dag = _buildDag()
        jobId = await self._async_submitJob()

        workload = await self._async_buildWorkload(jobId=jobId, dag=dag)
        podSpec = self._renderedPodSpec(workload)
        self._assertPlacedByTheOperatorClass(podSpec)
        self.assertIsNone(podSpec.affinity.pod_anti_affinity)

    async def test_kubeconfigOperatorPodIsPlacedByTheClassWithTheAntiAffinity(
        self,
    ) -> None:
        await self.service.async_close()
        self._useProviderPlacement("kubeconfig")
        dag = _buildDag()
        jobId = await self._async_submitJob()

        workload = await self._async_buildWorkload(jobId=jobId, dag=dag)
        self.assertEqual(
            workload.kubernetes_placement.identity_namespace,
            await self.harness.async_namespaceFor(self.defaultIdentity),
        )
        podSpec = self._renderedPodSpec(workload)
        self._assertPlacedByTheOperatorClass(podSpec)
        required = (
            podSpec.affinity.pod_anti_affinity
            .required_during_scheduling_ignored_during_execution
        )
        self.assertEqual(len(required), 1)
        self.assertEqual(required[0].topology_key, "kubernetes.io/hostname")


if __name__ == "__main__":
    unittest.main()
