"""Where operator Pods are placed while no Security Controller is configured.

Every operator Pod is placed by the workload Flow Server builds: the namespace
it is created in, the ServiceAccount it runs as, and the `lumeflow-identity`
label it carries are three fields on `kubernetes_placement`, and the Kubernetes
backend renders exactly what they say. Flow Server is the component that decides
them, because it is the component that will resolve an operator's workload
identity; until a Security Controller exists to resolve one against, what it
decides is the legacy operator namespace -- the namespace the cluster manifest
builder renders, under the unprivileged ServiceAccount it creates there.

This is the whole chain in one test, and it is a chain no unit test covers:
SubmitJob writes a row in a disposable in-memory instance of the flow schema's
own engine, CreateFlowJob plans the job against a real `OpNetManagerService` and
a real `ExecutorControlService` over UDS, and StartJob sends a real `Launch` RPC
carrying the workload. What the assertion proves is exactly that much: the
`LaunchRequest` that crossed that socket carries the legacy placement. It does
not prove a Pod is created there -- the service behind the socket is driven by
`_InMemoryWorkloadExecutorController`, which discards `kubernetes_placement`
like every non-Kubernetes backend does. Rendering those fields into a Pod is the
Kubernetes backend's own contract and is pinned by its own tests.

The failure it exists to catch is silent. A Flow Server that left the placement
fields empty would still submit, still create, and still launch -- the backend
would fall back to whatever namespace *it* was configured with, which is a
second placement decision made by a component that does not know which identity
an operator resolved to. That fallback is deleted by the PR that resolves
identities, and from then on an unplaced workload is refused outright. Either
way the mistake surfaces far from its cause, so it is pinned here.

The second test pins the other half of the same decision. `kubernetes_placement`
is all-or-none, and the deployments with no Kubernetes under them export no
`cluster.control_namespace` for a placement to be derived from, so what Flow
Server states there is nothing at all. Requiring the key would fail every
standalone, demo and self-hosted local launch on a value that has no meaning on
one machine -- which it did, until this test.
"""

from __future__ import annotations

import base64
import dataclasses
import unittest
import uuid

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.flow_server import (
    dag_pb2,
    flow_server_pb2,
    kubernetes_launch,
)
from lumecode.actgraph.runtime.v1.flow_server.tests import (
    flow_server_test as flow_server_test_module,
)
from lumecode.actgraph.runtime.v1.flow_server.tests import (
    operator_launch_integration_test as operator_launch_test_module,
)


def setUpModule() -> None:
    flow_server_test_module.setUpModule()


def tearDownModule() -> None:
    flow_server_test_module.tearDownModule()


class _RecordingExecutorControlClient:
    """Records each `LaunchRequest` and forwards it to the real service.

    Forwarding is the point. A client that answered `Launch` itself would stop
    the request short of the service, so a workload the service rejects would
    still look launched here; forwarding keeps the real `ExecutorControlService`
    in the path and the job's state machine advancing off its real response.
    Every other RPC reaches the real stub untouched.
    """

    def __init__(self, realClient) -> None:
        self._realClient = realClient
        self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def Launch(self, request):
        recorded = executor_control_service_pb2.LaunchRequest()
        recorded.CopyFrom(request)
        self.launchRequests.append(recorded)
        return await self._realClient.Launch(request)


class LegacyOperatorPlacementTests(
    flow_server_test_module.FlowServerCreateFlowJobTests
):
    async def _async_submitJob(self, *, server, dag: dag_pb2.Dag) -> uuid.UUID:
        """Submit through the real handler, with no capability token.

        `capability_token` is left empty, which is what a submitter against a
        cluster with no Security Controller has to send, and it has to be
        accepted.
        """
        jobId = await server._async_submitJob(
            flow_server_pb2.SubmitJobRequest(
                app_id=f"app-{uuid.uuid4().hex[:8]}",
                owner="owner@example.com",
                cluster_id=str(self.cluster_id),
                serialized_dag=dag.SerializeToString(),
            )
        )
        return uuid.UUID(jobId)

    async def test_aSubmittedJobLaunchesIntoTheLegacyOperatorNamespace(self) -> None:
        dag = dag_pb2.Dag()
        dag.ParseFromString(
            base64.b64decode(self._buildSerializedDagWithLink().encode("ascii"))
        )
        opnetClient = operator_launch_test_module._StatefulOpNetManagerClient(
            self._opnet_manager_client
        )
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
        )

        jobId = await self._async_submitJob(server=server, dag=dag)
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        response = await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(
            response, flow_server_pb2.StartJobResponse(job_id=str(jobId))
        )

        # Derived through the same function the cluster manifest builder renders
        # the namespace with, rather than restated as a literal: a Pod created
        # in a namespace that builder did not render has no RBAC and no
        # NetworkPolicy applied to it, and nothing reports that.
        expectedNamespace = kubernetes_identity.buildOperatorNamespace(
            flow_server_test_module._DEFAULT_TEST_LAUNCH_SETTINGS.controlNamespace
        )
        self.assertTrue(executorClient.launchRequests)
        for request in executorClient.launchRequests:
            placement = request.workload.kubernetes_placement
            self.assertEqual(placement.identity_namespace, expectedNamespace)
            self.assertEqual(
                placement.identity_service_account_name,
                kubernetes_identity.OPERATOR_SERVICE_ACCOUNT_NAME,
            )
            self.assertEqual(
                placement.identity_hash,
                kubernetes_launch.LEGACY_OPERATOR_IDENTITY_HASH,
            )
        # No Security Controller means no admission and therefore no release,
        # and `_async_holdingJobRelease` -- the only code that pops a
        # gate -- never runs. A gate created per launch here would stay in the
        # dict for the lifetime of the process, one entry per job ever started,
        # with nothing to serialize against.
        self.assertEqual(server._jobLaunchGates, {})

    async def test_aLaunchSucceedsWhereNoControlNamespaceIsConfigured(self) -> None:
        """The local executor backend, which exports no control namespace.

        `cluster.control_namespace` is the only input a legacy placement has,
        and it is exported by the cluster manifest builder -- so the deployments
        with no Kubernetes under them never have it: the standalone graph test
        driver, the local demo, a self-hosted local executor. Those launches
        must still start. The backend there discards `kubernetes_placement`
        wholesale, so there is nothing for Flow Server to state and no namespace
        for a Pod to be created in.

        The settings are the standalone driver's shape, not an invented one:
        `controlNamespace=""` with `inClusterOpNetTargets=False`. The failure
        this pins is the one that took out `flow_job_lifecycle_test` and
        `scatter_gather_standalone_driver_test` -- every launch UNAVAILABLE on a
        cluster configuration key that deployment has no source for.
        """
        dag = dag_pb2.Dag()
        dag.ParseFromString(
            base64.b64decode(self._buildSerializedDagWithLink().encode("ascii"))
        )
        opnetClient = operator_launch_test_module._StatefulOpNetManagerClient(
            self._opnet_manager_client
        )
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServer(
            enableCreateLoop=False,
            opnet_manager_client=opnetClient,
            executor_control_client=executorClient,
            launchSettings=dataclasses.replace(
                flow_server_test_module._DEFAULT_TEST_LAUNCH_SETTINGS,
                controlNamespace="",
                inClusterOpNetTargets=False,
            ),
        )

        jobId = await self._async_submitJob(server=server, dag=dag)
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        response = await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(
            response, flow_server_pb2.StartJobResponse(job_id=str(jobId))
        )

        self.assertTrue(executorClient.launchRequests)
        for request in executorClient.launchRequests:
            placement = request.workload.kubernetes_placement
            # All three, because the rule is all-or-none: a placement with one
            # of them filled is refused by the builder and by the backend, so
            # asserting only the namespace would let a half-stated one through.
            self.assertEqual(placement.identity_namespace, "")
            self.assertEqual(placement.identity_service_account_name, "")
            self.assertEqual(placement.identity_hash, "")


def load_tests(loader, tests, pattern):
    """Only this module's own tests.

    `LegacyOperatorPlacementTests` inherits `FlowServerCreateFlowJobTests` for
    its fixtures -- the in-memory flow database, the real OpNet and executor
    services over UDS -- and inheriting a `TestCase` inherits its tests too. The
    base suite has its own target and running it a second time here would add
    minutes and prove nothing.

    The filter is on where the method is *defined*, not on a list of names: a
    hardcoded list silently stops collecting the moment someone adds a test to
    this file, and a test that is never collected reports success. Every method
    declared in this class body is collected; every one reached by inheritance
    is dropped.
    """
    del tests, pattern
    suite = unittest.TestSuite()
    for test in loader.loadTestsFromTestCase(LegacyOperatorPlacementTests):
        if test._testMethodName in vars(LegacyOperatorPlacementTests):
            suite.addTest(test)
    return suite


if __name__ == "__main__":
    unittest.main()
