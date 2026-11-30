import logging
import unittest

from google.api_core import exceptions as googleExceptions
from google.cloud import container_v1

from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape
from lumecode.actgraph.cluster.gcp_lifecycle_client import GkeLifecycleClient
from lumecode.actgraph.cluster.gke_cluster_request import buildGkeCluster


def _shapeCluster() -> container_v1.Cluster:
    """The request `buildGkeCluster` builds for the built-in `standard` shape."""
    return buildGkeCluster(
        shape=loadBuiltinShape("standard"),
        project="test-project",
        region="us-central1",
        zones=("us-central1-a", "us-central1-b", "us-central1-c"),
        network="test-network",
        subnetwork="test-subnet",
        podRange="pods",
        serviceRange="services",
        clusterName="test-cluster",
    )


class _FakeOperation:
    def __init__(self) -> None:
        self.timeouts = []
        self.name = "projects/test/locations/us-central1/operations/op-1"
        self.status = container_v1.Operation.Status.DONE
        self.error = None

    def result(self, *, timeout: int) -> None:
        self.timeouts.append(timeout)


def _operation(name: str, status, error_message: str = "") -> _FakeOperation:
    operation = _FakeOperation()
    operation.name = name
    operation.status = status
    if error_message:
        operation.error = type("Error", (), {"message": error_message})()
    return operation


class _FakeServiceUsageClient:
    def __init__(self) -> None:
        self.requests = []

    def enable_service(self, *, request):
        self.requests.append(request)
        return _FakeOperation()


class _FakeFactory:
    def __init__(self) -> None:
        self.service_usage_client = _FakeServiceUsageClient()
        self.cluster_manager_client = _FakeClusterManagerClient()

    def createServiceUsageClient(self):
        return self.service_usage_client

    def createClusterManagerClient(self):
        return self.cluster_manager_client


class _FakeClusterManagerClient:
    def __init__(self) -> None:
        self.get_operation_names = []
        self.clusters = []
        self.get_cluster_error: Exception | None = None
        # What get_operation answers, in order, before falling back to a DONE one.
        self.operations: list[_FakeOperation] = []
        self.create_cluster_operation: _FakeOperation | None = None
        self.delete_cluster_names: list[str] = []
        self.delete_cluster_error: Exception | None = None
        self.delete_cluster_operation: _FakeOperation | None = None

    def create_cluster(self, *, parent: str, cluster):
        self.parent = parent
        self.cluster = cluster
        return self.create_cluster_operation or _FakeOperation()

    def delete_cluster(self, *, name: str):
        self.delete_cluster_names.append(name)
        if self.delete_cluster_error is not None:
            raise self.delete_cluster_error
        return self.delete_cluster_operation or _FakeOperation()

    def get_operation(self, *, name: str):
        self.get_operation_names.append(name)
        if self.operations:
            return self.operations.pop(0)
        return _FakeOperation()

    def get_cluster(self, *, name: str):
        if self.get_cluster_error is not None:
            raise self.get_cluster_error
        if not self.clusters:
            raise AssertionError(f"No fake cluster response configured for {name}")
        return self.clusters.pop(0)


class GkeLifecycleClientTests(unittest.TestCase):
    def test_enableApisUsesProjectScopedGoogleOperations(self) -> None:
        factory = _FakeFactory()
        client = GkeLifecycleClient(client_factory=factory, wait_timeout_seconds=30)

        client.enableApis(project_id="test-project")

        self.assertEqual(
            [request.name for request in factory.service_usage_client.requests],
            [
                "projects/test-project/services/container.googleapis.com",
                "projects/test-project/services/compute.googleapis.com",
                "projects/test-project/services/artifactregistry.googleapis.com",
            ],
        )

    def test_createClusterSendsTheShapeRequestUnchangedAndWaits(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.create_cluster_operation = _operation(
            "operation-9", container_v1.Operation.Status.RUNNING
        )
        client = GkeLifecycleClient(
            client_factory=factory, wait_timeout_seconds=30, clock=lambda: 0, sleep=lambda _: None
        )

        client.createCluster(project_id="test-project", region="us-central1", cluster=_shapeCluster())

        request = factory.cluster_manager_client
        self.assertEqual(request.parent, "projects/test-project/locations/us-central1")
        # The builder decides the request; the client adds and drops nothing.
        self.assertEqual(request.cluster, _shapeCluster())
        self.assertEqual(
            request.get_operation_names,
            ["projects/test-project/locations/us-central1/operations/operation-9"],
        )

    def test_getClusterMapsADisabledContainerApiToNoCluster(self) -> None:
        # A project that has never enabled container.googleapis.com answers 403
        # with reason SERVICE_DISABLED rather than 404. There cannot be a cluster
        # without the API, so this is "no cluster" -- and the read-only preflight
        # deliberately runs before APIs are enabled.
        factory = _FakeFactory()
        factory.cluster_manager_client.get_cluster_error = googleExceptions.PermissionDenied(
            "Kubernetes Engine API has not been used in project test-project before or it "
            "is disabled. reason: SERVICE_DISABLED"
        )
        client = GkeLifecycleClient(client_factory=factory)

        self.assertIsNone(
            client.getCluster(
                project_id="test-project", region="us-central1", cluster_name="test-cluster"
            )
        )

    def test_getClusterReRaisesAGenuinePermissionDenial(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.get_cluster_error = googleExceptions.PermissionDenied(
            "Required 'container.clusters.get' permission for "
            "'projects/test-project/locations/us-central1/clusters/test-cluster'"
        )
        client = GkeLifecycleClient(client_factory=factory)

        with self.assertRaises(googleExceptions.PermissionDenied):
            client.getCluster(
                project_id="test-project", region="us-central1", cluster_name="test-cluster"
            )

    def test_getClusterStillMapsNotFoundToNoCluster(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.get_cluster_error = googleExceptions.NotFound("gone")
        client = GkeLifecycleClient(client_factory=factory)

        self.assertIsNone(
            client.getCluster(
                project_id="test-project", region="us-central1", cluster_name="test-cluster"
            )
        )

    def test_waitForGkeOperationRaisesOperationError(self) -> None:
        operation = _FakeOperation()
        operation.error = type("Error", (), {"message": "quota denied"})()
        client = GkeLifecycleClient(client_factory=_FakeFactory())

        with self.assertRaisesRegex(RuntimeError, "quota denied"):
            client._waitForGkeOperation(
                client=object(),
                operation=operation,
                project_id="test-project",
                region="us-central1",
            )

    def test_waitForGkeOperationQualifiesShortOperationName(self) -> None:
        operation = _FakeOperation()
        operation.name = "operation-123"
        operation.status = container_v1.Operation.Status.RUNNING
        cluster_manager_client = _FakeClusterManagerClient()
        client = GkeLifecycleClient(
            client_factory=_FakeFactory(),
            clock=lambda: 0,
            sleep=lambda _: None,
        )

        client._waitForGkeOperation(
            client=cluster_manager_client,
            operation=operation,
            project_id="test-project",
            region="us-central1",
        )

        self.assertEqual(
            cluster_manager_client.get_operation_names,
            ["projects/test-project/locations/us-central1/operations/operation-123"],
        )

    def test_waitForGkeOperationTimesOut(self) -> None:
        operation = _FakeOperation()
        operation.status = container_v1.Operation.Status.RUNNING
        times = iter((0, 31))
        client = GkeLifecycleClient(
            client_factory=_FakeFactory(),
            wait_timeout_seconds=30,
            clock=lambda: next(times),
            sleep=lambda _: None,
        )

        with self.assertRaisesRegex(TimeoutError, "timed out after 30s"):
            client._waitForGkeOperation(
                client=object(),
                operation=operation,
                project_id="test-project",
                region="us-central1",
            )

    def test_waitForClusterReadyResumesProvisioningCluster(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.clusters = [
            container_v1.Cluster(status=container_v1.Cluster.Status.PROVISIONING),
            container_v1.Cluster(
                status=container_v1.Cluster.Status.RUNNING,
                endpoint="10.20.30.40",
                master_auth=container_v1.MasterAuth(cluster_ca_certificate="base64-ca"),
            ),
        ]
        client = GkeLifecycleClient(
            client_factory=factory,
            clock=lambda: 0,
            sleep=lambda _: None,
        )

        client.waitForClusterReady(
            project_id="test-project",
            region="us-central1",
            cluster_name="test-cluster",
        )


_CREATE_KWARGS = dict(
    project_id="test-project",
    region="us-central1",
)


class GkeSubmitAndObserveTests(unittest.TestCase):
    """The non-waiting calls the Cluster Manager adapter submits and observes with
    (Cluster Manager design section 11.1)."""

    def test_submitCreateClusterReturnsTheQualifiedOperationNameWithoutWaiting(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.create_cluster_operation = _operation(
            "operation-123", container_v1.Operation.Status.RUNNING
        )
        client = GkeLifecycleClient(
            client_factory=factory,
            clock=lambda: 0,
            sleep=lambda _: self.fail("submitCreateCluster must not wait"),
        )

        name = client.submitCreateCluster(**_CREATE_KWARGS, cluster=_shapeCluster())

        self.assertEqual(
            name, "projects/test-project/locations/us-central1/operations/operation-123"
        )
        self.assertEqual(factory.cluster_manager_client.get_operation_names, [])
        self.assertEqual(
            factory.cluster_manager_client.parent,
            "projects/test-project/locations/us-central1",
        )
        self.assertEqual(factory.cluster_manager_client.cluster.name, "test-cluster")

    def test_submitCreateClusterSendsTheShapesRequestAsBuilt(self) -> None:
        # Cluster Manager's adapter submits the request the core builds from
        # the cluster's shape (CLUSTER_SHAPES_DESIGN.md section 3.2); the
        # client adds and drops nothing, so the control pool and NAP's limits
        # reach GKE as `buildGkeCluster` decided them.
        factory = _FakeFactory()

        GkeLifecycleClient(client_factory=factory).submitCreateCluster(
            **_CREATE_KWARGS, cluster=_shapeCluster()
        )

        cluster = factory.cluster_manager_client.cluster
        self.assertEqual(cluster, _shapeCluster())
        self.assertEqual([pool.name for pool in cluster.node_pools], ["control"])
        self.assertTrue(cluster.autoscaling.enable_node_autoprovisioning)
        self.assertEqual(cluster.initial_node_count, 0)
        self.assertFalse(cluster.node_config.machine_type)

    def test_createClusterStillWaitsForItsOperation(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.create_cluster_operation = _operation(
            "operation-7", container_v1.Operation.Status.RUNNING
        )
        factory.cluster_manager_client.operations = [
            _operation("operation-7", container_v1.Operation.Status.DONE, "quota denied")
        ]
        client = GkeLifecycleClient(
            client_factory=factory, clock=lambda: 0, sleep=lambda _: None
        )

        with self.assertRaisesRegex(RuntimeError, "quota denied"):
            client.createCluster(
                project_id="test-project", region="us-central1", cluster=_shapeCluster()
            )
        self.assertEqual(
            factory.cluster_manager_client.get_operation_names,
            ["projects/test-project/locations/us-central1/operations/operation-7"],
        )

    def test_submitCreateClusterRaisesAlreadyExistsAsGoogleRaisesIt(self) -> None:
        factory = _FakeFactory()

        def _refuse(*, parent, cluster):
            raise googleExceptions.AlreadyExists("cluster test-cluster already exists")

        factory.cluster_manager_client.create_cluster = _refuse
        client = GkeLifecycleClient(client_factory=factory)

        with self.assertRaises(googleExceptions.AlreadyExists):
            client.submitCreateCluster(**_CREATE_KWARGS, cluster=_shapeCluster())

    def test_submitDeleteClusterReturnsTheOperationName(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.delete_cluster_operation = _operation(
            "operation-del", container_v1.Operation.Status.RUNNING
        )
        client = GkeLifecycleClient(client_factory=factory)

        name = client.submitDeleteCluster(
            project_id="test-project", region="us-central1", cluster_name="test-cluster"
        )

        self.assertEqual(
            name, "projects/test-project/locations/us-central1/operations/operation-del"
        )
        self.assertEqual(
            factory.cluster_manager_client.delete_cluster_names,
            ["projects/test-project/locations/us-central1/clusters/test-cluster"],
        )
        self.assertEqual(factory.cluster_manager_client.get_operation_names, [])

    def test_submitDeleteClusterOfAMissingClusterIsNone(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.delete_cluster_error = googleExceptions.NotFound(
            "cluster test-cluster not found"
        )
        client = GkeLifecycleClient(client_factory=factory)

        self.assertIsNone(
            client.submitDeleteCluster(
                project_id="test-project", region="us-central1", cluster_name="test-cluster"
            )
        )

    def test_getOperationStatusReadsRunningDoneAndFailed(self) -> None:
        factory = _FakeFactory()
        factory.cluster_manager_client.operations = [
            _operation("operation-1", container_v1.Operation.Status.PENDING),
            _operation("operation-1", container_v1.Operation.Status.RUNNING),
            _operation("operation-1", container_v1.Operation.Status.DONE),
            _operation(
                "operation-1",
                container_v1.Operation.Status.DONE,
                "ZONE_RESOURCE_POOL_EXHAUSTED in us-central1-a",
            ),
        ]
        client = GkeLifecycleClient(client_factory=factory)

        answers = [
            client.getOperationStatus(
                project_id="test-project", region="us-central1", operation_name="operation-1"
            )
            for _ in range(4)
        ]

        self.assertEqual(
            answers,
            [
                ("RUNNING", ""),
                ("RUNNING", ""),
                ("DONE", ""),
                ("FAILED", "ZONE_RESOURCE_POOL_EXHAUSTED in us-central1-a"),
            ],
        )
        self.assertEqual(
            factory.cluster_manager_client.get_operation_names,
            ["projects/test-project/locations/us-central1/operations/operation-1"] * 4,
        )

    def test_getOperationStatusKeepsAQualifiedName(self) -> None:
        factory = _FakeFactory()
        qualified = "projects/other/locations/europe-west1/operations/operation-9"
        client = GkeLifecycleClient(client_factory=factory)

        client.getOperationStatus(
            project_id="test-project", region="us-central1", operation_name=qualified
        )

        self.assertEqual(factory.cluster_manager_client.get_operation_names, [qualified])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
