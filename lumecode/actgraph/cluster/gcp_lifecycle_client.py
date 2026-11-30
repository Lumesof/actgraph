from __future__ import annotations

import time

from google.api_core import exceptions as googleExceptions
from google.cloud import container_v1, service_usage_v1

from lumecode.actgraph.cluster.gcp_client_factory import GcpClientFactory


_SERVICE_DISABLED_REASON = "SERVICE_DISABLED"


def _isServiceDisabledError(exc: Exception) -> bool:
    """Whether this API error says the Container API is not enabled.

    Matched on the reason rather than on the status code so that a genuine
    permission denial is never swallowed. The reason appears in the structured
    error details and, for every client transport in use here, in the rendered
    message.
    """
    for detail in getattr(exc, "details", None) or ():
        if _SERVICE_DISABLED_REASON in str(detail):
            return True
    for error in getattr(exc, "errors", None) or ():
        if _SERVICE_DISABLED_REASON in str(error):
            return True
    return _SERVICE_DISABLED_REASON in str(exc)


class GkeLifecycleClient:
    """Explicit-token GKE lifecycle boundary.

    Keeping this boundary small makes the provisioner testable without executing
    cloud commands and prevents Google client construction from using ADC.
    """

    def __init__(
        self,
        *,
        client_factory: GcpClientFactory,
        wait_timeout_seconds: int = 1800,
        clock=time.monotonic,
        sleep=time.sleep,
    ) -> None:
        self._client_factory = client_factory
        self._wait_timeout_seconds = wait_timeout_seconds
        self._clock = clock
        self._sleep = sleep

    def enableApis(self, *, project_id: str) -> None:
        client = self._client_factory.createServiceUsageClient()
        for service in (
            "container.googleapis.com",
            "compute.googleapis.com",
            "artifactregistry.googleapis.com",
        ):
            operation = client.enable_service(
                request=service_usage_v1.EnableServiceRequest(
                    name=f"projects/{project_id}/services/{service}"
                )
            )
            operation.result(timeout=self._wait_timeout_seconds)

    def getCluster(self, *, project_id: str, region: str, cluster_name: str):
        """Return the cluster, or None when it does not exist.

        A project where `container.googleapis.com` has never been enabled answers
        a 403 with reason SERVICE_DISABLED rather than a 404. That is also "no
        cluster exists" -- there cannot be one without the API -- and reporting it
        as an opaque 403 would abort a brand-new cluster's read-only preflight,
        which deliberately runs before APIs are enabled. Any other permission
        error is a real authorization failure and is re-raised.
        """
        client = self._client_factory.createClusterManagerClient()
        try:
            return client.get_cluster(
                name=f"projects/{project_id}/locations/{region}/clusters/{cluster_name}"
            )
        except googleExceptions.NotFound:
            return None
        except googleExceptions.GoogleAPICallError as exc:
            if _isServiceDisabledError(exc):
                return None
            raise

    def createCluster(
        self,
        *,
        project_id: str,
        region: str,
        cluster: container_v1.Cluster,
    ) -> None:
        """Create the cluster and wait for GKE's operation to finish.

        ``cluster`` is the request ``gke_cluster_request.buildGkeCluster``
        builds from the cluster's shape; this client sends it as it is.
        """
        client, operation = self._sendCreateCluster(
            project_id=project_id, region=region, cluster=cluster
        )
        self._waitForGkeOperation(
            client=client,
            operation=operation,
            project_id=project_id,
            region=region,
        )

    def submitCreateCluster(
        self,
        *,
        project_id: str,
        region: str,
        cluster: container_v1.Cluster,
    ) -> str:
        """Submit the cluster's creation and return GKE's operation name, fully
        qualified, without waiting. Google's exceptions are raised as they are.

        ``cluster`` is the request ``gke_cluster_request.buildGkeCluster``
        builds from the cluster's shape, as ``createCluster`` takes it: Cluster
        Manager's GKE adapter submits it and observes the operation itself.
        """
        _client, operation = self._sendCreateCluster(
            project_id=project_id, region=region, cluster=cluster
        )
        return _qualifyOperationName(
            str(operation.name), project_id=project_id, region=region
        )

    def _sendCreateCluster(
        self, *, project_id: str, region: str, cluster: container_v1.Cluster
    ):
        """The create request, submitted; returns the client and GKE's operation."""
        client = self._client_factory.createClusterManagerClient()
        operation = client.create_cluster(
            parent=f"projects/{project_id}/locations/{region}", cluster=cluster
        )
        return client, operation

    def deleteCluster(self, *, project_id: str, region: str, cluster_name: str) -> None:
        client = self._client_factory.createClusterManagerClient()
        try:
            operation = client.delete_cluster(
                name=f"projects/{project_id}/locations/{region}/clusters/{cluster_name}"
            )
            self._waitForGkeOperation(
                client=client,
                operation=operation,
                project_id=project_id,
                region=region,
            )
        except googleExceptions.NotFound:
            return

    def submitDeleteCluster(
        self, *, project_id: str, region: str, cluster_name: str
    ) -> str | None:
        """Submit the cluster's deletion and return GKE's operation name, fully
        qualified, without waiting; None when there is no such cluster."""
        client = self._client_factory.createClusterManagerClient()
        try:
            operation = client.delete_cluster(
                name=f"projects/{project_id}/locations/{region}/clusters/{cluster_name}"
            )
        except googleExceptions.NotFound:
            return None
        return _qualifyOperationName(
            str(operation.name), project_id=project_id, region=region
        )

    def getOperationStatus(
        self, *, project_id: str, region: str, operation_name: str
    ) -> tuple[str, str]:
        """One read of a GKE operation: ``("RUNNING", "")`` until GKE reports it
        DONE, then ``("DONE", "")``, or ``("FAILED", message)`` when it finished
        with an error. A short operation name is qualified as
        ``_waitForGkeOperation`` qualifies it."""
        client = self._client_factory.createClusterManagerClient()
        operation = client.get_operation(
            name=_qualifyOperationName(
                operation_name, project_id=project_id, region=region
            )
        )
        if operation.status != container_v1.Operation.Status.DONE:
            return "RUNNING", ""
        error_message = _operationErrorMessage(operation)
        if error_message:
            return "FAILED", error_message
        return "DONE", ""

    def clusterConnection(self, *, project_id: str, region: str, cluster_name: str) -> tuple[str, str]:
        cluster = self.getCluster(project_id=project_id, region=region, cluster_name=cluster_name)
        if cluster is None or not cluster.endpoint or not cluster.master_auth.cluster_ca_certificate:
            raise RuntimeError(f"GKE cluster {cluster_name} did not return an endpoint and CA certificate.")
        return cluster.endpoint, cluster.master_auth.cluster_ca_certificate

    def waitForClusterReady(self, *, project_id: str, region: str, cluster_name: str) -> None:
        deadline = self._clock() + self._wait_timeout_seconds
        while True:
            cluster = self.getCluster(
                project_id=project_id,
                region=region,
                cluster_name=cluster_name,
            )
            if (
                cluster is not None
                and cluster.endpoint
                and cluster.master_auth.cluster_ca_certificate
            ):
                return
            if cluster is not None and cluster.status == container_v1.Cluster.Status.ERROR:
                raise RuntimeError(
                    f"GKE cluster {cluster_name} entered ERROR state: "
                    f"{cluster.status_message}"
                )
            if self._clock() >= deadline:
                raise TimeoutError(
                    f"GKE cluster {cluster_name} did not become ready within "
                    f"{self._wait_timeout_seconds}s."
                )
            self._sleep(5)

    def _waitForGkeOperation(
        self,
        *,
        client: object,
        operation: object,
        project_id: str,
        region: str,
    ) -> None:
        deadline = self._clock() + self._wait_timeout_seconds
        current = operation
        done_status = container_v1.Operation.Status.DONE
        while current.status != done_status:
            if self._clock() >= deadline:
                raise TimeoutError(
                    f"GKE operation {current.name!r} timed out after "
                    f"{self._wait_timeout_seconds}s."
                )
            self._sleep(1)
            current = client.get_operation(
                name=_qualifyOperationName(
                    str(current.name), project_id=project_id, region=region
                )
            )
        error_message = _operationErrorMessage(current)
        if error_message:
            raise RuntimeError(f"GKE operation {current.name!r} failed: {error_message}")


def _qualifyOperationName(operation_name: str, *, project_id: str, region: str) -> str:
    """GKE answers a short operation name; ``get_operation`` needs the full one."""
    if operation_name.startswith("projects/"):
        return operation_name
    return f"projects/{project_id}/locations/{region}/operations/{operation_name}"


def _operationErrorMessage(operation: object) -> str:
    error = getattr(operation, "error", None)
    return str(getattr(error, "message", "")).strip()
