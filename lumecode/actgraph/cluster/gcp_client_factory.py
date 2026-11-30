from __future__ import annotations

from google.oauth2.credentials import Credentials


class GcpClientFactory:
    """Builds Google API clients from an explicitly supplied user token only."""

    def __init__(self, *, access_token: str) -> None:
        cleanedToken = access_token.strip()
        if not cleanedToken:
            raise ValueError("--gcloud-access-token is required with --provider=gke.")
        self._credentials = Credentials(token=cleanedToken)

    @property
    def credentials(self) -> Credentials:
        return self._credentials

    def createClusterManagerClient(self):
        from google.cloud.container_v1 import ClusterManagerClient

        return ClusterManagerClient(credentials=self._credentials)

    def createServiceUsageClient(self):
        from google.cloud.service_usage_v1 import ServiceUsageClient

        return ServiceUsageClient(credentials=self._credentials)

    def createAddressesClient(self):
        from google.cloud.compute_v1 import AddressesClient

        return AddressesClient(credentials=self._credentials)

    def createNetworksClient(self):
        from google.cloud.compute_v1 import NetworksClient

        return NetworksClient(credentials=self._credentials)

    def createSubnetworksClient(self):
        from google.cloud.compute_v1 import SubnetworksClient

        return SubnetworksClient(credentials=self._credentials)

    def createRoutersClient(self):
        from google.cloud.compute_v1 import RoutersClient

        return RoutersClient(credentials=self._credentials)

    def createRegionOperationsClient(self):
        from google.cloud.compute_v1 import RegionOperationsClient

        return RegionOperationsClient(credentials=self._credentials)

    def createGlobalOperationsClient(self):
        from google.cloud.compute_v1 import GlobalOperationsClient

        return GlobalOperationsClient(credentials=self._credentials)

    def createZonesClient(self):
        from google.cloud.compute_v1 import ZonesClient

        return ZonesClient(credentials=self._credentials)

    def createInstancesClient(self):
        from google.cloud.compute_v1 import InstancesClient

        return InstancesClient(credentials=self._credentials)

    def createFirewallsClient(self):
        from google.cloud.compute_v1 import FirewallsClient

        return FirewallsClient(credentials=self._credentials)

    def createProjectsClient(self):
        from google.cloud.resourcemanager_v3 import ProjectsClient

        return ProjectsClient(credentials=self._credentials)
