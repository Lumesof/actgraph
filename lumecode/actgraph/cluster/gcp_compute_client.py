from __future__ import annotations

from google.api_core import exceptions as googleExceptions
from google.cloud import compute_v1

from lumecode.actgraph.cluster.gcp_client_factory import GcpClientFactory


class GcpComputeClient:
    """Typed Compute API boundary used by GKE provisioning.

    Every mutation waits on the returned extended operation. The factory always
    supplies explicit bearer credentials, so this boundary cannot fall back to
    ADC or a local CLI identity.
    """

    def __init__(self, *, client_factory: GcpClientFactory, wait_timeout_seconds: int = 1800) -> None:
        self._client_factory = client_factory
        self._wait_timeout_seconds = wait_timeout_seconds

    def listSubnetworks(self, *, project_id: str) -> tuple[object, ...]:
        client = self._client_factory.createSubnetworksClient()
        subnetworks = []
        for _, scoped_list in client.aggregated_list(project=project_id):
            subnetworks.extend(scoped_list.subnetworks)
        return tuple(subnetworks)

    def getSubnetwork(self, *, project_id: str, region: str, subnetwork_name: str):
        try:
            return self._client_factory.createSubnetworksClient().get(
                project=project_id, region=region, subnetwork=subnetwork_name
            )
        except googleExceptions.NotFound:
            return None

    def createSubnetwork(
        self,
        *,
        project_id: str,
        region: str,
        subnetwork_name: str,
        network_name: str,
        cidr_range: str,
        secondary_ranges: tuple[tuple[str, str], ...] = (),
    ) -> None:
        subnetwork = compute_v1.Subnetwork(
            name=subnetwork_name,
            network=f"projects/{project_id}/global/networks/{network_name}",
            ip_cidr_range=cidr_range,
            region=region,
            secondary_ip_ranges=[
                compute_v1.SubnetworkSecondaryRange(range_name=name, ip_cidr_range=cidr)
                for name, cidr in secondary_ranges
            ],
        )
        operation = self._client_factory.createSubnetworksClient().insert(
            project=project_id, region=region, subnetwork_resource=subnetwork
        )
        operation.result(timeout=self._wait_timeout_seconds)

    def deleteSubnetwork(self, *, project_id: str, region: str, subnetwork_name: str) -> None:
        try:
            operation = self._client_factory.createSubnetworksClient().delete(
                project=project_id, region=region, subnetwork=subnetwork_name
            )
            operation.result(timeout=self._wait_timeout_seconds)
        except googleExceptions.NotFound:
            return

    def listZones(self, *, project_id: str, region: str) -> tuple[str, ...]:
        zones = self._client_factory.createZonesClient().list(project=project_id)
        return tuple(sorted(zone.name for zone in zones if zone.status == "UP" and zone.name.startswith(f"{region}-")))

    def listAddresses(self, *, project_id: str, region: str) -> tuple[object, ...]:
        return tuple(self._client_factory.createAddressesClient().list(project=project_id, region=region))

    def deleteAddress(self, *, project_id: str, region: str, address_name: str) -> None:
        try:
            operation = self._client_factory.createAddressesClient().delete(
                project=project_id, region=region, address=address_name
            )
            operation.result(timeout=self._wait_timeout_seconds)
        except googleExceptions.NotFound:
            return

    def getInstance(self, *, project_id: str, zone: str, instance_name: str):
        try:
            return self._client_factory.createInstancesClient().get(
                project=project_id, zone=zone, instance=instance_name
            )
        except googleExceptions.NotFound:
            return None

    def getFirewall(self, *, project_id: str, firewall_name: str):
        try:
            return self._client_factory.createFirewallsClient().get(project=project_id, firewall=firewall_name)
        except googleExceptions.NotFound:
            return None

    def createOrUpdateFirewall(self, *, project_id: str, firewall_name: str, firewall: object) -> None:
        client = self._client_factory.createFirewallsClient()
        if self.getFirewall(project_id=project_id, firewall_name=firewall_name) is None:
            operation = client.insert(project=project_id, firewall_resource=firewall)
        else:
            operation = client.patch(project=project_id, firewall=firewall_name, firewall_resource=firewall)
        operation.result(timeout=self._wait_timeout_seconds)

    def deleteFirewall(self, *, project_id: str, firewall_name: str) -> None:
        try:
            operation = self._client_factory.createFirewallsClient().delete(
                project=project_id, firewall=firewall_name
            )
            operation.result(timeout=self._wait_timeout_seconds)
        except googleExceptions.NotFound:
            return

    def buildFirewall(
        self,
        *,
        project_id: str,
        firewall_name: str,
        network_name: str,
        direction: str,
        action: str,
        rules: tuple[tuple[str, tuple[str, ...]], ...],
        priority: int,
        target_tags: tuple[str, ...],
        source_ranges: tuple[str, ...] = (),
        destination_ranges: tuple[str, ...] = (),
    ):
        rule_messages = [
            compute_v1.Allowed(I_p_protocol=protocol, ports=list(ports))
            if action == "ALLOW"
            else compute_v1.Denied(I_p_protocol=protocol, ports=list(ports))
            for protocol, ports in rules
        ]
        return compute_v1.Firewall(
            name=firewall_name,
            network=f"projects/{project_id}/global/networks/{network_name}",
            direction=direction,
            priority=priority,
            target_tags=list(target_tags),
            source_ranges=list(source_ranges),
            destination_ranges=list(destination_ranges),
            allowed=rule_messages if action == "ALLOW" else [],
            denied=rule_messages if action == "DENY" else [],
        )

    def getRouter(self, *, project_id: str, region: str, router_name: str):
        try:
            return self._client_factory.createRoutersClient().get(
                project=project_id, region=region, router=router_name
            )
        except googleExceptions.NotFound:
            return None

    def createRouter(
        self, *, project_id: str, region: str, router_name: str, network_name: str
    ) -> None:
        router = compute_v1.Router(
            name=router_name,
            network=f"projects/{project_id}/global/networks/{network_name}",
        )
        operation = self._client_factory.createRoutersClient().insert(
            project=project_id, region=region, router_resource=router
        )
        operation.result(timeout=self._wait_timeout_seconds)

    def upsertNat(
        self,
        *,
        project_id: str,
        region: str,
        router_name: str,
        nat_name: str,
        subnetwork_name: str,
    ) -> None:
        client = self._client_factory.createRoutersClient()
        router = self.getRouter(project_id=project_id, region=region, router_name=router_name)
        if router is None:
            raise RuntimeError(f"Compute router {router_name} was not found in {region}.")
        nat = compute_v1.RouterNat(
            name=nat_name,
            nat_ip_allocate_option="AUTO_ONLY",
            source_subnetwork_ip_ranges_to_nat="LIST_OF_SUBNETWORKS",
            subnetworks=[
                compute_v1.RouterNatSubnetworkToNat(
                    name=f"projects/{project_id}/regions/{region}/subnetworks/{subnetwork_name}",
                    source_ip_ranges_to_nat=["ALL_IP_RANGES"],
                )
            ],
        )
        router.nats = [existing for existing in router.nats if existing.name != nat_name] + [nat]
        operation = client.patch(
            project=project_id, region=region, router=router_name, router_resource=router
        )
        operation.result(timeout=self._wait_timeout_seconds)

    def deleteNat(
        self, *, project_id: str, region: str, router_name: str, nat_name: str
    ) -> None:
        client = self._client_factory.createRoutersClient()
        router = self.getRouter(project_id=project_id, region=region, router_name=router_name)
        if router is None:
            return
        remaining = [existing for existing in router.nats if existing.name != nat_name]
        if len(remaining) == len(router.nats):
            return
        router.nats = remaining
        operation = client.patch(
            project=project_id, region=region, router=router_name, router_resource=router
        )
        operation.result(timeout=self._wait_timeout_seconds)

    def deleteRouter(self, *, project_id: str, region: str, router_name: str) -> None:
        try:
            operation = self._client_factory.createRoutersClient().delete(
                project=project_id, region=region, router=router_name
            )
            operation.result(timeout=self._wait_timeout_seconds)
        except googleExceptions.NotFound:
            return
