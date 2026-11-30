import unittest

from lumecode.actgraph.cluster.gcp_compute_client import GcpComputeClient


class _Subnetwork:
    def __init__(self, *, name: str) -> None:
        self.name = name


class _ScopedList:
    def __init__(self, *, subnetworks) -> None:
        self.subnetworks = subnetworks


class _SubnetworksClient:
    def __init__(self) -> None:
        self.insert_request = None

    def aggregated_list(self, *, project: str):
        self.project = project
        return iter((("regions/us-central1", _ScopedList(subnetworks=[_Subnetwork(name="subnet-a")])),))

    def insert(self, *, project: str, region: str, subnetwork_resource):
        self.insert_request = (project, region, subnetwork_resource)
        return _Operation()


class _Operation:
    def result(self, *, timeout: int) -> None:
        self.timeout = timeout


class _FirewallsClient:
    def __init__(self) -> None:
        self.existing = object()
        self.patch_request = None

    def get(self, *, project: str, firewall: str):
        return self.existing

    def patch(self, *, project: str, firewall: str, firewall_resource):
        self.patch_request = (project, firewall, firewall_resource)
        return _Operation()


class _Factory:
    def __init__(self) -> None:
        self.subnetworks_client = _SubnetworksClient()
        self.firewalls_client = _FirewallsClient()

    def createSubnetworksClient(self):
        return self.subnetworks_client

    def createFirewallsClient(self):
        return self.firewalls_client


class GcpComputeClientTests(unittest.TestCase):
    def test_listSubnetworksFlattensAggregatedResponse(self) -> None:
        factory = _Factory()
        client = GcpComputeClient(client_factory=factory)

        subnetworks = client.listSubnetworks(project_id="test-project")

        self.assertEqual(factory.subnetworks_client.project, "test-project")
        self.assertEqual([subnetwork.name for subnetwork in subnetworks], ["subnet-a"])

    def test_buildFirewallCreatesTypedAllowRule(self) -> None:
        client = GcpComputeClient(client_factory=_Factory())

        firewall = client.buildFirewall(
            project_id="test-project",
            firewall_name="allow-pods",
            network_name="default",
            direction="INGRESS",
            action="ALLOW",
            rules=(("tcp", ("30001",)),),
            priority=800,
            target_tags=("worker",),
            source_ranges=("172.16.0.0/14",),
        )

        self.assertEqual(firewall.allowed[0].I_p_protocol, "tcp")
        self.assertEqual(list(firewall.allowed[0].ports), ["30001"])

    def test_createSubnetworkEmitsEverySecondaryRangeInOrder(self) -> None:
        factory = _Factory()
        client = GcpComputeClient(client_factory=factory)

        client.createSubnetwork(
            project_id="test-project",
            region="us-central1",
            subnetwork_name="test-subnet",
            network_name="default",
            cidr_range="10.128.0.0/20",
            secondary_ranges=(
                ("test-cluster-pods", "172.16.0.0/14"),
                ("test-cluster-services", "192.168.0.0/20"),
                ("test-cluster-operator-pods", "172.20.0.0/20"),
            ),
        )

        _, _, subnetwork = factory.subnetworks_client.insert_request
        self.assertEqual(
            [
                (secondary.range_name, secondary.ip_cidr_range)
                for secondary in subnetwork.secondary_ip_ranges
            ],
            [
                ("test-cluster-pods", "172.16.0.0/14"),
                ("test-cluster-services", "192.168.0.0/20"),
                ("test-cluster-operator-pods", "172.20.0.0/20"),
            ],
        )

    def test_createOrUpdateFirewallPatchesExistingRule(self) -> None:
        factory = _Factory()
        client = GcpComputeClient(client_factory=factory)
        firewall = object()

        client.createOrUpdateFirewall(
            project_id="test-project",
            firewall_name="allow-pods",
            firewall=firewall,
        )

        self.assertEqual(
            factory.firewalls_client.patch_request,
            ("test-project", "allow-pods", firewall),
        )


if __name__ == "__main__":
    unittest.main()
