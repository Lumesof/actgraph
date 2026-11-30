from __future__ import annotations
import base64
import ipaddress
import random
import re
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass
from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.models import CLUSTER_API_LOCAL_PORT, clusterApiConnectionGuidance
from lumecode.actgraph.cluster.models import ClusterRuntimeContext, ProvisionRequest, ProvisionResult
from lumecode.actgraph.cluster.provisioner import ClusterProvisioner
from lumecode.actgraph.cluster.topology import ZONE_SPREAD_STRICT, sortZonesDeterministically, validateStrictPlacementCapacity
# No default project: a GKE cluster goes in the project you name with --project-id.
DEFAULT_GKE_PROJECT_ID = ''
DEFAULT_GKE_ZONE = 'us-central1-f'
DEFAULT_GKE_REGION = 'us-central1'
DEFAULT_GKE_CLUSTER_NAME = 'lumesof-dev-cluster'
DEFAULT_GKE_NAMESPACE = 'actgraph'
DEFAULT_BRAFT_REPLICA_COUNT = 3
# The substrate replicas each OpNet quorum profile runs (`BraftOpnetSubstrateComponent`).
_SUBSTRATE_REPLICAS_BY_QUORUM = {'1/1': 1, '2/3': 3, '3/5': 5}
_MANAGED_SUBNETWORK_MIN_OCTET = 200
_MANAGED_SUBNETWORK_MAX_OCTET = 255
_POD_SECONDARY_RANGE_DEFAULT_PREFIX = 14
_SERVICE_SECONDARY_RANGE_DEFAULT_PREFIX = 20
_VM_SUBNET_DEFAULT_PREFIX = 24
_ILB_SUBNET_DEFAULT_PREFIX = 24
_CIDR_ALLOCATION_RETRY_LIMIT = 8
_POD_SECONDARY_RANGE_POOL = ipaddress.ip_network('172.16.0.0/12')
_SERVICE_SECONDARY_RANGE_POOL = ipaddress.ip_network('192.168.0.0/16')
_VM_SUBNET_POOL = ipaddress.ip_network('10.200.0.0/16')
_ILB_SUBNET_POOL = ipaddress.ip_network('10.201.0.0/16')
_MAX_GCP_RESOURCE_NAME_LENGTH = 63
_NON_ALNUM_PATTERN = re.compile('[^a-z0-9-]+')
_MULTI_HYPHEN_PATTERN = re.compile('-{2,}')
_VM_EGRESS_DENY_PRIORITY = 900
_VM_EGRESS_ALLOW_PRIORITY = 1000
_VM_POD_INGRESS_ALLOW_PRIORITY = 800
_DEFAULT_VM_DAEMON_PORT = 30001

@dataclass(frozen=True)
class ManagedNetworkLayout:
    nodeSubnetName: str
    podSecondaryRangeName: str
    podSecondaryRangeCidr: str
    serviceSecondaryRangeName: str
    serviceSecondaryRangeCidr: str
    vmSubnetName: str
    vmSubnetCidr: str
    ilbSubnetName: str
    ilbSubnetCidr: str
    cloudRouterName: str
    cloudNatName: str
    vmFirewallRuleName: str
    vmNetworkTag: str

class GkeProvisioner(ClusterProvisioner):

    def __init__(self, *, lifecycle_client_factory=None, clock=time.monotonic, sleep=time.sleep) -> None:
        self._lifecycle_client_factory = lifecycle_client_factory or self._defaultLifecycleClientFactory
        # Injected so the node-registration wait is driven by a test's clock.
        self._clock = clock
        self._sleep = sleep

    def _defaultLifecycleClientFactory(self, access_token: str):
        from lumecode.actgraph.cluster.gcp_client_factory import GcpClientFactory
        from lumecode.actgraph.cluster.gcp_lifecycle_client import GkeLifecycleClient
        return GkeLifecycleClient(client_factory=GcpClientFactory(access_token=access_token))

    def _computeClient(self, *, request: ProvisionRequest):
        from lumecode.actgraph.cluster.gcp_client_factory import GcpClientFactory
        from lumecode.actgraph.cluster.gcp_compute_client import GcpComputeClient
        return GcpComputeClient(client_factory=GcpClientFactory(access_token=request.gcloud_access_token))

    def providerId(self) -> str:
        return 'gke'

    def provision(self, *, request: ProvisionRequest) -> ProvisionResult:
        self._requireAccessToken(request=request)
        self._requirePrerequisites()
        resolved_region, resolved_zones = self._resolveRegionalTopology(request=request)
        # Every refusal the shape can make (too few zones, a zone outside the
        # region, an unknown control machine type), before any cloud write: a
        # shape the region cannot hold leaves no enabled API and no subnetwork.
        from lumecode.actgraph.cluster.gke_cluster_request import validateShapeForRegion
        validateShapeForRegion(shape=self._shape(request=request), region=resolved_region, zones=resolved_zones)
        # The substrate spreads strictly over the shape's zones, one replica per
        # zone (cluster shapes design sections 6.1 and 9): a quorum with more
        # replicas than the shape has zones would leave replicas Pending.
        validateStrictPlacementCapacity(replicaCount=_SUBSTRATE_REPLICAS_BY_QUORUM[self._shape(request=request).spec.opnet.quorum], resolvedZones=self._substrateZones(request=request, zones=resolved_zones), zoneSpreadPolicy=ZONE_SPREAD_STRICT)
        # Runs before every other step so a rejected opt-in leaves nothing
        # behind: no enabled API, no subnetwork, and no manifest deployment.
        self.preflightKubernetesExecutorOptIn(request=request, resolved_region=resolved_region)
        self._lifecycleClient(request=request).enableApis(project_id=self._projectId(request=request))
        network_name = self._resolveNetworkName(request=request)
        managed_network_layout = self._resolveManagedNetworkLayout(request=request, network_name=network_name)
        subnetwork_name = self._ensureManagedSubnetworkWithLayout(request=request, network_name=network_name, managed_network_layout=managed_network_layout)
        self._ensureManagedVmSubnetworkWithLayout(request=request, network_name=network_name, managed_network_layout=managed_network_layout)
        self._createCluster(request=request, network_name=network_name, subnetwork_name=subnetwork_name, managed_network_layout=managed_network_layout, resolved_region=resolved_region, resolved_zones=resolved_zones)
        self._configureKubeconfig(request=request, region=resolved_region)
        self._waitForNodesReady(request=request, region=resolved_region)
        self._ensureVmSubnetCloudNat(request=request, network_name=network_name, managed_network_layout=managed_network_layout)
        self._ensureVmSubnetEgressFirewall(request=request, network_name=network_name, managed_network_layout=managed_network_layout)
        self._ensurePodToVmIngressFirewall(request=request, network_name=network_name, managed_network_layout=managed_network_layout)
        context = self.resolveRuntimeContext(request=request, resolved_region=resolved_region, resolved_zones=resolved_zones)
        return ProvisionResult(runtime_context=context, created=True, message=self.renderLaunchCommand(request=request, context=context, resolved_region=resolved_region, resolved_zones=resolved_zones))

    def teardown(self, *, request: ProvisionRequest) -> None:
        self._requireAccessToken(request=request)
        self._requirePrerequisites()
        network_name = self._resolveNetworkName(request=request)
        managed_network_layout = self._resolveManagedNetworkLayout(request=request, network_name=network_name)
        cluster_exists = self._lifecycleClient(request=request).getCluster(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), cluster_name=self._clusterName(request=request)) is not None
        if cluster_exists:
            self._deleteNamespaceForCleanLbCleanup(request=request)
            print(f'==> Deleting GKE cluster {self._clusterName(request=request)} from {self._effectiveRegion(request=request)}...')
            self._lifecycleClient(request=request).deleteCluster(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), cluster_name=self._clusterName(request=request))
        else:
            print(f'==> Cluster {self._clusterName(request=request)} not found in {self._effectiveRegion(request=request)}, skipping.')
        # The NodePort firewall rule and the internal load balancers' subnet are
        # no longer created (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13);
        # their deletion stays so a cluster created before that is torn down
        # whole. Both deletes are no-ops when the resource is absent.
        firewall_rule_name = self._firewallRuleName(request=request)
        self._computeClient(request=request).deleteFirewall(project_id=self._projectId(request=request), firewall_name=firewall_rule_name)
        self._deleteVmSubnetEgressFirewallsIfPresent(request=request, managed_network_layout=managed_network_layout)
        self._deletePodToVmIngressFirewallIfPresent(request=request, managed_network_layout=managed_network_layout)
        self._deleteVmSubnetCloudNatIfPresent(request=request, managed_network_layout=managed_network_layout)
        self._deleteManagedIlbSubnetworkIfPresent(request=request, managed_network_layout=managed_network_layout)
        self._deleteManagedVmSubnetworkIfPresent(request=request, managed_network_layout=managed_network_layout)
        self._deleteManagedSubnetworkIfPresent(request=request, managed_network_layout=managed_network_layout)

    def _deleteNamespaceForCleanLbCleanup(self, *, request: ProvisionRequest) -> None:
        namespace = (request.namespace or DEFAULT_GKE_NAMESPACE).strip()
        if not namespace:
            return
        print(f'==> Deleting namespace {namespace} before cluster destroy so GKE cloud-controller can clean up LoadBalancer-backed Services...')
        self._configureKubeconfig(request=request, region=self._effectiveRegion(request=request))
        self._runCommand(command=self._kubectlCommand(request=request, command=['delete', 'namespace', namespace, '--ignore-not-found=true', '--wait=true', '--timeout=5m']), check=False)

    def resolveRuntimeContext(self, *, request: ProvisionRequest, resolved_region: str='', resolved_zones: tuple[str, ...]=()) -> ClusterRuntimeContext:

        def _normalizeHosts(*, hosts: tuple[str, ...] | list[str]) -> tuple[str, ...]:
            return tuple(dict.fromkeys((str(host).strip() for host in hosts if str(host).strip())))
        kube_context = self._kubeContext(request=request, region=resolved_region or self._effectiveRegion(request=request))
        public_host = self._captureCommand(command=self._kubectlCommand(request=request, region=resolved_region, command=['get', 'nodes', '-o', 'jsonpath={.items[0].status.addresses[?(@.type=="ExternalIP")].address}']))
        if not public_host:
            raise RuntimeError('the cluster nodes do not have external IPs.')
        internal_host = self._captureCommand(command=self._kubectlCommand(request=request, region=resolved_region, command=['get', 'nodes', '-o', 'jsonpath={.items[0].status.addresses[?(@.type=="InternalIP")].address}']))
        external_hosts = _normalizeHosts(hosts=(public_host,))
        internal_hosts = _normalizeHosts(hosts=(internal_host,))
        executor_type = str(request.executor_type).strip() or kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES
        return ClusterRuntimeContext(provider_id=self.providerId(), require_tls=request.require_tls, kube_context=kube_context, namespace=request.namespace or DEFAULT_GKE_NAMESPACE, public_host=public_host, external_hosts=external_hosts, internal_hosts=internal_hosts, executor_type=executor_type, executor_operator_pod_range_name='', oci_registry_type=request.oci_registry_type or 'gcr', cluster_id='', cluster_name=self._clusterName(request=request), topology_region=resolved_region or self._effectiveRegion(request=request), topology_requested_zones=sortZonesDeterministically(request.topology_requested_zones), topology_resolved_zones=self._substrateZones(request=request, zones=resolved_zones or request.topology_resolved_zones or request.topology_requested_zones))

    def renderLaunchCommand(self, *, request: ProvisionRequest, context: ClusterRuntimeContext, resolved_region: str='', resolved_zones: tuple[str, ...]=()) -> str:
        effective_region = resolved_region or context.topology_region or self._effectiveRegion(request=request)
        effective_zones = sortZonesDeterministically(context.topology_resolved_zones or resolved_zones or request.topology_resolved_zones)
        resolved_zones_text = ','.join(effective_zones) if effective_zones else '<unresolved>'
        executor_type = str(context.executor_type).strip() or kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES
        # Operator Pods name no pool on GKE: node auto-provisioning creates the
        # pools they are placed on (cluster shapes design section 6.2).
        executor_summary = 'Executor operator nodes: node auto-provisioning\n'
        endpoint_flag_lines = [f'    --external-host={host} \\' for host in context.external_hosts if host != context.public_host]
        endpoint_flag_lines.extend((f'    --internal-host={host} \\' for host in context.internal_hosts))
        deploy_lines = ['  bazel run //lumecode/actgraph/lumectl:lumectl -- \\', f'    clusters create {self._clusterName(request=request)} \\', '    --provider=gke \\', f'    --context={context.kube_context} \\', f'    --namespace={context.namespace} \\', f'    --public-host={context.public_host} \\', f'    --project-id={self._projectId(request=request)} \\', f'    --region={effective_region} \\', '    --gcloud-access-token=${GCLOUD_ACCESS_TOKEN} \\', *endpoint_flag_lines]
        deploy_lines.extend([f'    --oci-registry-type={context.oci_registry_type} \\', f'    --topology-region={effective_region} \\', f'    --shape={self._shape(request=request).metadata.name} \\'])
        deploy_lines.extend(['    --build \\', '    --clean'])
        # The zones and the operator resources come from the shape, so the
        # command names only the shape (cluster shapes design sections 6.1, 6.3).
        return self._renderLaunchSummary(request=request, context=context, effective_region=effective_region, resolved_zones_text=resolved_zones_text, executor_type=executor_type, executor_summary=executor_summary, deploy_lines=deploy_lines)

    def _renderLaunchSummary(
        self,
        *,
        request: ProvisionRequest,
        context: ClusterRuntimeContext,
        effective_region: str,
        resolved_zones_text: str,
        executor_type: str,
        executor_summary: str,
        deploy_lines: list[str],
    ) -> str:
        return (
            "==> Cluster created successfully.\n\n"
            f"Project: {self._projectId(request=request)}\n"
            f"Region: {effective_region}\n"
            f"Resolved zones: {resolved_zones_text}\n"
            f"Cluster: {self._clusterName(request=request)}\n"
            f"Kubectl context: {context.kube_context}\n"
            f"Node external IP (PUBLIC_HOST): {context.public_host}\n"
            f"Node internal IPs: {', '.join(context.internal_hosts) if context.internal_hosts else '<none>'}\n"
            f"Executor type: {executor_type}\n"
            f"{executor_summary}"
            f"Namespace: {context.namespace}\n\n"
            "Create with:\n"
            + "\n".join(deploy_lines)
            + "\n\n"
            + clusterApiConnectionGuidance(
                kube_context=context.kube_context, namespace=context.namespace
            )
            + "\nRun smoke separately, with that port-forward running, with:\n"
            "  ./lumecode/test_apps/smoke_test/even_odd/launch_test.sh \\\n"
            f"    --cluster-api-url=http://127.0.0.1:{CLUSTER_API_LOCAL_PORT} \\\n"
            "    --build\n\n"
            # Named as the create above records it (its name argument); the
            # rest of the teardown comes from the record.
            "When you are done, tear the cluster down with:\n"
            "  bazel run //lumecode/actgraph/lumectl:lumectl -- \\\n"
            f"    clusters delete {self._clusterName(request=request)} \\\n"
            "    --provider=gke \\\n"
            "    --gcloud-access-token=${GCLOUD_ACCESS_TOKEN}\n"
        )

    def prepareLaunchCommand(self, *, request: ProvisionRequest) -> str:
        self._requireAccessToken(request=request)
        self._requirePrerequisites()
        resolved_region, resolved_zones = self._resolveRegionalTopology(request=request)
        self._configureKubeconfig(request=request, region=resolved_region)
        return self.renderLaunchCommand(request=request, context=self.resolveRuntimeContext(request=request, resolved_region=resolved_region, resolved_zones=resolved_zones), resolved_region=resolved_region, resolved_zones=resolved_zones)

    def _projectId(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('project_id', '')).strip() or DEFAULT_GKE_PROJECT_ID
        if not configured:
            raise ValueError('--project-id is required with --provider=gke: the GCP project to create the cluster in.')
        return configured

    def _requireAccessToken(self, *, request: ProvisionRequest) -> None:
        if not request.gcloud_access_token.strip():
            raise ValueError('--gcloud-access-token is required with --provider=gke.')

    def _lifecycleClient(self, *, request: ProvisionRequest):
        return self._lifecycle_client_factory(request.gcloud_access_token)

    def _kubeContext(self, *, request: ProvisionRequest, region: str) -> str:
        return request.kube_context.strip() or f'gke_{self._projectId(request=request)}_{region}_{self._clusterName(request=request)}'

    def _configureKubeconfig(self, *, request: ProvisionRequest, region: str) -> None:
        endpoint, ca_certificate = self._lifecycleClient(request=request).clusterConnection(project_id=self._projectId(request=request), region=region, cluster_name=self._clusterName(request=request))
        context = self._kubeContext(request=request, region=region)
        cluster_key = f'{context}-cluster'
        with tempfile.NamedTemporaryFile(prefix='lumeflow-gke-ca-', suffix='.crt') as ca_file:
            ca_file.write(base64.b64decode(ca_certificate, validate=True))
            ca_file.flush()
            self._runCommand(command=['kubectl', 'config', 'set-cluster', cluster_key, f'--server=https://{endpoint}', f'--certificate-authority={ca_file.name}', '--embed-certs=true'])
        self._runCommand(command=['kubectl', 'config', 'set-context', context, f'--cluster={cluster_key}'])

    def _kubectlCommand(self, *, request: ProvisionRequest, command: list[str], region: str='') -> list[str]:
        effective_region = region or self._effectiveRegion(request=request)
        return ['kubectl', f'--context={self._kubeContext(request=request, region=effective_region)}', f'--token={request.gcloud_access_token}', *command]

    def _waitForNodesReady(self, *, request: ProvisionRequest, region: str, timeout_seconds: int=600) -> None:
        deadline = self._clock() + timeout_seconds
        node_list_command = self._kubectlCommand(request=request, region=region, command=['get', 'nodes', '-o', 'name'])
        while not self._captureCommand(command=node_list_command, check=False):
            if self._clock() >= deadline:
                raise TimeoutError(f'GKE nodes did not register within {timeout_seconds}s.')
            self._sleep(5)
        self._runCommand(command=self._kubectlCommand(request=request, region=region, command=['wait', '--for=condition=Ready', 'nodes', '--all', f'--timeout={timeout_seconds}s']))

    def _zone(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('zone', '')).strip()
        return configured or DEFAULT_GKE_ZONE

    def _region(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('region', '')).strip()
        return configured or DEFAULT_GKE_REGION

    def _effectiveRegion(self, *, request: ProvisionRequest) -> str:
        if request.topology_region:
            return request.topology_region
        region = self._region(request=request)
        if region:
            return region
        zone = self._zone(request=request)
        return zone.rsplit('-', 1)[0]

    def _clusterName(self, *, request: ProvisionRequest) -> str:
        return request.cluster_name or DEFAULT_GKE_CLUSTER_NAME

    def _firewallRuleName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('firewall_rule_name', '')).strip()
        return configured or f'{self._clusterName(request=request)}-demo-nodeports'

    def _networkName(self, *, request: ProvisionRequest) -> str:
        return str(request.config.get('network_name', '')).strip()

    def _subnetworkName(self, *, request: ProvisionRequest) -> str:
        return str(request.config.get('subnetwork_name', '')).strip()

    def _requiredSubnetworkName(self, *, request: ProvisionRequest) -> str:
        subnetwork_name = self._subnetworkName(request=request)
        if not subnetwork_name:
            raise RuntimeError('--subnetwork-name is required for GKE cluster provisioning and teardown.')
        return subnetwork_name

    def _podSecondaryRangeName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('pod_secondary_range_name', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='pods')

    def _serviceSecondaryRangeName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('service_secondary_range_name', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='services')

    def _isKubernetesExecutor(self, *, request: ProvisionRequest) -> bool:
        return kubernetesExecutor.isKubernetesExecutorType(request.executor_type)

    def _shape(self, *, request: ProvisionRequest):
        """The request's shape, else the built-in `test` shape an absent `--shape` names.

        The resolved view (`cluster_shape.resolveShape`): every reader here
        takes spec values from it; nothing here hashes or stores the shape.
        """
        from lumecode.actgraph.cluster import cluster_shape
        if request.shape is not None:
            return cluster_shape.resolveShape(request.shape)
        return cluster_shape.resolveShape(cluster_shape.loadBuiltinShape(cluster_shape.DEFAULT_SHAPE_NAME))

    def _substrateZones(self, *, request: ProvisionRequest, zones: tuple[str, ...]) -> tuple[str, ...]:
        """The zones the substrate spreads over: the shape's control pool zones (section 6.1).

        The first `spec.controlPool.zones` of the region's zones, in
        `_resolveRegionalTopology`'s order, or every zone given when there are
        fewer (the create refuses that; a launch command names them as found).
        """
        cleaned = sortZonesDeterministically(zones)
        wanted = self._shape(request=request).spec.controlPool.zones
        return cleaned[:wanted] if len(cleaned) >= wanted else cleaned

    def _vmSubnetName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('vm_subnet_name', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='vm-subnet')

    def _ilbSubnetName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('ilb_subnet_name', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='ilb-subnet')

    def _cloudRouterName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('cloud_router_name', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='vm-nat-router')

    def _cloudNatName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('cloud_nat_name', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='vm-nat')

    def _vmFirewallRuleName(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('vm_firewall_rule_name', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='vm-egress')

    def _vmNetworkTag(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get('vm_network_tag', '')).strip()
        return configured or self._clusterScopedName(request=request, suffix='vm')

    def _clusterScopedName(self, *, request: ProvisionRequest, suffix: str) -> str:
        cluster_name = self._clusterName(request=request).strip().lower()
        if not cluster_name:
            raise RuntimeError('cluster_name is required to derive managed network resource names.')
        suffix_text = suffix.strip().lower()
        if not suffix_text:
            raise RuntimeError('suffix is required to derive managed network resource names.')
        normalized_cluster = _MULTI_HYPHEN_PATTERN.sub('-', _NON_ALNUM_PATTERN.sub('-', cluster_name)).strip('-')
        normalized_suffix = _MULTI_HYPHEN_PATTERN.sub('-', _NON_ALNUM_PATTERN.sub('-', suffix_text)).strip('-')
        if not normalized_cluster:
            raise RuntimeError('cluster_name did not normalize into a usable GCP resource name.')
        if not normalized_suffix:
            raise RuntimeError('suffix did not normalize into a usable GCP resource name.')
        max_cluster_length = _MAX_GCP_RESOURCE_NAME_LENGTH - len(normalized_suffix) - 1
        if max_cluster_length < 1:
            raise RuntimeError(f"suffix '{suffix}' is too long for a GCP resource name.")
        truncated_cluster = normalized_cluster[:max_cluster_length].rstrip('-')
        if not truncated_cluster:
            raise RuntimeError('cluster_name normalized to an empty prefix after truncation.')
        return f'{truncated_cluster}-{normalized_suffix}'

    def _resolveManagedNetworkLayout(self, *, request: ProvisionRequest, network_name: str) -> ManagedNetworkLayout:
        used_cidrs = self._listUsedVpcCidrs(request=request, network_name=network_name)
        allocated_cidrs: list[ipaddress.IPv4Network] = []
        node_subnetwork_name = self._requiredSubnetworkName(request=request)
        existing_node_subnetwork = self._describeSubnetworkIfPresent(request=request, subnetwork_name=node_subnetwork_name)
        pod_secondary_range_name = self._podSecondaryRangeName(request=request)
        service_secondary_range_name = self._serviceSecondaryRangeName(request=request)
        pod_secondary_cidr = self._resolveManagedSecondaryRangeCidr(request=request, config_key='pod_secondary_range_cidr', range_name=pod_secondary_range_name, default_prefix=_POD_SECONDARY_RANGE_DEFAULT_PREFIX, candidate_pool=_POD_SECONDARY_RANGE_POOL, used_cidrs=used_cidrs, allocated_cidrs=allocated_cidrs, existing_subnetwork=existing_node_subnetwork)
        service_secondary_cidr = self._resolveManagedSecondaryRangeCidr(request=request, config_key='service_secondary_range_cidr', range_name=service_secondary_range_name, default_prefix=_SERVICE_SECONDARY_RANGE_DEFAULT_PREFIX, candidate_pool=_SERVICE_SECONDARY_RANGE_POOL, used_cidrs=used_cidrs, allocated_cidrs=allocated_cidrs, existing_subnetwork=existing_node_subnetwork)
        vm_subnet_name = self._vmSubnetName(request=request)
        ilb_subnet_name = self._ilbSubnetName(request=request)
        vm_subnet_cidr = self._resolveManagedStandaloneSubnetCidr(request=request, config_key='vm_subnet_cidr', subnetwork_name=vm_subnet_name, default_prefix=_VM_SUBNET_DEFAULT_PREFIX, candidate_pool=_VM_SUBNET_POOL, used_cidrs=used_cidrs, allocated_cidrs=allocated_cidrs)
        ilb_subnet_cidr = self._resolveManagedStandaloneSubnetCidr(request=request, config_key='ilb_subnet_cidr', subnetwork_name=ilb_subnet_name, default_prefix=_ILB_SUBNET_DEFAULT_PREFIX, candidate_pool=_ILB_SUBNET_POOL, used_cidrs=used_cidrs, allocated_cidrs=allocated_cidrs)
        return ManagedNetworkLayout(nodeSubnetName=node_subnetwork_name, podSecondaryRangeName=pod_secondary_range_name, podSecondaryRangeCidr=str(pod_secondary_cidr), serviceSecondaryRangeName=service_secondary_range_name, serviceSecondaryRangeCidr=str(service_secondary_cidr), vmSubnetName=vm_subnet_name, vmSubnetCidr=str(vm_subnet_cidr), ilbSubnetName=ilb_subnet_name, ilbSubnetCidr=str(ilb_subnet_cidr), cloudRouterName=self._cloudRouterName(request=request), cloudNatName=self._cloudNatName(request=request), vmFirewallRuleName=self._vmFirewallRuleName(request=request), vmNetworkTag=self._vmNetworkTag(request=request))

    def _resolveManagedSecondaryRangeCidr(self, *, request: ProvisionRequest, config_key: str, range_name: str, default_prefix: int, candidate_pool: ipaddress.IPv4Network, used_cidrs: tuple[ipaddress.IPv4Network, ...], allocated_cidrs: list[ipaddress.IPv4Network], existing_subnetwork: dict[str, object] | None) -> ipaddress.IPv4Network:
        existing_cidr = self._findSecondaryRangeCidr(existing_subnetwork=existing_subnetwork, range_name=range_name)
        return self._resolveManagedExistingOrAllocatedCidr(request=request, config_key=config_key, default_prefix=default_prefix, candidate_pool=candidate_pool, used_cidrs=used_cidrs, allocated_cidrs=allocated_cidrs, existing_cidr=existing_cidr)

    def _resolveManagedStandaloneSubnetCidr(self, *, request: ProvisionRequest, config_key: str, subnetwork_name: str, default_prefix: int, candidate_pool: ipaddress.IPv4Network, used_cidrs: tuple[ipaddress.IPv4Network, ...], allocated_cidrs: list[ipaddress.IPv4Network]) -> ipaddress.IPv4Network:
        existing_subnetwork = self._describeSubnetworkIfPresent(request=request, subnetwork_name=subnetwork_name)
        existing_cidr = self._primaryCidrFromSubnetwork(existing_subnetwork=existing_subnetwork)
        return self._resolveManagedExistingOrAllocatedCidr(request=request, config_key=config_key, default_prefix=default_prefix, candidate_pool=candidate_pool, used_cidrs=used_cidrs, allocated_cidrs=allocated_cidrs, existing_cidr=existing_cidr)

    def _resolveManagedExistingOrAllocatedCidr(self, *, request: ProvisionRequest, config_key: str, default_prefix: int, candidate_pool: ipaddress.IPv4Network, used_cidrs: tuple[ipaddress.IPv4Network, ...], allocated_cidrs: list[ipaddress.IPv4Network], existing_cidr: ipaddress.IPv4Network | None) -> ipaddress.IPv4Network:
        configured_cidr = str(request.config.get(config_key, '')).strip()
        if existing_cidr is not None:
            if configured_cidr:
                configured_network = ipaddress.ip_network(configured_cidr, strict=False)
                if configured_network != existing_cidr:
                    raise RuntimeError(f'{config_key} configured as {configured_network} but existing cluster-owned range is {existing_cidr}.')
            if any((existing_cidr.overlaps(allocated) for allocated in allocated_cidrs)):
                raise RuntimeError(f'{config_key} existing range {existing_cidr} overlaps another managed allocation.')
            allocated_cidrs.append(existing_cidr)
            return existing_cidr
        return self._resolveManagedCidr(request=request, config_key=config_key, default_prefix=default_prefix, candidate_pool=candidate_pool, used_cidrs=used_cidrs, allocated_cidrs=allocated_cidrs)

    def _describeSubnetworkIfPresent(self, *, request: ProvisionRequest, subnetwork_name: str) -> dict[str, object] | None:
        subnetwork = self._computeClient(request=request).getSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name)
        if subnetwork is None:
            return None
        return {'ipCidrRange': subnetwork.ip_cidr_range, 'secondaryIpRanges': [{'rangeName': value.range_name, 'ipCidrRange': value.ip_cidr_range} for value in subnetwork.secondary_ip_ranges]}

    def _findSecondaryRangeCidr(self, *, existing_subnetwork: dict[str, object] | None, range_name: str) -> ipaddress.IPv4Network | None:
        if existing_subnetwork is None:
            return None
        for secondary_range in existing_subnetwork.get('secondaryIpRanges', []) or []:
            if not isinstance(secondary_range, dict):
                continue
            if str(secondary_range.get('rangeName', '')).strip() != range_name:
                continue
            cidr = str(secondary_range.get('ipCidrRange', '')).strip()
            if cidr:
                return ipaddress.ip_network(cidr, strict=False)
        return None

    def _primaryCidrFromSubnetwork(self, *, existing_subnetwork: dict[str, object] | None) -> ipaddress.IPv4Network | None:
        if existing_subnetwork is None:
            return None
        cidr = str(existing_subnetwork.get('ipCidrRange', '')).strip()
        if not cidr:
            return None
        return ipaddress.ip_network(cidr, strict=False)

    def _resolveManagedCidr(self, *, request: ProvisionRequest, config_key: str, default_prefix: int, candidate_pool: ipaddress.IPv4Network, used_cidrs: tuple[ipaddress.IPv4Network, ...], allocated_cidrs: list[ipaddress.IPv4Network]) -> ipaddress.IPv4Network:
        configured_cidr = str(request.config.get(config_key, '')).strip()
        if configured_cidr:
            candidate = ipaddress.ip_network(configured_cidr, strict=False)
            self._ensureNoCidrOverlap(candidate=candidate, config_key=config_key, used_cidrs=used_cidrs, allocated_cidrs=tuple(allocated_cidrs))
            allocated_cidrs.append(candidate)
            return candidate
        for candidate in candidate_pool.subnets(new_prefix=default_prefix):
            if any((candidate.overlaps(existing) for existing in used_cidrs)):
                continue
            if any((candidate.overlaps(existing) for existing in allocated_cidrs)):
                continue
            allocated_cidrs.append(candidate)
            return candidate
        raise RuntimeError(f'no free managed CIDR ranges remain in pool {candidate_pool} for {config_key}.')

    def _ensureNoCidrOverlap(self, *, candidate: ipaddress.IPv4Network, config_key: str, used_cidrs: tuple[ipaddress.IPv4Network, ...], allocated_cidrs: tuple[ipaddress.IPv4Network, ...]) -> None:
        for existing in (*used_cidrs, *allocated_cidrs):
            if candidate.overlaps(existing):
                raise RuntimeError(f'{config_key} range {candidate} overlaps existing range {existing}.')

    def _claimManagedNetwork(self, *, request: ProvisionRequest, config_key: str, default_prefix: int, candidate_pool: ipaddress.IPv4Network, used_cidrs: tuple[ipaddress.IPv4Network, ...], claimer, retry_limit: int=_CIDR_ALLOCATION_RETRY_LIMIT) -> ipaddress.IPv4Network:
        configured_cidr = str(request.config.get(config_key, '')).strip()
        if configured_cidr:
            candidate = ipaddress.ip_network(configured_cidr, strict=False)
            self._ensureNoCidrOverlap(candidate=candidate, config_key=config_key, used_cidrs=used_cidrs, allocated_cidrs=())
            if not claimer(candidate):
                raise RuntimeError(f'Unable to claim configured range {candidate} for {config_key}.')
            return candidate
        attempt = 0
        excluded_cidrs = tuple(used_cidrs)
        while attempt < retry_limit:
            candidate = self._resolveManagedCidr(request=request, config_key='', default_prefix=default_prefix, candidate_pool=candidate_pool, used_cidrs=excluded_cidrs, allocated_cidrs=[])
            if claimer(candidate):
                return candidate
            excluded_cidrs = (*excluded_cidrs, candidate)
            attempt += 1
        raise RuntimeError(f'Unable to claim a managed range for {config_key} after {retry_limit} attempts.')

    def _listUsedVpcCidrs(self, *, request: ProvisionRequest, network_name: str) -> tuple[ipaddress.IPv4Network, ...]:
        ranges: list[ipaddress.IPv4Network] = []
        for subnet in self._computeClient(request=request).listSubnetworks(project_id=self._projectId(request=request)):
            subnet_network = str(subnet.network).rsplit('/', 1)[-1]
            if subnet_network != network_name:
                continue
            if subnet.ip_cidr_range:
                ranges.append(ipaddress.ip_network(subnet.ip_cidr_range, strict=False))
            ranges.extend((ipaddress.ip_network(value.ip_cidr_range, strict=False) for value in subnet.secondary_ip_ranges if value.ip_cidr_range))
        return tuple(ranges)

    def _requirePrerequisites(self) -> None:
        if shutil.which('kubectl') is None:
            raise RuntimeError('required command not found: kubectl')

    def _runCommand(self, *, command: list[str], check: bool=True, stdout=None, stderr=None) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(command, check=check, stdout=stdout, stderr=stderr)

    def _captureCommand(self, *, command: list[str], check: bool=True) -> str:
        completed = subprocess.run(command, check=check, capture_output=True, text=True)
        return completed.stdout.strip()

    def _resolveNetworkName(self, *, request: ProvisionRequest) -> str:
        network_name = self._networkName(request=request)
        if network_name:
            return network_name
        candidateNetworks = sorted({str(subnetwork.network).rsplit('/', 1)[-1] for subnetwork in self._computeClient(request=request).listSubnetworks(project_id=self._projectId(request=request)) if str(subnetwork.region).rsplit('/', 1)[-1] == self._region(request=request)})
        if len(candidateNetworks) == 1:
            return candidateNetworks[0]
        if not candidateNetworks:
            raise RuntimeError(f'could not resolve a VPC network in project {self._projectId(request=request)} for region {self._region(request=request)}.')
        raise RuntimeError(f'found multiple VPC networks in project {self._projectId(request=request)} for region {self._region(request=request)}.')

    def _ensureManagedSubnetwork(self, *, request: ProvisionRequest, network_name: str) -> str:
        managed_network_layout = self._resolveManagedNetworkLayout(request=request, network_name=network_name)
        return self._ensureManagedSubnetworkWithLayout(request=request, network_name=network_name, managed_network_layout=managed_network_layout)

    def _ensureComputeSubnetwork(self, *, request: ProvisionRequest, network_name: str, subnetwork_name: str, cidr_range: str) -> str:
        compute_client = self._computeClient(request=request)
        existing = compute_client.getSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name)
        if existing is not None:
            if str(existing.ip_cidr_range) != cidr_range:
                raise RuntimeError(f'managed subnetwork {subnetwork_name} expected CIDR {cidr_range} but found {existing.ip_cidr_range}.')
            return subnetwork_name
        compute_client.createSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name, network_name=network_name, cidr_range=cidr_range)
        return subnetwork_name

    def _ensureManagedSubnetworkWithLayout(self, *, request: ProvisionRequest, network_name: str, managed_network_layout: ManagedNetworkLayout) -> str:
        subnetwork_name = managed_network_layout.nodeSubnetName
        existing_subnetwork = self._describeSubnetworkIfPresent(request=request, subnetwork_name=subnetwork_name)
        if existing_subnetwork is not None:
            self._validateManagedSubnetworkSecondaryRanges(request=request, subnetwork_name=subnetwork_name, managed_network_layout=managed_network_layout)
            return subnetwork_name
        cidr_range = self._allocateManagedSubnetworkCidr(request=request, network_name=network_name)
        self._computeClient(request=request).createSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name, network_name=network_name, cidr_range=cidr_range, secondary_ranges=self._managedSecondaryRanges(managed_network_layout=managed_network_layout))
        return subnetwork_name

    def _managedSecondaryRanges(self, *, managed_network_layout: ManagedNetworkLayout) -> tuple[tuple[str, str], ...]:
        """The secondary ranges the managed node subnetwork carries: Pods and Services.

        Operators share the cluster's Pod range; NAP's pools draw from it like
        every other pool (cluster shapes design section 9).
        """
        return (
            (managed_network_layout.podSecondaryRangeName, managed_network_layout.podSecondaryRangeCidr),
            (managed_network_layout.serviceSecondaryRangeName, managed_network_layout.serviceSecondaryRangeCidr),
        )

    def _deleteManagedSubnetworkIfPresent(self, *, request: ProvisionRequest, managed_network_layout: ManagedNetworkLayout | None=None) -> None:
        subnetwork_name = managed_network_layout.nodeSubnetName if managed_network_layout is not None else self._requiredSubnetworkName(request=request)
        compute_client = self._computeClient(request=request)
        if compute_client.getSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name) is None:
            return
        compute_client.deleteSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name)
        return

    def _deleteManagedIlbSubnetworkIfPresent(self, *, request: ProvisionRequest, managed_network_layout: ManagedNetworkLayout) -> None:
        subnetwork_name = managed_network_layout.ilbSubnetName
        compute_client = self._computeClient(request=request)
        if compute_client.getSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name) is None:
            return
        self._deleteManagedIlbAddressesIfPresent(request=request, managed_network_layout=managed_network_layout)
        compute_client.deleteSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name)
        return

    def _ensureManagedVmSubnetworkWithLayout(self, *, request: ProvisionRequest, network_name: str, managed_network_layout: ManagedNetworkLayout) -> str:
        subnetwork_name = managed_network_layout.vmSubnetName
        return self._ensureComputeSubnetwork(request=request, network_name=network_name, subnetwork_name=subnetwork_name, cidr_range=managed_network_layout.vmSubnetCidr)

    def _deleteManagedVmSubnetworkIfPresent(self, *, request: ProvisionRequest, managed_network_layout: ManagedNetworkLayout) -> None:
        subnetwork_name = managed_network_layout.vmSubnetName
        self._computeClient(request=request).deleteSubnetwork(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), subnetwork_name=subnetwork_name)
        return

    def _deleteManagedIlbAddressesIfPresent(self, *, request: ProvisionRequest, managed_network_layout: ManagedNetworkLayout) -> None:
        compute_client = self._computeClient(request=request)
        for address in compute_client.listAddresses(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request)):
            if str(address.subnetwork).rsplit('/', 1)[-1] != managed_network_layout.ilbSubnetName:
                continue
            compute_client.deleteAddress(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), address_name=address.name)
        return

    def _ensureVmSubnetCloudNat(self, *, request: ProvisionRequest, network_name: str, managed_network_layout: ManagedNetworkLayout) -> None:
        compute_client = self._computeClient(request=request)
        if compute_client.getRouter(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), router_name=managed_network_layout.cloudRouterName) is None:
            compute_client.createRouter(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), router_name=managed_network_layout.cloudRouterName, network_name=network_name)
        compute_client.upsertNat(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), router_name=managed_network_layout.cloudRouterName, nat_name=managed_network_layout.cloudNatName, subnetwork_name=managed_network_layout.vmSubnetName)
        return

    def _deleteVmSubnetCloudNatIfPresent(self, *, request: ProvisionRequest, managed_network_layout: ManagedNetworkLayout) -> None:
        compute_client = self._computeClient(request=request)
        compute_client.deleteNat(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), router_name=managed_network_layout.cloudRouterName, nat_name=managed_network_layout.cloudNatName)
        compute_client.deleteRouter(project_id=self._projectId(request=request), region=self._effectiveRegion(request=request), router_name=managed_network_layout.cloudRouterName)
        return

    def _ensureVmSubnetEgressFirewall(self, *, request: ProvisionRequest, network_name: str, managed_network_layout: ManagedNetworkLayout) -> None:
        deny_rule_name = self._vmFirewallDenyRuleName(base_rule_name=managed_network_layout.vmFirewallRuleName)
        allow_rule_name = self._vmFirewallAllowRuleName(base_rule_name=managed_network_layout.vmFirewallRuleName)
        compute_client = self._computeClient(request=request)
        destination_ranges = self._allVpcInternalCidrs(request=request, network_name=network_name)
        for firewall_name, action, ranges, priority in ((deny_rule_name, 'DENY', destination_ranges, _VM_EGRESS_DENY_PRIORITY), (allow_rule_name, 'ALLOW', ('0.0.0.0/0',), _VM_EGRESS_ALLOW_PRIORITY)):
            firewall = compute_client.buildFirewall(project_id=self._projectId(request=request), firewall_name=firewall_name, network_name=network_name, direction='EGRESS', action=action, rules=(('all', ()),), priority=priority, target_tags=(managed_network_layout.vmNetworkTag,), destination_ranges=tuple(ranges))
            compute_client.createOrUpdateFirewall(project_id=self._projectId(request=request), firewall_name=firewall_name, firewall=firewall)
        return

    def _ensurePodToVmIngressFirewall(self, *, request: ProvisionRequest, network_name: str, managed_network_layout: ManagedNetworkLayout) -> None:
        firewall_rule_name = self._vmFirewallPodIngressRuleName(base_rule_name=managed_network_layout.vmFirewallRuleName)
        protocol, ports = self._parseComputeFirewallRule(rule=self._vmPodIngressRules(request=request))
        compute_client = self._computeClient(request=request)
        firewall = compute_client.buildFirewall(project_id=self._projectId(request=request), firewall_name=firewall_rule_name, network_name=network_name, direction='INGRESS', action='ALLOW', rules=((protocol, ports),), priority=_VM_POD_INGRESS_ALLOW_PRIORITY, target_tags=(managed_network_layout.vmNetworkTag,), source_ranges=(managed_network_layout.podSecondaryRangeCidr,))
        compute_client.createOrUpdateFirewall(project_id=self._projectId(request=request), firewall_name=firewall_rule_name, firewall=firewall)
        return

    def _deleteVmSubnetEgressFirewallsIfPresent(self, *, request: ProvisionRequest, managed_network_layout: ManagedNetworkLayout) -> None:
        compute_client = self._computeClient(request=request)
        for firewall_rule_name in (self._vmFirewallDenyRuleName(base_rule_name=managed_network_layout.vmFirewallRuleName), self._vmFirewallAllowRuleName(base_rule_name=managed_network_layout.vmFirewallRuleName)):
            compute_client.deleteFirewall(project_id=self._projectId(request=request), firewall_name=firewall_rule_name)
        return

    def _deletePodToVmIngressFirewallIfPresent(self, *, request: ProvisionRequest, managed_network_layout: ManagedNetworkLayout) -> None:
        firewall_rule_name = self._vmFirewallPodIngressRuleName(base_rule_name=managed_network_layout.vmFirewallRuleName)
        self._computeClient(request=request).deleteFirewall(project_id=self._projectId(request=request), firewall_name=firewall_rule_name)
        return

    def _allVpcInternalCidrs(self, *, request: ProvisionRequest, network_name: str) -> tuple[str, ...]:
        cidr_strings = sorted({str(cidr) for cidr in self._listUsedVpcCidrs(request=request, network_name=network_name)}, key=lambda cidr: tuple((int(part) for part in cidr.split('/')[0].split('.'))) + (int(cidr.split('/')[1]),))
        if not cidr_strings:
            raise RuntimeError(f'could not determine any VPC-internal CIDRs for network {network_name}.')
        return tuple(cidr_strings)

    def _vmFirewallDenyRuleName(self, *, base_rule_name: str) -> str:
        return self._derivedResourceName(base_name=base_rule_name, suffix='deny-internal')

    def _vmFirewallAllowRuleName(self, *, base_rule_name: str) -> str:
        return self._derivedResourceName(base_name=base_rule_name, suffix='allow-internet')

    def _vmFirewallPodIngressRuleName(self, *, base_rule_name: str) -> str:
        return self._derivedResourceName(base_name=base_rule_name, suffix='allow-pods')

    def _vmPodIngressRules(self, *, request: ProvisionRequest) -> str:
        # The port was once derived from the VM executor's daemon-target
        # template. That executor is gone, so the rule is the fixed default: the
        # managed VM subnet and its firewalls are network topology this
        # provisioner still owns, and nothing configures the port any more.
        _ = request
        return f'tcp:{_DEFAULT_VM_DAEMON_PORT}'

    def _parseComputeFirewallRule(self, *, rule: str) -> tuple[str, tuple[str, ...]]:
        protocol, separator, ports = rule.partition(':')
        return (protocol, (ports,) if separator else ())

    def _derivedResourceName(self, *, base_name: str, suffix: str) -> str:
        normalized_base = _MULTI_HYPHEN_PATTERN.sub('-', _NON_ALNUM_PATTERN.sub('-', base_name.strip().lower())).strip('-')
        normalized_suffix = _MULTI_HYPHEN_PATTERN.sub('-', _NON_ALNUM_PATTERN.sub('-', suffix.strip().lower())).strip('-')
        if not normalized_base:
            raise RuntimeError('base_name did not normalize into a usable GCP resource name.')
        if not normalized_suffix:
            raise RuntimeError('suffix did not normalize into a usable GCP resource name.')
        max_base_length = _MAX_GCP_RESOURCE_NAME_LENGTH - len(normalized_suffix) - 1
        if max_base_length < 1:
            raise RuntimeError(f"suffix '{suffix}' is too long for a GCP resource name.")
        truncated_base = normalized_base[:max_base_length].rstrip('-')
        if not truncated_base:
            raise RuntimeError('base_name normalized to an empty prefix after truncation.')
        return f'{truncated_base}-{normalized_suffix}'

    def _allocateManagedSubnetworkCidr(self, *, request: ProvisionRequest, network_name: str) -> str:
        existingRanges = self._listUsedVpcCidrs(request=request, network_name=network_name)
        for secondOctet in self._candidateManagedSubnetOctets():
            candidateRange = ipaddress.ip_network(f'10.{secondOctet}.0.0/16')
            if any((candidateRange.overlaps(existingRange) for existingRange in existingRanges)):
                continue
            return str(candidateRange)
        raise RuntimeError(f'no free managed subnetwork ranges remain in project {self._projectId(request=request)} for VPC {network_name}.')

    def _candidateManagedSubnetOctets(self) -> tuple[int, ...]:
        return tuple(random.SystemRandom().sample(range(_MANAGED_SUBNETWORK_MIN_OCTET, _MANAGED_SUBNETWORK_MAX_OCTET + 1), _MANAGED_SUBNETWORK_MAX_OCTET - _MANAGED_SUBNETWORK_MIN_OCTET + 1))

    def _createCluster(self, *, request: ProvisionRequest, network_name: str, subnetwork_name: str, managed_network_layout: ManagedNetworkLayout, resolved_region: str, resolved_zones: tuple[str, ...]) -> None:
        lifecycle_client = self._lifecycleClient(request=request)
        cluster = lifecycle_client.getCluster(project_id=self._projectId(request=request), region=resolved_region, cluster_name=self._clusterName(request=request))
        if cluster is not None:
            print(f'==> Cluster {self._clusterName(request=request)} already exists in {resolved_region}; waiting for readiness.')
        else:
            from lumecode.actgraph.cluster.gke_cluster_request import buildGkeCluster
            shape = self._shape(request=request)
            print(f'==> Creating GKE Standard cluster {self._clusterName(request=request)} in {resolved_region} from shape {shape.metadata.name}...')
            lifecycle_client.createCluster(
                project_id=self._projectId(request=request),
                region=resolved_region,
                cluster=buildGkeCluster(
                    shape=shape,
                    project=self._projectId(request=request),
                    region=resolved_region,
                    zones=resolved_zones,
                    network=network_name,
                    subnetwork=subnetwork_name,
                    podRange=managed_network_layout.podSecondaryRangeName,
                    serviceRange=managed_network_layout.serviceSecondaryRangeName,
                    clusterName=self._clusterName(request=request),
                ),
            )
        lifecycle_client.waitForClusterReady(
            project_id=self._projectId(request=request),
            region=resolved_region,
            cluster_name=self._clusterName(request=request),
        )

    def preflightKubernetesExecutorOptIn(self, *, request: ProvisionRequest, resolved_region: str='') -> None:
        """Reject an unsupported Kubernetes executor opt-in on an existing cluster.

        Read-only by construction. The only cloud call on this path is
        ``getCluster``; the decision itself is a pure function over the facts it
        returns, so there is nothing here that could create a node pool, change
        a dataplane, or upgrade a cluster as a side effect of a flag.
        """
        if not self._isKubernetesExecutor(request=request):
            return
        effective_region = resolved_region or self._effectiveRegion(request=request)
        cluster = self._lifecycleClient(request=request).getCluster(
            project_id=self._projectId(request=request),
            region=effective_region,
            cluster_name=self._clusterName(request=request),
        )
        if cluster is None:
            return
        facts = self._readExistingClusterFacts(request=request, cluster=cluster)
        findings = kubernetesExecutor.evaluateExistingClusterPreflight(facts)
        if not findings:
            return
        raise RuntimeError(
            kubernetesExecutor.buildPreflightRejectionMessage(
                cluster_name=facts.cluster_name,
                findings=findings,
            )
        )

    def _readExistingClusterFacts(self, *, request: ProvisionRequest, cluster) -> kubernetesExecutor.ExistingClusterFacts:
        """Read the opt-in prerequisites off an existing cluster. Read-only."""
        network_config = getattr(cluster, 'network_config', None)
        datapath_provider = getattr(network_config, 'datapath_provider', None)
        dataplane_v2_enabled = self._enumName(value=datapath_provider) == 'ADVANCED_DATAPATH'
        network_policy = getattr(cluster, 'network_policy', None)
        network_policy_enabled = bool(getattr(network_policy, 'enabled', False))
        autoscaling = getattr(cluster, 'autoscaling', None)
        control_pool_facts = None
        for node_pool in getattr(cluster, 'node_pools', None) or ():
            if str(getattr(node_pool, 'name', '')).strip() != kubernetesExecutor.CONTROL_POOL_NAME:
                continue
            node_config = getattr(node_pool, 'config', None)
            control_pool_facts = kubernetesExecutor.ControlPoolFacts(
                name=kubernetesExecutor.CONTROL_POOL_NAME,
                node_labels=dict(getattr(node_config, 'labels', None) or {}),
            )
            break
        return kubernetesExecutor.ExistingClusterFacts(
            cluster_name=self._clusterName(request=request),
            dataplane_v2_enabled=dataplane_v2_enabled,
            network_policy_enabled=network_policy_enabled,
            control_plane_version=str(getattr(cluster, 'current_master_version', '') or ''),
            pod_ipv4_cidr=self._clusterPodIpv4Cidr(cluster=cluster),
            service_ipv4_cidr=self._clusterServiceIpv4Cidr(cluster=cluster),
            node_autoprovisioning_enabled=bool(getattr(autoscaling, 'enable_node_autoprovisioning', False)),
            control_pool=control_pool_facts,
        )

    @staticmethod
    def _clusterPodIpv4Cidr(*, cluster) -> str:
        """The cluster's resolved Pod CIDR, from either place GKE reports it."""
        allocation = getattr(cluster, 'ip_allocation_policy', None)
        for candidate in (
            getattr(cluster, 'cluster_ipv4_cidr', None),
            getattr(allocation, 'cluster_ipv4_cidr_block', None),
        ):
            cleaned = str(candidate or '').strip()
            if cleaned:
                return cleaned
        return ''

    @staticmethod
    def _clusterServiceIpv4Cidr(*, cluster) -> str:
        """The cluster's resolved Service CIDR, from either place GKE reports it."""
        allocation = getattr(cluster, 'ip_allocation_policy', None)
        for candidate in (
            getattr(cluster, 'services_ipv4_cidr', None),
            getattr(allocation, 'services_ipv4_cidr_block', None),
        ):
            cleaned = str(candidate or '').strip()
            if cleaned:
                return cleaned
        return ''

    def _enumName(self, *, value) -> str:
        """Render a proto enum (or a plain string) as its symbolic name."""
        if value is None:
            return ''
        name = getattr(value, 'name', None)
        return str(name) if isinstance(name, str) else str(value)

    def _validateManagedSubnetworkSecondaryRanges(self, *, request: ProvisionRequest, subnetwork_name: str, managed_network_layout: ManagedNetworkLayout) -> None:
        parsed = self._describeSubnetworkIfPresent(request=request, subnetwork_name=subnetwork_name) or {}
        secondary_ranges = parsed.get('secondaryIpRanges', []) or []
        secondary_names = {str(entry.get('rangeName', '')).strip() for entry in secondary_ranges if isinstance(entry, dict)}
        expected_names = {name for name, _ in self._managedSecondaryRanges(managed_network_layout=managed_network_layout)}
        missing_names = sorted((name for name in expected_names if name not in secondary_names))
        if missing_names:
            raise RuntimeError('managed subnetwork is missing expected secondary ranges: ' + ', '.join(missing_names))

    def _resolveRegionalTopology(self, *, request: ProvisionRequest) -> tuple[str, tuple[str, ...]]:
        resolved_region = self._effectiveRegion(request=request)
        resolved_zones = sortZonesDeterministically(request.topology_resolved_zones)
        if not resolved_zones:
            requested_zones = sortZonesDeterministically(request.topology_requested_zones)
            if requested_zones:
                resolved_zones = requested_zones
            else:
                resolved_zones = self._discoverZonesForRegion(request=request, region=resolved_region)
        return (resolved_region, resolved_zones)

    def _discoverZonesForRegion(self, *, request: ProvisionRequest, region: str) -> tuple[str, ...]:
        discovered_zones = sortZonesDeterministically(self._computeClient(request=request).listZones(project_id=self._projectId(request=request), region=region))
        if discovered_zones:
            return discovered_zones[:DEFAULT_BRAFT_REPLICA_COUNT]
        raise RuntimeError(f'no active zones found for project={self._projectId(request=request)} in region={region}.')
