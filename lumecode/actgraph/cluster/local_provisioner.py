from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass
from typing import Callable

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.cluster_shape import (
    BUILTIN_SHAPE_NAMES,
    DEFAULT_SHAPE_NAME,
    ClusterShape,
    loadBuiltinShape,
    parseResourceList,
    resolveShape,
)
from lumecode.actgraph.cluster.components import (
    CNPG_OPERATOR_DEPLOYMENT_NAME,
    FAKE_IDENTITY_AUTHORITY_RESOURCES,
    FLOW_DB_PROFILE_HA,
    FlowDbComponent,
    loadVendoredCnpgOperatorManifest,
)
from lumecode.actgraph.cluster.models import (
    ClusterRuntimeContext,
    ProvisionRequest,
    ProvisionResult,
)
from lumecode.actgraph.cluster.provisioner import ClusterProvisioner
from lumecode.actgraph.cluster.shape_adjustments import (
    PROVIDER_LOCAL,
    adjustShapeForProvider,
)


DEFAULT_LOCAL_KUBE_CONTEXT = "minikube"
DEFAULT_LOCAL_NAMESPACE = "actgraph"
DEFAULT_MINIKUBE_DOCKER_NETWORK = "bridge"
DEFAULT_HOST_ROUTING_CHAIN = "LUMEFLOW-MINIKUBE"

SleepFn = Callable[[float], None]


#: The commands the local provider runs on the host. Checked before anything
#: else so a missing one is a one-line refusal, not a traceback.
LOCAL_HOST_TOOLS = ("minikube", "kubectl", "docker")

#: Every minikube node is sized alike from the shape (CLUSTER_SHAPES_DESIGN.md
#: section 8): the summed requests of every control-plane workload as the shape
#: renders them, plus the larger of this headroom and the kube-system reserve
#: below, rounded up to whole CPUs and whole GiB, and at least the minimums below.
MINIKUBE_NODE_HEADROOM_PERCENT = 25
MINIKUBE_NODE_MIN_CPUS = 2
MINIKUBE_NODE_MIN_MEMORY_GIB = 4
_GIB = 1024**3
#: Node 1 also runs the kube-system pods beside the control plane: kube-apiserver
#: 250m, kube-controller-manager 200m, kube-scheduler 100m, etcd 100m, coredns
#: 100m, calico-node 250m and metrics-server 100m. minikube sizes every node
#: alike, so the reserve applies to all three.
MINIKUBE_SYSTEM_RESERVE_MILLICORES = 1100
MINIKUBE_SYSTEM_RESERVE_MEMORY_BYTES = 1 * _GIB
#: Substrate replicas per OpNet quorum, as `BraftOpnetSubstrateComponent` renders them.
_SUBSTRATE_REPLICAS_BY_QUORUM = {"1/1": 1, "2/3": 3, "3/5": 5}


@dataclass(frozen=True)
class HostCapacity:
    """This machine's CPUs and memory, which every minikube node shares."""

    cpus: int
    memoryBytes: int


def readHostCapacity() -> HostCapacity:
    """The host's logical CPUs and physical memory."""
    pageSize = os.sysconf("SC_PAGE_SIZE")
    pages = os.sysconf("SC_PHYS_PAGES")
    return HostCapacity(cpus=int(os.cpu_count() or 0), memoryBytes=int(pageSize) * int(pages))


@dataclass(frozen=True)
class ControlPlaneRequests:
    """The summed requests of a shape's control-plane pods."""

    cpuMillicores: int
    memoryBytes: int


@dataclass(frozen=True)
class MinikubeNodeSize:
    """One minikube node's `--cpus` and `--memory` (in GiB)."""

    cpus: int
    memoryGib: int

    def startArgs(self) -> list[str]:
        return [f"--memory={self.memoryGib}g", f"--cpus={self.cpus}"]


def _cnpgOperatorRequests() -> tuple[int, int]:
    """The CloudNativePG operator Deployment's requests, from the vendored manifest."""
    for document in loadVendoredCnpgOperatorManifest():
        if document.get("kind") != "Deployment":
            continue
        if document.get("metadata", {}).get("name") != CNPG_OPERATOR_DEPLOYMENT_NAME:
            continue
        cpu = 0
        memory = 0
        for container in document["spec"]["template"]["spec"]["containers"]:
            requests = parseResourceList(
                container["resources"]["requests"], source=CNPG_OPERATOR_DEPLOYMENT_NAME
            )
            cpu += requests.cpuMillicores()
            memory += requests.memoryBytes()
        return cpu, memory
    raise ValueError(
        f"the vendored CloudNativePG manifest has no {CNPG_OPERATOR_DEPLOYMENT_NAME} Deployment"
    )


def controlPlaneRequests(shape: ClusterShape) -> ControlPlaneRequests:
    """Every control-plane workload's requests as `shape` renders them, summed.

    Each shape component once per pod: the substrate
    once per replica of its quorum, the Flow DB once per instance of its
    profile. Then the two workloads outside the shape at their own manifests'
    requests: the CloudNativePG operator and the fake identity authority
    (CLUSTER_SHAPES_DESIGN.md section 8).
    """
    shape = resolveShape(shape)
    components = shape.spec.components
    flowDbInstances = (
        FlowDbComponent.ha_instances if shape.spec.flowDb.profile == FLOW_DB_PROFILE_HA else 1
    )
    pods = [
        (components.opnetSubstrate, _SUBSTRATE_REPLICAS_BY_QUORUM[shape.spec.opnet.quorum]),
        (components.flowDb, flowDbInstances),
        (components.flowServer, 1),
        (components.opnetManager, 1),
        (components.clusterApiGateway, 1),
        (components.executorControl, 1),
        (components.configQuery, 1),
        (components.securityController, 1),
    ]
    cpu = sum(resources.requests.cpuMillicores() * count for resources, count in pods)
    memory = sum(resources.requests.memoryBytes() * count for resources, count in pods)
    fakeAuthority = parseResourceList(
        FAKE_IDENTITY_AUTHORITY_RESOURCES["requests"], source="fake-identity-authority"
    )
    cnpgCpu, cnpgMemory = _cnpgOperatorRequests()
    return ControlPlaneRequests(
        cpuMillicores=cpu + fakeAuthority.cpuMillicores() + cnpgCpu,
        memoryBytes=memory + fakeAuthority.memoryBytes() + cnpgMemory,
    )


def _ceilDiv(numerator: int, denominator: int) -> int:
    return -(-numerator // denominator)


def minikubeNodeSize(shape: ClusterShape) -> MinikubeNodeSize:
    """Each minikube node's size for `shape` (CLUSTER_SHAPES_DESIGN.md section 8).

    Per resource, the larger of the control-plane requests plus
    `MINIKUBE_NODE_HEADROOM_PERCENT` and the requests plus the kube-system
    reserve (`MINIKUBE_SYSTEM_RESERVE_*`), rounded up to whole CPUs and whole
    GiB, and at least `MINIKUBE_NODE_MIN_CPUS` / `MINIKUBE_NODE_MIN_MEMORY_GIB`.
    The reserve keeps a small shape's control plane from crowding out the
    kube-system pods node 1 also runs, which a percentage alone does not.
    """
    shape = resolveShape(shape)
    requests = controlPlaneRequests(shape)
    scale = 100 + MINIKUBE_NODE_HEADROOM_PERCENT
    cpus = max(
        _ceilDiv(requests.cpuMillicores * scale, 1000 * 100),
        _ceilDiv(requests.cpuMillicores + MINIKUBE_SYSTEM_RESERVE_MILLICORES, 1000),
    )
    memoryGib = max(
        _ceilDiv(requests.memoryBytes * scale, _GIB * 100),
        _ceilDiv(requests.memoryBytes + MINIKUBE_SYSTEM_RESERVE_MEMORY_BYTES, _GIB),
    )
    return MinikubeNodeSize(
        cpus=max(cpus, MINIKUBE_NODE_MIN_CPUS),
        memoryGib=max(memoryGib, MINIKUBE_NODE_MIN_MEMORY_GIB),
    )


def _shapeName(request: ProvisionRequest) -> str:
    """The shape the printed create names: the request's, else the default `test`."""
    return request.shape.metadata.name if request.shape is not None else DEFAULT_SHAPE_NAME


def localShape(request: ProvisionRequest) -> ClusterShape:
    """The request's shape as the local simulation runs it.

    Adjusted for local (CLUSTER_SHAPES_DESIGN.md section 8.1), whatever the
    caller passed: `lumectl clusters create` passes the adjusted shape it
    stores, and the adjustment is idempotent, so a shape is never sized as
    written here. None is the built-in `test`.
    """
    shape = request.shape if request.shape is not None else loadBuiltinShape(DEFAULT_SHAPE_NAME)
    return adjustShapeForProvider(providerId=PROVIDER_LOCAL, shape=shape).adjusted


def _smallerShapeName(name: str) -> str:
    """The next smaller built-in shape than `name`, or "" for the smallest or a custom one."""
    if name not in BUILTIN_SHAPE_NAMES:
        return ""
    index = BUILTIN_SHAPE_NAMES.index(name)
    return BUILTIN_SHAPE_NAMES[index - 1] if index > 0 else ""


def hostCapacityShortfall(
    *, shape: ClusterShape, requestedName: str, host: HostCapacity
) -> str:
    """Why this host cannot hold the local simulation of `shape`, or "" when it can.

    Every one of the three minikube nodes is sized alike (`minikubeNodeSize`),
    so the host needs three times the node size in CPUs and in memory
    (CLUSTER_SHAPES_DESIGN.md section 8). The refusal names each shortfall and
    a smaller shape when there is one.
    """
    size = minikubeNodeSize(shape)
    nodes = kubernetesExecutor.MINIKUBE_TOTAL_NODE_COUNT
    neededCpus = size.cpus * nodes
    neededMemoryGib = size.memoryGib * nodes
    hostMemoryGib = host.memoryBytes / _GIB
    shortfalls: list[str] = []
    if host.cpus < neededCpus:
        shortfalls.append(f"{neededCpus} CPUs (this host has {host.cpus})")
    if host.memoryBytes < neededMemoryGib * _GIB:
        shortfalls.append(f"{neededMemoryGib} GiB of memory (this host has {hostMemoryGib:.1f} GiB)")
    if not shortfalls:
        return ""
    smaller = _smallerShapeName(requestedName)
    suggestion = (
        f"Try a smaller shape: --shape={smaller}."
        if smaller
        else f"--shape={requestedName} is the smallest built-in shape; free CPUs or memory on this host."
    )
    return (
        f"--shape={requestedName} on --provider=local needs {nodes} minikube nodes of "
        f"{size.cpus} CPUs and {size.memoryGib} GiB each: "
        f"{' and '.join(shortfalls)}. Nothing was started. {suggestion}"
    )


class LocalProvisioner(ClusterProvisioner):
    def __init__(
        self,
        *,
        sleep_fn: SleepFn = time.sleep,
        which_fn: Callable[[str], str | None] = shutil.which,
        host_capacity_fn: Callable[[], HostCapacity] = readHostCapacity,
    ) -> None:
        self._sleepFn = sleep_fn
        self._whichFn = which_fn
        self._hostCapacityFn = host_capacity_fn
        self._sudoKeepaliveProcess: subprocess.Popen[bytes] | None = None

    def providerId(self) -> str:
        return "local"

    def provision(self, *, request: ProvisionRequest) -> ProvisionResult:
        self._requireHostTools()
        self.requireHostCapacity(request=request)
        self._requireSudoSession()
        try:
            self._startMinikubeRobust(request=request)
            self._reconcileHostRoutingPolicy(request=request)
            self._switchKubectlContext(request=request)
            self._waitForKubeApiReady(request=request)
            context = self.resolveRuntimeContext(request=request)
            return ProvisionResult(
                runtime_context=context,
                created=True,
                message=self.renderLaunchCommand(request=request, context=context),
            )
        finally:
            self._stopSudoKeepalive()

    def requireHostCapacity(self, *, request: ProvisionRequest) -> None:
        """Refuse before minikube starts when this host cannot hold the three nodes.

        Raises:
            RuntimeError: the host has less than three times the node size in
                CPUs or memory (an environment error, exit `12` from lumectl);
                the message names each shortfall and a smaller shape
                (CLUSTER_SHAPES_DESIGN.md section 8).
        """
        shortfall = hostCapacityShortfall(
            shape=localShape(request),
            requestedName=_shapeName(request),
            host=self._hostCapacityFn(),
        )
        if shortfall:
            raise RuntimeError(shortfall)

    def teardown(self, *, request: ProvisionRequest) -> None:
        self._requireHostTools()
        self._requireSudoSession()
        try:
            self._removeHostRoutingPolicy(request=request)
            print("==> Stopping minikube...")
            self._resetMinikubeProfile(request=request, requireDeleted=True)
        finally:
            self._stopSudoKeepalive()

    def resolveRuntimeContext(self, *, request: ProvisionRequest) -> ClusterRuntimeContext:
        public_host = request.public_host or self._getPublicHost(request=request)
        executor_type = self._executorType(request=request)
        return ClusterRuntimeContext(
            provider_id=self.providerId(),
            require_tls=request.require_tls,
            kube_context=self._kubeContext(request=request),
            namespace=request.namespace or DEFAULT_LOCAL_NAMESPACE,
            public_host=public_host,
            executor_type=executor_type,
            # The Pod range stays empty: minikube uses the cluster Pod CIDR and a
            # dedicated namespace rather than a second VPC subnet, so it has no
            # named Pod range to carry.
            executor_operator_pod_range_name="",
            oci_registry_type=request.oci_registry_type or "gcr",
            cluster_id="",
            cluster_name=request.cluster_name,
        )

    def renderLaunchCommand(
        self,
        *,
        request: ProvisionRequest,
        context: ClusterRuntimeContext,
    ) -> str:
        executor_type = (
            str(context.executor_type).strip() or kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES
        )
        # The installed lumectl deploys from the release tag; a developer
        # swaps --release=stable for --build.
        deploy_lines = [
            "  lumectl clusters create \\",
            "    --provider=local \\",
            f"    --context={context.kube_context} \\",
            f"    --namespace={context.namespace} \\",
            f"    --public-host={context.public_host} \\",
            f"    --oci-registry-type={context.oci_registry_type} \\",
            f"    --shape={_shapeName(request)} \\",
            "    --release=stable",
        ]
        # The simulation's node split (CLUSTER_SHAPES_DESIGN.md section 8).
        operator_count = (
            kubernetesExecutor.MINIKUBE_TOTAL_NODE_COUNT
            - kubernetesExecutor.MINIKUBE_CONTROL_NODE_COUNT
        )
        executor_summary = (
            f"Nodes: {kubernetesExecutor.MINIKUBE_CONTROL_NODE_COUNT} control node "
            f"({kubernetesExecutor.CONTROL_POOL_LABEL_KEY}="
            f"{kubernetesExecutor.CONTROL_POOL_LABEL_VALUE}) and {operator_count} operator "
            f"nodes ({kubernetesExecutor.OPERATOR_NODE_CLASS_LABEL_KEY}="
            f"{kubernetesExecutor.OPERATOR_NODE_CLASS_OPERATOR}, tainted "
            f"{kubernetesExecutor.OPERATOR_NODE_CLASS_TAINT_EFFECT})\n"
        )
        return (
            "==> Local cluster is ready.\n\n"
            f"Kubectl context: {context.kube_context}\n"
            f"Namespace: {context.namespace}\n"
            f"Public host: {context.public_host}\n"
            f"Executor type: {executor_type}\n"
            f"{executor_summary}\n"
            "Create with:\n"
            + "\n".join(deploy_lines)
            + "\n\n"
            # Named as the create above records it: by its context, since that
            # command gives it no name argument.
            "When you are done, tear the cluster down with:\n"
            f"  lumectl clusters delete {context.kube_context} \\\n"
            "    --provider=local\n"
        )

    def reconcileHostRouting(self, *, request: ProvisionRequest) -> None:
        self._requireSudoSession()
        try:
            self._reconcileHostRoutingPolicy(request=request)
        finally:
            self._stopSudoKeepalive()

    def prepareLaunchCommand(self, *, request: ProvisionRequest) -> str:
        if not self._isMinikubeControlPlaneRunning(request=request):
            raise RuntimeError("minikube is not running. Run create first.")
        self._switchKubectlContext(request=request)
        self._waitForKubeApiReady(request=request)
        return self.renderLaunchCommand(
            request=request,
            context=self.resolveRuntimeContext(request=request),
        )

    def _kubeContext(self, *, request: ProvisionRequest) -> str:
        return request.kube_context or DEFAULT_LOCAL_KUBE_CONTEXT

    def _executorType(self, *, request: ProvisionRequest) -> str:
        normalized = str(request.executor_type).strip().lower()
        return normalized or kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES

    def _isKubernetesExecutor(self, *, request: ProvisionRequest) -> bool:
        return kubernetesExecutor.isKubernetesExecutorType(self._executorType(request=request))

    def _minikubeDockerNetwork(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get("minikube_docker_network", "")).strip()
        return configured or DEFAULT_MINIKUBE_DOCKER_NETWORK

    def _hostRoutingChain(self, *, request: ProvisionRequest) -> str:
        configured = str(request.config.get("host_routing_chain", "")).strip()
        return configured or DEFAULT_HOST_ROUTING_CHAIN

    def _runCommand(
        self,
        *,
        command: list[str],
        check: bool = True,
        stdout = None,
        stderr = None,
        stdin = None,
        start_new_session: bool = False,
    ) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            command,
            check=check,
            stdout=stdout,
            stderr=stderr,
            stdin=stdin,
            start_new_session=start_new_session,
        )

    def _captureCommand(self, *, command: list[str], check: bool = True) -> str:
        completed = subprocess.run(
            command,
            check=check,
            capture_output=True,
            text=True,
        )
        return completed.stdout.strip()

    def _startBackgroundCommand(
        self,
        *,
        command: list[str],
        stdout = None,
        stderr = None,
        stdin = None,
        start_new_session: bool = False,
    ) -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            command,
            stdout=stdout,
            stderr=stderr,
            stdin=stdin,
            start_new_session=start_new_session,
        )

    def _retry(
        self,
        *,
        max_attempts: int,
        sleep_seconds: int,
        fn: Callable[[], None],
        description: str,
    ) -> None:
        attempt = 1
        while True:
            try:
                fn()
                return
            except subprocess.CalledProcessError:
                if attempt >= max_attempts:
                    raise
                print(f"    Attempt {attempt}/{max_attempts} failed for: {description}")
                print(f"    Retrying in {sleep_seconds}s...")
                self._sleepFn(float(sleep_seconds))
                attempt += 1

    def _requireHostTools(self) -> None:
        """Refuse before any work when a tool the local provider runs is missing."""
        missing = [tool for tool in LOCAL_HOST_TOOLS if self._whichFn(tool) is None]
        if missing:
            raise RuntimeError(
                f"{', '.join(missing)} not found in PATH. The local provider needs "
                "minikube, kubectl and docker on this machine. The "
                "actgraph-local-k8s-tools package installs minikube and kubectl."
            )

    def _requireSudoSession(self) -> None:
        if shutil.which("sudo") is None:
            raise RuntimeError("sudo is required to manage host routing policy.")
        print("==> Validating sudo session...")
        self._runCommand(command=["sudo", "-v"])
        self._startSudoKeepalive()

    def _startSudoKeepalive(self) -> None:
        self._stopSudoKeepalive()
        self._sudoKeepaliveProcess = self._startBackgroundCommand(
            command=[
                "bash",
                "-lc",
                "while true; do sudo -n true >/dev/null 2>&1 || exit 0; sleep 30; done",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )

    def _stopSudoKeepalive(self) -> None:
        if self._sudoKeepaliveProcess is None:
            return
        if self._sudoKeepaliveProcess.poll() is None:
            self._sudoKeepaliveProcess.terminate()
            try:
                self._sudoKeepaliveProcess.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._sudoKeepaliveProcess.kill()
                self._sudoKeepaliveProcess.wait(timeout=5)
        self._sudoKeepaliveProcess = None

    def _minikubeCommand(self, *, request: ProvisionRequest, args: list[str]) -> list[str]:
        return ["minikube", f"--profile={self._kubeContext(request=request)}", *args]

    def _runKubectl(self, *, request: ProvisionRequest, args: list[str]) -> None:
        self._runCommand(command=["kubectl", "--context", self._kubeContext(request=request), *args])

    def _dockerInspect(self, *, network: str, format_value: str) -> str:
        return self._captureCommand(
            command=["docker", "network", "inspect", network, "--format", format_value]
        ).strip()

    def _dockerNetworkExists(self, *, network: str) -> bool:
        return self._runCommand(
            command=["docker", "network", "inspect", network],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ).returncode == 0

    def _getMinikubeDockerSubnet(self, *, request: ProvisionRequest) -> str:
        subnet = self._dockerInspect(
            network=self._minikubeDockerNetwork(request=request),
            format_value="{{(index .IPAM.Config 0).Subnet}}",
        )
        if not subnet:
            raise RuntimeError(
                f"failed to resolve subnet for docker network '{self._minikubeDockerNetwork(request=request)}'."
            )
        return subnet

    def _getMinikubeDockerGatewayIp(self, *, request: ProvisionRequest) -> str:
        gateway_ip = self._dockerInspect(
            network=self._minikubeDockerNetwork(request=request),
            format_value="{{(index .IPAM.Config 0).Gateway}}",
        )
        if not gateway_ip:
            raise RuntimeError(
                f"failed to resolve gateway for docker network '{self._minikubeDockerNetwork(request=request)}'."
            )
        return gateway_ip

    def _getMinikubeDockerBridgeInterface(self, *, request: ProvisionRequest) -> str:
        bridge_if = self._dockerInspect(
            network=self._minikubeDockerNetwork(request=request),
            format_value='{{index .Options "com.docker.network.bridge.name"}}',
        )
        if bridge_if:
            return bridge_if

        network_id = self._dockerInspect(
            network=self._minikubeDockerNetwork(request=request),
            format_value="{{.Id}}",
        )
        if not network_id:
            raise RuntimeError(
                f"failed to resolve docker network id for '{self._minikubeDockerNetwork(request=request)}'."
            )
        return f"br-{network_id[:12]}"

    def _getDefaultDockerBridgeSubnet(self) -> str:
        subnet = self._dockerInspect(network="bridge", format_value="{{(index .IPAM.Config 0).Subnet}}")
        if not subnet:
            raise RuntimeError("failed to resolve subnet for docker network 'bridge'.")
        return subnet

    def _isMinikubeControlPlaneRunning(self, *, request: ProvisionRequest) -> bool:
        status_output = self._captureCommand(
            command=self._minikubeCommand(request=request, args=["status"]),
            check=False,
        )
        return (
            "host: Running" in status_output
            and "kubelet: Running" in status_output
            and "apiserver: Running" in status_output
        )

    def _installMinikubeNodeReturnRoute(
        self,
        *,
        request: ProvisionRequest,
        docker_bridge_subnet: str,
        minikube_gateway_ip: str,
    ) -> None:
        if not docker_bridge_subnet or not minikube_gateway_ip:
            return
        if not self._isMinikubeControlPlaneRunning(request=request):
            return
        result = self._runCommand(
            command=self._minikubeCommand(
                request=request,
                args=[
                    "ssh",
                    "--",
                    f"sudo ip route replace {docker_bridge_subnet} via {minikube_gateway_ip} dev eth0",
                ],
            ),
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if result.returncode != 0:
            print(
                "WARNING: failed to install minikube return route "
                f"{docker_bridge_subnet} via {minikube_gateway_ip}."
            )

    def _removeHostRoutingPolicy(self, *, request: ProvisionRequest) -> None:
        chain = self._hostRoutingChain(request=request)
        print(f"==> Removing host routing policy chain '{chain}'...")
        while (
            self._runCommand(
                command=["sudo", "iptables", "-C", "DOCKER-USER", "-j", chain],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ).returncode
            == 0
        ):
            self._runCommand(
                command=["sudo", "iptables", "-D", "DOCKER-USER", "-j", chain],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        self._runCommand(
            command=["sudo", "iptables", "-F", chain],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self._runCommand(
            command=["sudo", "iptables", "-X", chain],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def _installHostRoutingPolicy(self, *, request: ProvisionRequest) -> None:
        if self._minikubeDockerNetwork(request=request) == "bridge":
            print("==> Minikube is using docker 'bridge'; extra host routing policy is not required.")
            self._removeHostRoutingPolicy(request=request)
            return

        minikube_subnet = self._getMinikubeDockerSubnet(request=request)
        minikube_bridge_if = self._getMinikubeDockerBridgeInterface(request=request)
        minikube_gateway_ip = self._getMinikubeDockerGatewayIp(request=request)
        docker_bridge_subnet = self._getDefaultDockerBridgeSubnet()

        print(
            "==> Installing host routing policy "
            f"for minikube subnet {minikube_subnet} via {minikube_bridge_if}..."
        )
        self._runCommand(command=["sudo", "sysctl", "-w", "net.ipv4.ip_forward=1"], stdout=subprocess.DEVNULL)

        self._removeHostRoutingPolicy(request=request)
        chain = self._hostRoutingChain(request=request)

        docker_user_exists = self._runCommand(
            command=["sudo", "iptables", "-n", "-L", "DOCKER-USER"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if docker_user_exists.returncode != 0:
            raise RuntimeError("DOCKER-USER chain not found. Is Docker running?")

        self._runCommand(command=["sudo", "iptables", "-N", chain])
        self._runCommand(
            command=["sudo", "iptables", "-A", chain, "-d", minikube_subnet, "-o", minikube_bridge_if, "-j", "ACCEPT"]
        )
        self._runCommand(
            command=[
                "sudo",
                "iptables",
                "-A",
                chain,
                "-s",
                minikube_subnet,
                "-i",
                minikube_bridge_if,
                "-m",
                "conntrack",
                "--ctstate",
                "ESTABLISHED,RELATED",
                "-j",
                "ACCEPT",
            ]
        )
        self._runCommand(command=["sudo", "iptables", "-A", chain, "-j", "RETURN"])
        self._runCommand(command=["sudo", "iptables", "-I", "DOCKER-USER", "1", "-j", chain])
        self._installMinikubeNodeReturnRoute(
            request=request,
            docker_bridge_subnet=docker_bridge_subnet,
            minikube_gateway_ip=minikube_gateway_ip,
        )

    def _reconcileHostRoutingPolicy(self, *, request: ProvisionRequest) -> None:
        if self._isMinikubeControlPlaneRunning(request=request) and self._dockerNetworkExists(
            network=self._minikubeDockerNetwork(request=request)
        ):
            self._installHostRoutingPolicy(request=request)
            return
        print("==> Minikube is not running; cleaning up host routing policy.")
        self._removeHostRoutingPolicy(request=request)

    def _resetMinikubeProfile(
        self, *, request: ProvisionRequest, requireDeleted: bool = False
    ) -> None:
        """Stop the profile and delete it.

        `minikube stop` exits non-zero (85) for a profile that does not exist,
        so it is never checked; the delete decides. `minikube delete` of a
        missing profile exits 0, so a non-zero delete means the profile may
        still be there: with `requireDeleted` (teardown) that raises. The start
        loop resets without it and goes on to its next attempt either way.

        Raises:
            RuntimeError: `requireDeleted` and `minikube delete` exited
                non-zero; the message names the command.
        """
        print("==> Resetting minikube profile...")
        self._runCommand(
            command=self._minikubeCommand(request=request, args=["stop"]),
            check=False,
        )
        deleteCommand = self._minikubeCommand(request=request, args=["delete", "--purge"])
        completed = self._runCommand(command=deleteCommand, check=False)
        if requireDeleted and completed.returncode != 0:
            raise RuntimeError(
                f"{' '.join(deleteCommand)} exited {completed.returncode}; the minikube "
                "profile may still exist."
            )

    def _enableMinikubeAddonWithRetry(self, *, request: ProvisionRequest, addon: str) -> None:
        max_attempts = 10
        attempt = 1
        print(f"==> Ensuring minikube addon '{addon}' is enabled...")
        while True:
            result = self._runCommand(
                command=self._minikubeCommand(request=request, args=["addons", "enable", addon]),
                check=False,
            )
            if result.returncode == 0:
                print(f"    Addon '{addon}' enabled.")
                return
            if attempt >= max_attempts:
                raise RuntimeError(
                    f"failed to enable minikube addon '{addon}' after {max_attempts} attempts."
                )
            print(f"    Addon '{addon}' enable failed (attempt {attempt}/{max_attempts}).")
            try:
                self._waitForKubeApiReady(request=request)
            except subprocess.CalledProcessError:
                pass
            self._sleepFn(3.0)
            attempt += 1

    def _switchKubectlContext(self, *, request: ProvisionRequest) -> None:
        print(f"==> Switching kubectl context to {self._kubeContext(request=request)}...")
        self._retry(
            max_attempts=20,
            sleep_seconds=2,
            fn=lambda: self._runCommand(
                command=["kubectl", "config", "use-context", self._kubeContext(request=request)]
            ),
            description=f"kubectl config use-context {self._kubeContext(request=request)}",
        )

    def _waitForKubeApiReady(self, *, request: ProvisionRequest) -> None:
        print("==> Waiting for Kubernetes API server readiness...")
        self._retry(
            max_attempts=90,
            sleep_seconds=2,
            fn=lambda: self._runKubectl(request=request, args=["get", "--raw=/readyz"]),
            description="kubectl get --raw=/readyz",
        )
        self._retry(
            max_attempts=60,
            sleep_seconds=2,
            fn=lambda: self._runKubectl(request=request, args=["get", "nodes"]),
            description="kubectl get nodes",
        )
        self._retry(
            max_attempts=30,
            sleep_seconds=2,
            fn=lambda: self._runKubectl(
                request=request,
                args=["wait", "--for=condition=Ready", "nodes", "--all", "--timeout=10s"],
            ),
            description="kubectl wait --for=condition=Ready nodes --all --timeout=10s",
        )
        print("    Kubernetes API server is ready.")

    def minikubeStartArgs(self, *, request: ProvisionRequest, profile_exists: bool) -> list[str]:
        """The `minikube start` arguments for this cluster.

        The Kubernetes operator executor needs three nodes, Calico so that
        NetworkPolicy is actually enforced, and a Kubernetes version new enough
        for native sidecars. None of the three is added for `local`, so that
        profile starts exactly as it did before.

        Every node is sized from the request's shape as local adjusts it
        (`localShape`, `minikubeNodeSize`, CLUSTER_SHAPES_DESIGN.md sections 8
        and 8.1), the default `test` when it names none: the deploy renders the
        adjusted shape's control plane, which minikube's default node size does
        not hold. `run_cluster_smoke_tests.sh` starts a profile with the same
        size for `test`.

        Each `--insecure-registry` value is added only when the start creates
        the profile. minikube keeps the setting in the profile and does not
        apply it to a profile that already exists.
        """
        args = [
            "start",
            "--install-addons=false",
            f"--network={self._minikubeDockerNetwork(request=request)}",
        ]
        if self._isKubernetesExecutor(request=request):
            args.extend(
                [
                    f"--nodes={kubernetesExecutor.MINIKUBE_TOTAL_NODE_COUNT}",
                    f"--cni={kubernetesExecutor.MINIKUBE_CNI}",
                    f"--kubernetes-version={kubernetesExecutor.DEFAULT_MINIKUBE_KUBERNETES_VERSION}",
                ]
            )
        args.extend(minikubeNodeSize(localShape(request)).startArgs())
        if not profile_exists:
            args.extend(f"--insecure-registry={value}" for value in request.insecure_registries)
        return args

    def _insecureRegistriesProfileExists(self, *, request: ProvisionRequest) -> bool:
        """Whether the profile exists, read only when there are values to apply.

        With no `--insecure-registry` values the answer changes nothing, so no
        `minikube profile list` is run. When the profile exists, prints the one
        warning that the values are not applied to it.
        """
        if not request.insecure_registries:
            return False
        if not self.readMinikubeProfileFacts(request=request).exists:
            return False
        profile = self._kubeContext(request=request)
        print(
            f"WARNING: --insecure-registry is a setting of the minikube profile '{profile}' "
            "and is not applied to an existing profile. Recreate the profile for it to "
            f"take effect: minikube delete --profile={profile}, then run this command again."
        )
        return True

    def _printInsecureRegistriesOnRecreate(self, *, request: ProvisionRequest) -> None:
        """Say that the profile a reset deleted is created again with the values.

        An earlier warning may have said the values are not applied; after a
        reset they are.
        """
        if not request.insecure_registries:
            return
        print(
            f"    The profile is created again with --insecure-registry "
            f"{', '.join(request.insecure_registries)}."
        )

    def _startMinikubeRobust(self, *, request: ProvisionRequest) -> None:
        # Gated on the profile *existing*, not on it running. A profile created
        # before the opt-in existed -- one node, default CNI -- is the case that
        # must be refused, and it is usually stopped rather than running. Neither
        # `--cni` nor `--kubernetes-version` can be changed by a start, so
        # starting such a profile with the opt-in's flags fails deterministically
        # and the loop below responds by resetting the profile, which purges every
        # minikube profile on the machine. Raising here is what keeps that
        # unreachable from a topology mismatch: the reset path stays reserved for
        # a genuinely broken start of a profile this provisioner created.
        if self._isKubernetesExecutor(request=request):
            self.validateMinikubeProfileForOperatorExecutor(request=request)
        profile_exists = self._insecureRegistriesProfileExists(request=request)
        max_attempts = 3
        attempt = 1
        while attempt <= max_attempts:
            print(f"==> Starting minikube (attempt {attempt}/{max_attempts})...")
            result = self._runCommand(
                command=self._minikubeCommand(
                    request=request,
                    args=self.minikubeStartArgs(request=request, profile_exists=profile_exists),
                ),
                check=False,
            )
            if result.returncode == 0:
                if not self._retryMinikubeHealthy(request=request):
                    print("    minikube reported unhealthy control-plane after start.")
                    self._runCommand(
                        command=self._minikubeCommand(request=request, args=["status"]),
                        check=False,
                    )
                    self._runCommand(
                        command=[
                            *self._minikubeCommand(request=request, args=["logs", "--problems"]),
                        ],
                        check=False,
                    )
                    self._resetMinikubeProfile(request=request)
                    # The reset deleted the profile, so the next start creates it.
                    profile_exists = False
                    if attempt < max_attempts:
                        self._printInsecureRegistriesOnRecreate(request=request)
                    self._sleepFn(5.0)
                    attempt += 1
                    continue
                self._switchKubectlContext(request=request)
                self._waitForKubeApiReady(request=request)
                self._enableMinikubeAddonWithRetry(request=request, addon="default-storageclass")
                self._enableMinikubeAddonWithRetry(request=request, addon="storage-provisioner")
                self._enableMinikubeAddonWithRetry(request=request, addon="metrics-server")
                if self._isKubernetesExecutor(request=request):
                    self.configureMinikubeOperatorNodes(request=request)
                    self.validateMinikubeOperatorTopology(request=request)
                return
            print(f"    minikube start attempt {attempt} failed; resetting profile and retrying...")
            self._resetMinikubeProfile(request=request)
            profile_exists = False
            if attempt < max_attempts:
                self._printInsecureRegistriesOnRecreate(request=request)
            self._sleepFn(5.0)
            attempt += 1
        raise RuntimeError(f"minikube failed to start after {max_attempts} attempts.")

    def readMinikubeProfileFacts(
        self, *, request: ProvisionRequest
    ) -> kubernetesExecutor.MinikubeProfileFacts:
        """Read the profile's on-disk config. Read-only, and works while stopped.

        `minikube profile list` reads `~/.minikube/profiles/<name>/config.json`,
        so node count, CNI, and Kubernetes version are all available for a stopped
        profile -- unlike anything reachable through `kubectl`. Profiles minikube
        reports as invalid still count as existing: they are on disk and a purge
        would take them with it.
        """
        raw = self._captureCommand(
            command=["minikube", "profile", "list", "-o", "json"],
            check=False,
        )
        try:
            parsed = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            parsed = {}
        profile = self._kubeContext(request=request)
        for group in ("valid", "invalid"):
            for entry in parsed.get(group, []) or []:
                if not isinstance(entry, dict):
                    continue
                if str(entry.get("Name", "")) != profile:
                    continue
                config = entry.get("Config", {}) or {}
                kubernetes_config = config.get("KubernetesConfig", {}) or {}
                return kubernetesExecutor.MinikubeProfileFacts(
                    exists=True,
                    node_count=len(config.get("Nodes", []) or []),
                    cni=str(kubernetes_config.get("CNI", "") or ""),
                    kubernetes_version=str(
                        kubernetes_config.get("KubernetesVersion", "") or ""
                    ),
                )
        return kubernetesExecutor.MinikubeProfileFacts(exists=False)

    def validateMinikubeProfileForOperatorExecutor(self, *, request: ProvisionRequest) -> None:
        """Refuse an existing profile that a start cannot reshape.

        Raises rather than repairing. Repairing would mean deleting a cluster the
        user did not ask to lose, and `minikube delete --purge` takes every other
        profile on the machine with it.
        """
        profile_facts = self.readMinikubeProfileFacts(request=request)
        findings = kubernetesExecutor.evaluateMinikubeProfileConfig(profile_facts)
        if findings:
            raise RuntimeError(
                kubernetesExecutor.buildMinikubeRejectionMessage(
                    profile=self._kubeContext(request=request),
                    findings=findings,
                )
            )
        if not profile_facts.exists:
            return
        # The config matches. A running profile can additionally be checked for
        # the live node count, Calico, and kubelet state before it is reused --
        # the properties a start cannot change. The node split is deliberately
        # not checked here: the start reconfigures it moments later.
        if not self._isMinikubeControlPlaneRunning(request=request):
            return
        self._switchKubectlContext(request=request)
        self._waitForKubeApiReady(request=request)
        self.validateMinikubeOperatorTopology(request=request, require_pools=False)

    def _captureKubectl(self, *, request: ProvisionRequest, args: list[str], check: bool = True) -> str:
        return self._captureCommand(
            command=["kubectl", "--context", self._kubeContext(request=request), *args],
            check=check,
        )

    def readMinikubeNodeFacts(
        self, *, request: ProvisionRequest
    ) -> tuple[kubernetesExecutor.KubectlNodeFacts, ...]:
        """Read every node's labels, taints, kubelet version and readiness, by name."""
        return kubernetesExecutor.parseNodeFacts(
            self._captureKubectl(request=request, args=["get", "nodes", "-o", "json"])
        )

    def _isCalicoPresent(self, *, request: ProvisionRequest) -> bool:
        return bool(
            self._captureKubectl(
                request=request,
                args=[
                    "get",
                    "daemonset",
                    kubernetesExecutor.MINIKUBE_CALICO_DAEMONSET_NAME,
                    "-n",
                    kubernetesExecutor.MINIKUBE_CALICO_DAEMONSET_NAMESPACE,
                    "-o",
                    "jsonpath={.metadata.name}",
                ],
                check=False,
            ).strip()
        )

    def configureMinikubeOperatorNodes(self, *, request: ProvisionRequest) -> None:
        """Label node 1 the control node and taint nodes 2 and 3 operator nodes.

        The simulation's node split (CLUSTER_SHAPES_DESIGN.md section 8), in
        name order -- the order minikube names them. Node 1 gets the control
        label every control-plane workload requires and loses the operator
        class if a reused profile gave it one; nodes 2 and 3 get the operator
        class's label and taint, which every operator Pod selects and
        tolerates, and lose the control label. Every write is `--overwrite`, so
        a repeat is a no-op.

        The one marker an earlier revision left behind --
        `kubernetesExecutor.LEGACY_NODE_ROLE_MARKER_KEY` -- is stripped in the
        same pass, and no other label is touched: a node's other labels belong
        to whoever put them there.

        Applied on every start rather than only on a freshly created profile, so
        a profile that predates the split gains it on the next
        `clusters create`.
        """
        nodes = self.readMinikubeNodeFacts(request=request)
        if len(nodes) != kubernetesExecutor.MINIKUBE_TOTAL_NODE_COUNT:
            raise RuntimeError(
                f"expected {kubernetesExecutor.MINIKUBE_TOTAL_NODE_COUNT} minikube nodes "
                f"but found {len(nodes)}: "
                f"{', '.join(node.name for node in nodes) or '<none>'}."
            )
        controlKey = kubernetesExecutor.CONTROL_POOL_LABEL_KEY
        classKey = kubernetesExecutor.OPERATOR_NODE_CLASS_LABEL_KEY
        classValue = kubernetesExecutor.OPERATOR_NODE_CLASS_OPERATOR
        taintEffect = kubernetesExecutor.OPERATOR_NODE_CLASS_TAINT_EFFECT
        controlCount = kubernetesExecutor.MINIKUBE_CONTROL_NODE_COUNT
        for node in nodes[:controlCount]:
            print(f"==> Labelling minikube node {node.name} the control node...")
            self._runKubectl(
                request=request,
                args=[
                    "label",
                    "node",
                    node.name,
                    f"{controlKey}={kubernetesExecutor.CONTROL_POOL_LABEL_VALUE}",
                    "--overwrite",
                ],
            )
            if classKey in node.labels:
                self._runKubectl(request=request, args=["label", "node", node.name, f"{classKey}-"])
            if kubernetesExecutor.hasTaintKey(node=node, key=classKey):
                self._runKubectl(request=request, args=["taint", "node", node.name, f"{classKey}-"])
            self._removeLegacyNodeRoleMarker(request=request, node=node)
        for node in nodes[controlCount:]:
            print(f"==> Labelling and tainting minikube node {node.name} an operator node...")
            self._runKubectl(
                request=request,
                args=["label", "node", node.name, f"{classKey}={classValue}", "--overwrite"],
            )
            self._runKubectl(
                request=request,
                args=[
                    "taint",
                    "node",
                    node.name,
                    f"{classKey}={classValue}:{taintEffect}",
                    "--overwrite",
                ],
            )
            if controlKey in node.labels:
                self._runKubectl(request=request, args=["label", "node", node.name, f"{controlKey}-"])
            self._removeLegacyNodeRoleMarker(request=request, node=node)

    def _removeLegacyNodeRoleMarker(
        self,
        *,
        request: ProvisionRequest,
        node: kubernetesExecutor.KubectlNodeFacts,
    ) -> None:
        """Strip the pre-pool role label and taint from one node.

        Exactly one key, named -- `kubernetesExecutor.LEGACY_NODE_ROLE_MARKER_KEY`
        -- and each half removed only when the node carries it. Anything broader
        would be this provisioner deleting labels it never wrote: a node may
        legitimately carry `team=blue` or `gpu=true`, and a reconcile that
        quietly removed them would be a much worse bug than a leftover marker.
        """
        marker_key = kubernetesExecutor.LEGACY_NODE_ROLE_MARKER_KEY
        if marker_key in node.labels:
            self._runKubectl(request=request, args=["label", "node", node.name, f"{marker_key}-"])
        if kubernetesExecutor.hasTaintKey(node=node, key=marker_key):
            self._runKubectl(request=request, args=["taint", "node", node.name, f"{marker_key}-"])

    def validateMinikubeOperatorTopology(
        self,
        *,
        request: ProvisionRequest,
        require_pools: bool = True,
    ) -> None:
        """Reject a profile that does not match the operator executor topology.

        `require_pools=False` is the pre-start pass over a profile that is being
        reused. The node split is the next thing a start reconfigures, so
        demanding it before the reconfigure would refuse exactly the profile the
        reconfigure repairs; node count, CNI, and kubelet are what a start
        cannot change, and those are checked either way.
        """
        findings = kubernetesExecutor.evaluateMinikubeTopology(
            nodes=self.readMinikubeNodeFacts(request=request),
            calico_present=self._isCalicoPresent(request=request),
            require_pools=require_pools,
        )
        if not findings:
            return
        raise RuntimeError(
            kubernetesExecutor.buildMinikubeRejectionMessage(
                profile=self._kubeContext(request=request),
                findings=findings,
            )
        )

    def _retryMinikubeHealthy(self, *, request: ProvisionRequest) -> bool:
        try:
            self._retry(
                max_attempts=30,
                sleep_seconds=2,
                fn=lambda: self._assertMinikubeRunning(request=request),
                description="minikube control-plane running",
            )
            return True
        except subprocess.CalledProcessError:
            return False

    def _assertMinikubeRunning(self, *, request: ProvisionRequest) -> None:
        if not self._isMinikubeControlPlaneRunning(request=request):
            raise subprocess.CalledProcessError(returncode=1, cmd="minikube status")

    def _getPublicHost(self, *, request: ProvisionRequest) -> str:
        public_host = self._captureCommand(command=self._minikubeCommand(request=request, args=["ip"]))
        if not public_host:
            raise RuntimeError("failed to resolve minikube ip")
        return public_host
