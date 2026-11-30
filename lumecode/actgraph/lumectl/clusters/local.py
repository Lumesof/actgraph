from __future__ import annotations

import argparse
import logging
import os
import subprocess
import threading

from lumecode.actgraph.cluster.models import (
    CLUSTER_API_LOCAL_PORT,
    CLUSTER_API_SERVICE_NAME,
    CLUSTER_API_SERVICE_PORT,
)
from lumecode.actgraph.lumectl.clusters.status import BOOTSTRAP_JOB, computeClusterStatus
from lumecode.actgraph.lumectl.core.command_runner import runCommand
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.io.k8s_ops import (
    KubectlContext,
    KubectlLogSnapshot,
    buildKubectlLogs,
    buildKubectlPortForward,
    collectKubectlLogSnapshot,
    getDeploymentsJson,
    getHpaJson,
    getJobJson,
    getPodsJson,
    getServicesJson,
)

_TOOL_ENV_VAR = {
    "minikube": "LUMECTL_MINIKUBE_BIN",
    "kubectl": "LUMECTL_KUBECTL_BIN",
    "gcloud": "LUMECTL_GCLOUD_BIN",
}
_WATCH_INTERVAL_SECONDS = 2
_LOGGER = logging.getLogger(__name__)

#: The cluster API gateway's Service and port, and the local port the guidance
#: forwards it to (`lumecode.actgraph.cluster.models`, pinned there to
#: `components.py`): what `local port-forward` forwards by default, because the
#: cluster API is how a user reaches the cluster's jobs (managed cluster API
#: boundary design §14).
_CLUSTER_API_SERVICE = CLUSTER_API_SERVICE_NAME
_CLUSTER_API_SERVICE_PORT = CLUSTER_API_SERVICE_PORT
_CLUSTER_API_LOCAL_PORT = CLUSTER_API_LOCAL_PORT

_ANSI_RESET = "\x1b[0m"
_ANSI_PURPLE = "\x1b[35m"

_COMPONENT_TO_RESOURCE = {
    "flow-db": "deploy/flow-db",
    "opnet-server": "deploy/opnet-server",
    "executor-control": "deploy/executor-control",
    "flow-server": "deploy/flow-server",
    "bootstrap-job": f"job/{BOOTSTRAP_JOB}",
}


def buildKubectlContext(runtimeConfig: RuntimeConfig) -> KubectlContext:
    return KubectlContext(
        namespace=runtimeConfig.profile.namespace,
        kubeContext=runtimeConfig.profile.kubeContext,
        kubectlBinary=_toolLookupName("kubectl", runtimeConfig),
    )


def _toolLookupName(toolName: str, runtimeConfig: RuntimeConfig) -> str:
    envVar = _TOOL_ENV_VAR.get(toolName, "")
    if envVar:
        envValue = os.getenv(envVar, "").strip()
        if envValue:
            return envValue
    return runtimeConfig.profile.toolOverrides.get(toolName, toolName)


def _collectStatus(runtimeConfig: RuntimeConfig):
    context = buildKubectlContext(runtimeConfig)
    deployments = getDeploymentsJson(context)
    pods = getPodsJson(context)
    bootstrapJob = getJobJson(context, jobName=BOOTSTRAP_JOB)
    services = getServicesJson(context)
    hpas = getHpaJson(context)
    return computeClusterStatus(
        deployments=deployments,
        pods=pods,
        bootstrapJob=bootstrapJob,
        services=services,
        hpas=hpas,
    )


def _statusToData(statusResult, *, verbose: bool) -> dict:
    data = {
        "verdict": statusResult.verdict,
        "podCount": statusResult.podCount,
        "hpaCount": statusResult.hpaCount,
    }
    if not verbose:
        return data

    data["deployments"] = [
        {"name": item.name, "ready": item.ready, "reason": item.reason}
        for item in statusResult.deployments
    ]
    data["services"] = [
        {"name": item.name, "ready": item.ready, "reason": item.reason}
        for item in statusResult.services
    ]
    data["bootstrapJob"] = {
        "name": statusResult.bootstrapJob.name if statusResult.bootstrapJob else BOOTSTRAP_JOB,
        "ready": statusResult.bootstrapJob.ready if statusResult.bootstrapJob else False,
        "reason": statusResult.bootstrapJob.reason if statusResult.bootstrapJob else "unknown",
    }
    return data


def _podSummary(pod: dict) -> tuple[bool, str, str]:
    status = pod.get("status", {})
    phase = status.get("phase", "Unknown")
    if phase == "Succeeded":
        return True, phase, "Completed"
    containerStatuses = status.get("containerStatuses") or []
    if not containerStatuses:
        return phase == "Running", phase, "0/0"
    readyCount = sum(1 for cs in containerStatuses if cs.get("ready"))
    total = len(containerStatuses)
    return phase == "Running" and readyCount == total, phase, f"{readyCount}/{total}"


def _buildPodsTable(podsJson: dict, *, verbose: bool) -> str:
    items = podsJson.get("items") or []
    if not items:
        return "  (no pods found)"
    nameWidth = max(len(p.get("metadata", {}).get("name", "")) for p in items)
    rows = []
    for pod in sorted(items, key=lambda p: p.get("metadata", {}).get("name", "")):
        name = pod.get("metadata", {}).get("name", "?")
        coloredName = f"{_ANSI_PURPLE}{name}{_ANSI_RESET}"
        isReady, phase, readyStr = _podSummary(pod)
        marker = "+" if isReady else "-"
        if verbose:
            restarts = sum(
                cs.get("restartCount", 0)
                for cs in (pod.get("status", {}).get("containerStatuses") or [])
            )
            rows.append(f"  [{marker}] {coloredName}{' ' * (nameWidth - len(name))}  {readyStr:<5}  {phase:<12}  restarts={restarts}")
        else:
            rows.append(f"  [{marker}] {coloredName}{' ' * (nameWidth - len(name))}  {readyStr:<5}  {phase}")
    return "\n".join(rows)


def runClusterLocalStatus(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> CommandResponse:
    verbose = bool(args.verbose)
    context = buildKubectlContext(runtimeConfig)
    statusResult = _collectStatus(runtimeConfig)
    podsJson = getPodsJson(context)
    data = _statusToData(statusResult, verbose=True)
    data["pods"] = [
        {
            "name": p.get("metadata", {}).get("name", ""),
            "phase": (p.get("status") or {}).get("phase", "Unknown"),
            "ready": _podSummary(p)[0],
        }
        for p in sorted(
            podsJson.get("items") or [],
            key=lambda p: p.get("metadata", {}).get("name", ""),
        )
    ]
    verdict = "ready" if statusResult.verdict == "ready" else "not ready"
    podCount = len(data["pods"])
    podsTable = _buildPodsTable(podsJson, verbose=verbose)
    message = f"Cluster is {verdict}.\n\nPods ({podCount}):\n{podsTable}"
    return CommandResponse(
        command="clusters local status",
        success=True,
        message=message,
        data=data,
    )


def _logSnapshotToData(snapshot: KubectlLogSnapshot) -> dict:
    return {
        "component": snapshot.component,
        "resourceRef": snapshot.resourceRef,
        "logs": snapshot.logs,
    }


def _snapshotMessage(snapshots: list[KubectlLogSnapshot]) -> str:
    lines = [f"Collected log snapshots for {len(snapshots)} component(s)."]
    for snapshot in snapshots:
        lines.append(f"== {snapshot.component} ({snapshot.resourceRef}) ==")
        lines.append(snapshot.logs.rstrip() or "(no logs)")
    return "\n".join(lines)


def runClusterLocalLogs(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> CommandResponse:
    context = buildKubectlContext(runtimeConfig)
    component = args.component
    if component == "all":
        snapshots: list[KubectlLogSnapshot] = []
        for name, resourceRef in _COMPONENT_TO_RESOURCE.items():
            snapshots.append(
                collectKubectlLogSnapshot(
                    context,
                    component=name,
                    resourceRef=resourceRef,
                    tail=args.tail,
                    since=args.since,
                )
            )
        return CommandResponse(
            command="clusters local logs",
            success=True,
            message=_snapshotMessage(snapshots),
            data={
                "sources": [_logSnapshotToData(snapshot) for snapshot in snapshots],
            },
        )

    resourceRef = _COMPONENT_TO_RESOURCE.get(component)
    if resourceRef is None:
        raise makeError(
            ErrorType.validation,
            message=f"Unknown component: {component}",
            details={"component": component, "knownComponents": sorted(_COMPONENT_TO_RESOURCE.keys())},
        )

    if args.follow:
        argv = buildKubectlLogs(
            context,
            resourceRef=resourceRef,
            follow=True,
            tail=args.tail,
            since=args.since,
        )
        result = runCommand(argv, check=False)
        return CommandResponse(
            command="clusters local logs",
            success=result.returnCode == 0,
            message=result.stdout,
            data={
                "component": component,
                "resourceRef": resourceRef,
                "follow": True,
                "returnCode": result.returnCode,
                "stderr": result.stderr,
            },
        )

    snapshot = collectKubectlLogSnapshot(
        context,
        component=component,
        resourceRef=resourceRef,
        tail=args.tail,
        since=args.since,
    )
    return CommandResponse(
        command="clusters local logs",
        success=True,
        message=_snapshotMessage([snapshot]),
        data={
            "sources": [_logSnapshotToData(snapshot)],
        },
    )


def runClusterLocalPortForward(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> CommandResponse:
    """Forward a local cluster's Service; by default the cluster API gateway's.

    Forwarding the gateway is how a local cluster's jobs are reached: the
    response names the URL to pass as `--cluster-api-url`.
    """
    context = buildKubectlContext(runtimeConfig)
    isGateway = args.service == _CLUSTER_API_SERVICE
    remotePort = args.remote_port
    if remotePort is None:
        if not isGateway:
            raise makeError(
                ErrorType.validation,
                message=f"--remote-port is required to forward {args.service}.",
                details={"service": args.service},
            )
        remotePort = _CLUSTER_API_SERVICE_PORT
    localPort = args.local_port
    if localPort is None:
        localPort = _CLUSTER_API_LOCAL_PORT if isGateway else remotePort
    args.remote_port = remotePort
    argv = buildKubectlPortForward(
        context,
        serviceName=args.service,
        localPort=localPort,
        remotePort=args.remote_port,
        address=args.address,
    )

    proc = subprocess.Popen(argv)

    def _waiter() -> None:
        proc.wait()

    waiter = threading.Thread(target=_waiter, daemon=True)
    waiter.start()

    data = {
        "pid": proc.pid,
        "service": args.service,
        "localPort": localPort,
        "remotePort": args.remote_port,
        "address": args.address,
    }
    message = f"Forwarding from {args.address}:{localPort} -> {args.remote_port}. Use ctrl-c to stop."
    if isGateway:
        clusterApiUrl = f"http://{args.address}:{localPort}"
        data["clusterApiUrl"] = clusterApiUrl
        message = (
            f"{message} The cluster API is at {clusterApiUrl}: pass "
            f"--cluster-api-url {clusterApiUrl} to lumectl jobs, the SDK and the smoke apps."
        )
    return CommandResponse(
        command="clusters local port-forward",
        success=True,
        message=message,
        data=data,
    )


def runClusterLocalSmoke(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> CommandResponse:
    commandPath = args.commandPath
    argv = [
        "bash",
        runtimeConfig.profile.localManifestPath,
    ]

    result = runCommand(argv, check=False)
    if result.returnCode != 0:
        raise makeError(
            ErrorType.dependency,
            message=f"Smoke test failed: {commandPath}",
            details={
                "stdout": result.stdout,
                "stderr": result.stderr,
                "returnCode": result.returnCode,
            },
        )
    return CommandResponse(
        command=commandPath,
        success=True,
        message="Smoke test completed successfully.",
        data={
            "stdout": result.stdout,
            "stderr": result.stderr,
        },
    )


def addClusterLocalParsers(subparsers: argparse._SubParsersAction) -> None:
    # `local start` and `local stop` are retired: a local cluster is made with
    # `clusters create --provider local` and removed with `clusters delete`.
    localParser = subparsers.add_parser("local", help="Local cluster utilities")
    localSubparsers = localParser.add_subparsers(dest="local_command", required=True)

    statusParser = localSubparsers.add_parser("status", help="Check local cluster status")
    statusParser.add_argument("--verbose", action="store_true")
    statusParser.set_defaults(runCommand=runClusterLocalStatus, commandPath="clusters local status")

    logsParser = localSubparsers.add_parser("logs", help="View component logs")
    logsParser.add_argument("--component", required=True)
    logsParser.add_argument("--follow", action="store_true")
    logsParser.add_argument("--tail", type=int)
    logsParser.add_argument("--since")
    logsParser.set_defaults(runCommand=runClusterLocalLogs, commandPath="clusters local logs")

    portParser = localSubparsers.add_parser(
        "port-forward",
        help="Port-forward a local service; by default the cluster API gateway, for --cluster-api-url",
    )
    portParser.add_argument(
        "--service",
        default=_CLUSTER_API_SERVICE,
        help=f"The Service to forward (default: {_CLUSTER_API_SERVICE}, the cluster API gateway).",
    )
    portParser.add_argument(
        "--local-port",
        type=int,
        default=None,
        help=f"Local port (default: {_CLUSTER_API_LOCAL_PORT} for the gateway, else the remote port).",
    )
    portParser.add_argument(
        "--remote-port",
        type=int,
        default=None,
        help=f"Service port (default: {_CLUSTER_API_SERVICE_PORT} for the gateway; required otherwise).",
    )
    portParser.add_argument("--address", default="127.0.0.1")
    portParser.set_defaults(runCommand=runClusterLocalPortForward, commandPath="clusters local port-forward")

    smokeParser = localSubparsers.add_parser("smoke", help="Run local smoketest")
    smokeParser.set_defaults(runCommand=runClusterLocalSmoke, commandPath="clusters local smoke")
