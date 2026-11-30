from __future__ import annotations

import json
from dataclasses import dataclass

from lumecode.actgraph.lumectl.core.command_runner import CommandResult, runCommand
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError


@dataclass(frozen=True)
class KubectlContext:
    namespace: str
    kubeContext: str
    kubectlBinary: str = "kubectl"


def _baseKubectlArgs(context: KubectlContext) -> list[str]:
    args = [context.kubectlBinary]
    if context.kubeContext:
        args.extend(["--context", context.kubeContext])
    if context.namespace:
        args.extend(["-n", context.namespace])
    return args


def _loadJson(result: CommandResult, *, resource: str) -> dict:
    try:
        payload = json.loads(result.stdout or "{}")
    except json.JSONDecodeError as exc:
        raise makeError(
            ErrorType.config,
            message=f"kubectl returned invalid JSON for {resource}.",
            details={"resource": resource, "stdout": result.stdout, "stderr": result.stderr},
        ) from exc
    if not isinstance(payload, dict):
        raise makeError(
            ErrorType.config,
            message=f"kubectl returned non-object JSON for {resource}.",
            details={"resource": resource, "stdout": result.stdout},
        )
    return payload


def getDeploymentsJson(context: KubectlContext) -> dict:
    result = runCommand(_baseKubectlArgs(context) + ["get", "deploy", "-o", "json"], check=True)
    return _loadJson(result, resource="deployments")


def getPodsJson(context: KubectlContext) -> dict:
    result = runCommand(_baseKubectlArgs(context) + ["get", "pods", "-o", "json"], check=True)
    return _loadJson(result, resource="pods")


def getJobJson(context: KubectlContext, *, jobName: str) -> dict:
    result = runCommand(_baseKubectlArgs(context) + ["get", "job", jobName, "-o", "json"], check=False)
    if result.returnCode != 0:
        return {"items": []}
    payload = _loadJson(result, resource=f"job/{jobName}")
    return {"items": [payload]}


def getServicesJson(context: KubectlContext) -> dict:
    result = runCommand(_baseKubectlArgs(context) + ["get", "svc", "-o", "json"], check=True)
    return _loadJson(result, resource="services")


def getHpaJson(context: KubectlContext) -> dict:
    result = runCommand(_baseKubectlArgs(context) + ["get", "hpa", "-o", "json"], check=False)
    if result.returnCode != 0:
        return {"items": []}
    return _loadJson(result, resource="hpa")


def buildKubectlApplyK(context: KubectlContext, *, kustomizePath: str) -> list[str]:
    return _baseKubectlArgs(context) + ["apply", "-k", kustomizePath]


def buildKubectlDeleteK(context: KubectlContext, *, kustomizePath: str, force: bool) -> list[str]:
    args = _baseKubectlArgs(context) + ["delete", "-k", kustomizePath, "--ignore-not-found=true"]
    if force:
        args.append("--force")
    return args


def buildKubectlLogs(
    context: KubectlContext,
    *,
    resourceRef: str,
    follow: bool,
    tail: int | None,
    since: str | None,
) -> list[str]:
    args = _baseKubectlArgs(context) + ["logs", resourceRef]
    if follow:
        args.append("-f")
    if tail is not None:
        args.extend(["--tail", str(tail)])
    if since:
        args.extend(["--since", since])
    return args


def buildKubectlPortForward(
    context: KubectlContext,
    *,
    serviceName: str,
    localPort: int,
    remotePort: int,
    address: str,
) -> list[str]:
    return _baseKubectlArgs(context) + [
        "port-forward",
        f"svc/{serviceName}",
        f"{localPort}:{remotePort}",
        "--address",
        address,
    ]


@dataclass(frozen=True)
class KubectlLogSnapshot:
    component: str
    resourceRef: str
    logs: str


def collectKubectlLogSnapshot(
    context: KubectlContext,
    *,
    component: str,
    resourceRef: str,
    tail: int | None,
    since: str | None,
) -> KubectlLogSnapshot:
    argv = buildKubectlLogs(context, resourceRef=resourceRef, follow=False, tail=tail, since=since)
    result = runCommand(argv, check=True)
    return KubectlLogSnapshot(component=component, resourceRef=resourceRef, logs=result.stdout)
