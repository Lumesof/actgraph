from __future__ import annotations

import argparse
import asyncio
import inspect
import logging
import os
from typing import Any

from grpclib.server import Server
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from lumecode.base.python.grpc_health.health_service import (
    ReadinessMonitor,
    StandardGrpcHealthService,
    async_checkSqlAlchemyEngineReady,
)
from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.grpc_tls import buildServerSslContext
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.base.python.sqldb.crdb_async_utils import createAsyncEngine
from lumecode.actgraph.runtime.v1.executor.controller import ExecutorController
from lumecode.actgraph.runtime.v1.executor.executor_control_service import ExecutorControlService
# Imported at module scope, unguarded, on purpose. This is the deployed binary,
# so a Kubernetes client missing from the runtime lock must kill the process at
# startup with ModuleNotFoundError rather than lie dormant until the first
# Kubernetes launch arrives -- which is the failure the lock wiring exists to
# prevent and the one nothing before deployment would catch.
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_client_adapter,
    kubernetes_executor,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor_controller import (
    KubernetesExecutorController,
)
# The local development backend is deliberately NOT imported here. It is a
# development and test harness constructed in-process by
# `StandaloneGraphTestDriver`, not a deployment option: no cluster can select it,
# Kubernetes is the only controller mode this binary runs, and linking it would
# put the `docker` wheel -- which is absent from
# `executor_control_requirements.lock` -- into the deployed image.

DEFAULT_BIND_ADDRESS = "127.0.0.1:50071"
_EXECUTOR_TYPE_KUBERNETES = "kubernetes"
# Re-exported through the flag defaults so the CLI surface and the backend agree
# on one value rather than each carrying its own.
DEFAULT_KUBERNETES_API_MAX_WORKERS = kubernetes_client_adapter.DEFAULT_MAX_WORKERS
DEFAULT_KUBERNETES_API_TIMEOUT_SECONDS = (
    kubernetes_client_adapter.DEFAULT_REQUEST_TIMEOUT_SECONDS
)
DEFAULT_KUBERNETES_DESTROY_TIMEOUT_SECONDS = (
    kubernetes_executor.DEFAULT_DESTROY_TIMEOUT_SECONDS
)


def _normalizeTarget(target: str) -> str:
    if (
        target.startswith("tcp://")
        or target.startswith("tls://")
        or target.startswith("unix:///")
    ):
        return target
    return f"tcp://{target}"


def _requireDbUrl(db_url: str | None) -> str:
    if db_url:
        return db_url
    env_value = os.getenv("DATABASE_URL")
    if env_value:
        return env_value
    raise SystemExit("DATABASE_URL must be set or --db-url provided.")


def _parseBindTarget(bind: str) -> NetTarget:
    normalized = _normalizeTarget(bind)
    try:
        return NetTarget.parseTarget(normalized)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc


def _normalizeOptionalString(rawValue: str | None) -> str | None:
    if rawValue is None:
        return None
    normalized = rawValue.strip()
    if not normalized:
        return None
    return normalized


def _buildControllerConfig(
    args: argparse.Namespace,
) -> tuple[ExecutorController, dict[str, Any]]:
    # Kubernetes is the only controller mode; there is no flag to select another.
    return _buildKubernetesController(args)


def _requireKubernetesNamespace(namespace: str | None) -> str:
    candidate = _normalizeOptionalString(namespace)
    if candidate is None:
        raise SystemExit(
            "--kubernetes-namespace must be provided for kubernetes executor mode."
        )
    return candidate


def _requirePositiveInt(rawValue: Any, *, label: str) -> int:
    try:
        value = int(rawValue)
    except (TypeError, ValueError) as exc:
        raise SystemExit(f"{label} must be an integer.") from exc
    if value < 1:
        raise SystemExit(f"{label} must be at least 1.")
    return value


def _requirePositiveFloat(rawValue: Any, *, label: str) -> float:
    try:
        value = float(rawValue)
    except (TypeError, ValueError) as exc:
        raise SystemExit(f"{label} must be a number.") from exc
    if value <= 0:
        raise SystemExit(f"{label} must be positive.")
    return value


def _buildKubernetesController(
    args: argparse.Namespace,
) -> tuple[ExecutorController, dict[str, Any]]:
    """Build the Kubernetes controller and its one shared, bounded API client.

    One client per process rather than one per executor: the thread-pool bound is
    only a bound if every executor shares the pool.
    """
    namespace = _requireKubernetesNamespace(
        getattr(args, "kubernetes_namespace", None)
    )
    maxWorkers = _requirePositiveInt(
        getattr(args, "kubernetes_api_max_workers", None),
        label="--kubernetes-api-max-workers",
    )
    requestTimeoutSeconds = _requirePositiveFloat(
        getattr(args, "kubernetes_api_timeout_seconds", None),
        label="--kubernetes-api-timeout-seconds",
    )
    destroyTimeoutSeconds = _requirePositiveFloat(
        getattr(args, "kubernetes_destroy_timeout_seconds", None),
        label="--kubernetes-destroy-timeout-seconds",
    )
    kubeconfigPath = _normalizeOptionalString(
        getattr(args, "kubernetes_kubeconfig_path", None)
    )
    if kubeconfigPath is None:
        controller = KubernetesExecutorController.buildInCluster(
            namespace=namespace,
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
            destroyTimeoutSeconds=destroyTimeoutSeconds,
        )
    else:
        controller = KubernetesExecutorController.buildFromKubeconfig(
            namespace=namespace,
            kubeconfigPath=kubeconfigPath,
            contextName=_normalizeOptionalString(
                getattr(args, "kubernetes_context", None)
            )
            or "",
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
            destroyTimeoutSeconds=destroyTimeoutSeconds,
        )
    return (
        controller,
        {
            "type": _EXECUTOR_TYPE_KUBERNETES,
            "kubernetes_namespace": namespace,
        },
    )


async def async_runServer(args: argparse.Namespace) -> None:
    db_url = _requireDbUrl(args.db_url)
    bindTarget = _parseBindTarget(args.bind)

    engine = createAsyncEngine(db_url, pool_pre_ping=True)
    session_maker = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    controller, controller_config = _buildControllerConfig(args)

    service = ExecutorControlService(
        controller,
        session_maker=session_maker,
        controllerConfig=controller_config,
    )
    health_service = StandardGrpcHealthService()
    server = Server([service, health_service])
    sslContext = None
    bindTarget = bindTarget.withUdsMode(0o666)
    if bindTarget.isTls():
        sslContext = buildServerSslContext(
            certPath=str(getattr(args, "tls_cert_path", "")),
            keyPath=str(getattr(args, "tls_key_path", "")),
        )
    await bindTarget.async_bindGrpclibServer(server, sslContext=sslContext)
    if bindTarget.getPath():
        logging.info("Executor control server listening on unix:///%s", bindTarget.getPath())
    else:
        logging.info(
            "Executor control server listening on %s:%s",
            bindTarget.getHost(),
            bindTarget.getPort(),
        )

    await health_service.async_setLive()
    monitor = ReadinessMonitor(
        componentName="executor-control",
        healthService=health_service,
        readinessCheck=lambda: async_checkSqlAlchemyEngineReady(engine),
    )
    monitor.start()

    try:
        await server.wait_closed()
    finally:
        await health_service.async_markShutdown()
        await monitor.async_close()
        server.close()
        await server.wait_closed()
        await service.async_close()
        # The Kubernetes controller owns the shared API client and its thread
        # pool, so shutdown has to reach it or the process leaves threads behind.
        # Gated on the attribute actually being a coroutine function: the local
        # controller has no close at all, and a test double that answers every
        # attribute must not be awaited.
        controllerCloser = getattr(controller, "async_close", None)
        if inspect.iscoroutinefunction(controllerCloser):
            await controllerCloser()
        await engine.dispose()


def main(argv: list[str] | None = None) -> None:
    # JSON on stdout, not OTLP: the platform log agent collects the container's
    # stdout, so every attribute a StructuredLogger binds survives as its own
    # field instead of being flattened into a formatted stderr prefix.
    lumesof_logging.configureServiceLogging(
        jsonToStdout=True,
        serviceName="executor-control",
        serviceInstanceId=f"executor-control:{os.getpid()}",
    )
    parser = argparse.ArgumentParser(description="Executor control gRPC server")
    parser.add_argument(
        "--bind",
        default=DEFAULT_BIND_ADDRESS,
        help="Bind target (tcp://host:port, host:port, or unix:///path)",
    )
    parser.add_argument(
        "--db-url",
        help="Override DATABASE_URL for CRDB connectivity.",
    )
    parser.add_argument(
        "--config-service-target",
        default="",
        help=(
            "Config query service target (tcp://host:port, host:port, or unix:///path). "
            "Accepted and currently unread: this service resolves no startup config "
            "from the config service, and the cluster manifests still pass the flag."
        ),
    )
    parser.add_argument(
        "--tls-cert-path",
        default="",
        help="Leaf certificate PEM path for tls:// bind targets.",
    )
    parser.add_argument(
        "--tls-key-path",
        default="",
        help="Private key PEM path for tls:// bind targets.",
    )
    parser.add_argument(
        "--tls-ca-cert-path",
        default="",
        help="CA bundle path for tls:// dependency targets.",
    )
    parser.add_argument(
        "--kubernetes-namespace",
        help=(
            "Required for kubernetes executor mode. Namespace operator "
            "Deployments are created in."
        ),
    )
    parser.add_argument(
        "--kubernetes-kubeconfig-path",
        help=(
            "Optional kubeconfig file for kubernetes executor mode. When omitted, "
            "the Pod's in-cluster ServiceAccount credentials are used."
        ),
    )
    parser.add_argument(
        "--kubernetes-context",
        help="Optional kubeconfig context name, used only with a kubeconfig path.",
    )
    parser.add_argument(
        "--kubernetes-api-max-workers",
        type=int,
        default=DEFAULT_KUBERNETES_API_MAX_WORKERS,
        help=(
            "Bound on concurrent blocking Kubernetes API calls. It caps both the "
            "thread pool and the number of submissions in flight."
        ),
    )
    parser.add_argument(
        "--kubernetes-api-timeout-seconds",
        type=float,
        default=DEFAULT_KUBERNETES_API_TIMEOUT_SECONDS,
        help=(
            "Per-request timeout for Kubernetes API calls, so a hung API server "
            "cannot hold a thread-pool slot indefinitely."
        ),
    )
    parser.add_argument(
        "--kubernetes-destroy-timeout-seconds",
        type=float,
        default=DEFAULT_KUBERNETES_DESTROY_TIMEOUT_SECONDS,
        help=(
            "How long Destroy waits for the Deployment and its Pods to "
            "disappear before reporting a retryable failure. Executor metadata "
            "survives the timeout."
        ),
    )
    args = parser.parse_args(argv)
    asyncio.run(async_runServer(args))


if __name__ == "__main__":
    main()
