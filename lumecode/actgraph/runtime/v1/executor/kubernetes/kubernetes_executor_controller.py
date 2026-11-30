"""Controller that hands out Kubernetes executors over one shared API client.

One client, and therefore one bounded thread pool, is shared by every executor
this controller creates. A pool per executor would make the bound per executor
and so no bound at all: a job with twenty operators would get twenty pools. The
controller owns the client's lifetime for the same reason, which is why
`KubernetesExecutor.async_close` is a no-op.

Creating an executor performs no Kubernetes API call. That is what lets Create
persist a lightweight record without touching the cluster, and it is also what
lets the control service rehydrate an executor object from a stored row during
restart recovery without a cluster round trip.
"""

from __future__ import annotations

import logging
from typing import Any

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.controller import ExecutorController
from lumecode.actgraph.runtime.v1.executor.executor import Executor
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    KubernetesDeploymentBuilder,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApi,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_client_adapter import (
    DEFAULT_MAX_WORKERS,
    DEFAULT_REQUEST_TIMEOUT_SECONDS,
    KubernetesClientAdapter,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor import (
    DEFAULT_DESTROY_POLL_INTERVAL_SECONDS,
    DEFAULT_DESTROY_TIMEOUT_SECONDS,
    KubernetesExecutor,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_metrics import (
    KubernetesExecutorMetrics,
)

LOG = logging.getLogger(__name__)

EXECUTOR_CONFIG_TYPE = "kubernetes"


class KubernetesExecutorController(ExecutorController):
    """Creates `KubernetesExecutor` instances against one namespace and client."""

    def __init__(
        self,
        *,
        namespace: str,
        api: KubernetesApi,
        metrics: KubernetesExecutorMetrics | None = None,
        destroyTimeoutSeconds: float = DEFAULT_DESTROY_TIMEOUT_SECONDS,
        destroyPollIntervalSeconds: float = DEFAULT_DESTROY_POLL_INTERVAL_SECONDS,
        ownsApi: bool = True,
    ) -> None:
        normalizedNamespace = (namespace or "").strip()
        if not normalizedNamespace:
            raise ValueError("namespace must be provided.")
        if api is None:
            raise ValueError("api must be provided.")
        self._namespace = normalizedNamespace
        self._api = api
        self._metrics = metrics if metrics is not None else KubernetesExecutorMetrics()
        self._builder = KubernetesDeploymentBuilder(namespace=normalizedNamespace)
        self._destroyTimeoutSeconds = float(destroyTimeoutSeconds)
        self._destroyPollIntervalSeconds = float(destroyPollIntervalSeconds)
        self._ownsApi = bool(ownsApi)

    @classmethod
    def buildInCluster(
        cls,
        *,
        namespace: str,
        maxWorkers: int = DEFAULT_MAX_WORKERS,
        requestTimeoutSeconds: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
        destroyTimeoutSeconds: float = DEFAULT_DESTROY_TIMEOUT_SECONDS,
    ) -> "KubernetesExecutorController":
        """Build a controller using the Pod's own ServiceAccount credentials."""
        adapter = KubernetesClientAdapter.buildInCluster(
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
        )
        return cls(
            namespace=namespace,
            api=adapter,
            destroyTimeoutSeconds=destroyTimeoutSeconds,
        )

    @classmethod
    def buildFromKubeconfig(
        cls,
        *,
        namespace: str,
        kubeconfigPath: str,
        contextName: str = "",
        maxWorkers: int = DEFAULT_MAX_WORKERS,
        requestTimeoutSeconds: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
        destroyTimeoutSeconds: float = DEFAULT_DESTROY_TIMEOUT_SECONDS,
    ) -> "KubernetesExecutorController":
        """Build a controller from an explicit kubeconfig file."""
        adapter = KubernetesClientAdapter.buildFromKubeconfig(
            kubeconfigPath=kubeconfigPath,
            contextName=contextName,
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
        )
        return cls(
            namespace=namespace,
            api=adapter,
            destroyTimeoutSeconds=destroyTimeoutSeconds,
        )

    def getExecutorType(self) -> int:
        return executor_control_service_pb2.KUBERNETES_EXECUTOR

    def getNamespace(self) -> str:
        return self._namespace

    def getMetrics(self) -> KubernetesExecutorMetrics:
        return self._metrics

    def getApi(self) -> KubernetesApi:
        return self._api

    async def async_createExecutor(
        self,
        name: str,
        executor_config: dict[str, Any] | None = None,
    ) -> Executor:
        """Build an executor handle. Makes no Kubernetes API call."""
        normalizedName = self._normalizeExecutorName(name)
        normalizedConfig = self._normalizeKubernetesConfig(executor_config)
        LOG.info(
            f"KubernetesExecutorController create executor name={normalizedName} "
            f"namespace={self._namespace} job_id={normalizedConfig.get('job_id', '')}"
        )
        return KubernetesExecutor(
            normalizedName,
            namespace=self._namespace,
            api=self._api,
            builder=self._builder,
            metrics=self._metrics,
            destroyTimeoutSeconds=self._destroyTimeoutSeconds,
            destroyPollIntervalSeconds=self._destroyPollIntervalSeconds,
        )

    def _normalizeKubernetesConfig(
        self,
        executor_config: dict[str, Any] | None,
    ) -> dict[str, Any]:
        normalized = self._normalizeExecutorConfig(executor_config)
        configuredType = normalized.get("type")
        if configuredType not in (None, EXECUTOR_CONFIG_TYPE):
            LOG.warning(
                f"KubernetesExecutorController unsupported executor type={configuredType!r}"
            )
            raise ValueError(f"Unsupported executor type '{configuredType}'.")
        normalized["type"] = EXECUTOR_CONFIG_TYPE
        return normalized

    async def async_close(self) -> None:
        """Release the shared API client, if this controller owns it."""
        if not self._ownsApi:
            return
        closer = getattr(self._api, "async_close", None)
        if callable(closer):
            await closer()
