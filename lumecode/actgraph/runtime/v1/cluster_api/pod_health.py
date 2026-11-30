"""`GET /v1/podhealth`: the control namespace's pods, grouped by `app` (design §9).

The gateway reads the pods through the Kubernetes API with its own
ServiceAccount: `GET /api/v1/namespaces/<control namespace>/pods`, the bearer
token and CA bundle of the in-cluster ServiceAccount mount
(`/var/run/secrets/kubernetes.io/serviceaccount`), the API server at
`https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT`. Its namespaced
Role grants `get` and `list` on pods in the control namespace only
(`ClusterApiGatewayComponent`). The token file is re-read on every call: the
kubelet rotates a projected ServiceAccount token in place.

The control namespace is `--control-namespace` when set (the cluster
component renders it), else the mount's own `namespace` file: the pod's
namespace, which is the control namespace.

The CA bundle is loaded when the reader is built. A TLS verification failure
-- the cluster CA rotated, `ca.crt` updated in place -- drops the held reader
(`PodReaderHolder.async_discard`), so the next request rebuilds it from the
mount with the current bundle rather than failing until the Pod restarts. A
request still holding the discarded reader answers 503, retryable.

The body is

    {"cluster_id": "...", "services": [{"app": "...", "pods": [
        {"name": "...", "phase": "Running", "ready": true, "restart_count": 0}]}]}

with services sorted by `app` and pods by name. A pod's `app` is its `app`
label, the empty string when it has none; `phase` is `status.phase`
(`Unknown` when absent); `ready` is its `Ready` condition being `True`;
`restart_count` sums its containers' restart counts.

Each Kubernetes call is bounded as a whole by `KUBERNETES_TIMEOUT_SECONDS`
(`asyncio.timeout`; httpx's per-phase timeout stays as well). Any failure
-- the in-cluster mount or environment missing, the API server unreachable or
slow, a non-200 answer, a body that is not a pod list -- is `503
UNAVAILABLE`, retryable, and is logged without the token.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
import os
import ssl
from typing import Any
import uuid

import httpx

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError

__all__ = [
    "KUBERNETES_TIMEOUT_SECONDS",
    "PODHEALTH_PATH",
    "SERVICE_ACCOUNT_DIR",
    "KubernetesPodReader",
    "PodHealthUnavailable",
    "PodReaderHolder",
    "PodStatus",
    "async_readPodHealth",
    "renderPodHealth",
]

PODHEALTH_PATH = "/v1/podhealth"
SERVICE_ACCOUNT_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
#: The bound on one Kubernetes API call: generous, since a slow API server is
#: an answer the website can show, and never a tiny deadline on real work.
KUBERNETES_TIMEOUT_SECONDS = 10.0

_LOG = lumesof_logging.getLogger(__name__)


class PodHealthUnavailable(Exception):
    """The pods could not be read; the route answers 503.

    `tlsVerificationFailed` is set when the API server's certificate did not
    verify against the held CA bundle, so the holder drops the reader."""

    def __init__(self, message: str, *, tlsVerificationFailed: bool = False) -> None:
        super().__init__(message)
        self.tlsVerificationFailed = tlsVerificationFailed


def _isTlsVerificationFailure(error: BaseException) -> bool:
    """Whether `error`, or anything it was raised from, is a certificate
    verification failure."""
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        if isinstance(current, ssl.SSLCertVerificationError):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


@dataclass(frozen=True)
class PodStatus:
    name: str
    app: str
    phase: str
    ready: bool
    restart_count: int


class KubernetesPodReader:
    """Lists one namespace's pods through the Kubernetes API."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        tokenPath: str,
        namespace: str,
    ) -> None:
        """`client` carries the API server's base URL, its trust and the
        timeout; `tokenPath` is the bearer token file, read on every call."""
        if not namespace:
            raise ValueError("namespace must be set")
        self._client = client
        self._tokenPath = tokenPath
        self.namespace = namespace

    @classmethod
    def inCluster(
        cls,
        *,
        namespace: str = "",
        serviceAccountDir: str = SERVICE_ACCOUNT_DIR,
        environ: Mapping[str, str] | None = None,
    ) -> "KubernetesPodReader":
        """The reader for the pod's own cluster; `PodHealthUnavailable` outside one."""
        environment = os.environ if environ is None else environ
        host = environment.get("KUBERNETES_SERVICE_HOST", "").strip()
        port = environment.get("KUBERNETES_SERVICE_PORT", "").strip()
        if not host or not port:
            raise PodHealthUnavailable(
                "KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are not set"
            )
        caPath = os.path.join(serviceAccountDir, "ca.crt")
        tokenPath = os.path.join(serviceAccountDir, "token")
        resolvedNamespace = namespace.strip()
        try:
            if not resolvedNamespace:
                with open(os.path.join(serviceAccountDir, "namespace"), encoding="utf-8") as handle:
                    resolvedNamespace = handle.read().strip()
            sslContext = ssl.create_default_context(cafile=caPath)
        except (OSError, ssl.SSLError) as error:
            raise PodHealthUnavailable(
                f"the ServiceAccount mount is not readable: {type(error).__name__}"
            ) from error
        if not resolvedNamespace:
            raise PodHealthUnavailable("the control namespace is not known")
        hostPart = f"[{host}]" if ":" in host else host
        client = httpx.AsyncClient(
            base_url=f"https://{hostPart}:{port}",
            verify=sslContext,
            timeout=KUBERNETES_TIMEOUT_SECONDS,
        )
        return cls(client=client, tokenPath=tokenPath, namespace=resolvedNamespace)

    async def async_close(self) -> None:
        await self._client.aclose()

    async def async_listPods(self) -> list[PodStatus]:
        try:
            with open(self._tokenPath, encoding="utf-8") as handle:
                token = handle.read().strip()
        except OSError as error:
            raise PodHealthUnavailable(
                f"the ServiceAccount token is not readable: {type(error).__name__}"
            ) from error
        path = f"/api/v1/namespaces/{self.namespace}/pods"
        try:
            # The whole call, connect to last byte; httpx's own timeout bounds
            # each phase only.
            async with asyncio.timeout(KUBERNETES_TIMEOUT_SECONDS):
                response = await self._client.get(
                    path,
                    headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                    timeout=KUBERNETES_TIMEOUT_SECONDS,
                )
        except TimeoutError as error:
            raise PodHealthUnavailable(
                f"the Kubernetes API did not answer within {KUBERNETES_TIMEOUT_SECONDS} s"
            ) from error
        except httpx.HTTPError as error:
            raise PodHealthUnavailable(
                f"the Kubernetes API did not answer: {type(error).__name__}",
                tlsVerificationFailed=_isTlsVerificationFailure(error),
            ) from error
        except Exception as error:
            # Another request discarded this reader (`PodReaderHolder.async_discard`)
            # while this one held it: httpx refuses a closed client with a bare
            # `RuntimeError`. Any failure on a closed client is that, and is
            # retryable like every other; a failure on an open one is a bug.
            if not self._client.is_closed:
                raise
            raise PodHealthUnavailable(
                f"the Kubernetes API reader was closed by another request: {type(error).__name__}"
            ) from error
        if response.status_code != 200:
            raise PodHealthUnavailable(
                f"the Kubernetes API answered HTTP {response.status_code} listing pods"
            )
        try:
            body = response.json()
        except ValueError as error:
            raise PodHealthUnavailable("the Kubernetes API answered a body that is not JSON") from error
        return _parsePodList(body)


def _parsePodList(body: Any) -> list[PodStatus]:
    items = body.get("items") if isinstance(body, dict) else None
    if not isinstance(items, list):
        raise PodHealthUnavailable("the Kubernetes API answered a body that is not a pod list")
    pods: list[PodStatus] = []
    for item in items:
        if not isinstance(item, dict):
            raise PodHealthUnavailable("the pod list holds an entry that is not a pod")
        metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        status = item.get("status") if isinstance(item.get("status"), dict) else {}
        name = metadata.get("name")
        if not isinstance(name, str) or not name:
            raise PodHealthUnavailable("the pod list holds a pod without a name")
        labels = metadata.get("labels") if isinstance(metadata.get("labels"), dict) else {}
        app = labels.get("app") if isinstance(labels.get("app"), str) else ""
        phase = status.get("phase") if isinstance(status.get("phase"), str) else "Unknown"
        conditions = status.get("conditions") if isinstance(status.get("conditions"), list) else []
        ready = any(
            isinstance(condition, dict)
            and condition.get("type") == "Ready"
            and condition.get("status") == "True"
            for condition in conditions
        )
        containerStatuses = (
            status.get("containerStatuses")
            if isinstance(status.get("containerStatuses"), list)
            else []
        )
        restartCount = 0
        for containerStatus in containerStatuses:
            count = containerStatus.get("restartCount") if isinstance(containerStatus, dict) else None
            if isinstance(count, int) and not isinstance(count, bool) and count > 0:
                restartCount += count
        pods.append(
            PodStatus(name=name, app=app, phase=phase, ready=ready, restart_count=restartCount)
        )
    return pods


def renderPodHealth(clusterId: uuid.UUID, pods: list[PodStatus]) -> dict[str, Any]:
    """The route's body: `services` by `app`, each with its pods, both sorted."""
    byApp: dict[str, list[PodStatus]] = {}
    for pod in pods:
        byApp.setdefault(pod.app, []).append(pod)
    return {
        "cluster_id": str(clusterId),
        "services": [
            {
                "app": app,
                "pods": [
                    {
                        "name": pod.name,
                        "phase": pod.phase,
                        "ready": pod.ready,
                        "restart_count": pod.restart_count,
                    }
                    for pod in sorted(byApp[app], key=lambda entry: entry.name)
                ],
            }
            for app in sorted(byApp)
        ],
    }


class PodReaderHolder:
    """Builds the reader on first use, so a gateway outside a cluster still starts.

    A failed build is retried on the next request; the built reader is closed
    at shutdown.
    """

    def __init__(self, factory: Callable[[], KubernetesPodReader]) -> None:
        self._factory = factory
        self._reader: KubernetesPodReader | None = None
        self._lock = asyncio.Lock()

    async def async_get(self) -> KubernetesPodReader:
        async with self._lock:
            if self._reader is None:
                self._reader = self._factory()
            return self._reader

    async def async_discard(self, reader: KubernetesPodReader) -> None:
        """Drop `reader` if it is still the held one, and close it, so the next
        request builds a fresh reader (with the mount's current CA bundle)."""
        async with self._lock:
            if self._reader is not reader:
                return
            self._reader = None
        await reader.async_close()

    async def async_close(self) -> None:
        reader, self._reader = self._reader, None
        if reader is not None:
            await reader.async_close()


async def async_readPodHealth(holder: PodReaderHolder, clusterId: uuid.UUID) -> dict[str, Any]:
    """The route's body, or `ApiError` 503 when the pods cannot be read."""
    reader: KubernetesPodReader | None = None
    try:
        reader = await holder.async_get()
        pods = await reader.async_listPods()
    except PodHealthUnavailable as error:
        if error.tlsVerificationFailed and reader is not None:
            _LOG.warning("the Kubernetes API's certificate did not verify; rebuilding the reader")
            await holder.async_discard(reader)
        _LOG.warning(f"pod health unavailable: {error}")
        raise ApiError(
            code="UNAVAILABLE",
            message="the cluster's pods could not be read",
            http_status=503,
            retryable=True,
        ) from None
    return renderPodHealth(clusterId, pods)
