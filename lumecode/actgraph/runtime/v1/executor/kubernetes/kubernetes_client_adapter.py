"""Adapter from the narrow Kubernetes protocol onto the official Python client.

The official client is synchronous. Calling it from the event loop would block
every other executor operation in the process for the duration of an HTTP round
trip -- and Executor Control multiplexes many executors onto one loop, so one
slow API server would stall unrelated Launches, Destroys, and status polls. The
adapter therefore runs every call in a **bounded** thread pool.

Bounded in two ways, because a pool with a large queue is only bounded in
threads:

1. `max_workers` caps the number of threads, so the process cannot answer a burst
   of Launches by spawning a thread per call;
2. a semaphore of the same size caps the number of *submissions in flight*, so
   callers wait on the semaphore rather than piling unbounded futures into the
   pool's internal queue, and backpressure is visible as awaiting rather than as
   memory growth.

Every call also carries a request timeout, so a hung API server cannot hold a
pool slot forever, which is what would otherwise turn a bound on threads back
into an unbounded wait.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import logging
from collections.abc import Sequence
from typing import Any, Callable, TypeVar

import urllib3.exceptions
from kubernetes import client as kubernetes_client
from kubernetes import config as kubernetes_config
from kubernetes.client.exceptions import ApiException
from kubernetes.client.models.v1_delete_options import V1DeleteOptions
from kubernetes.client.models.v1_preconditions import V1Preconditions
from kubernetes.client.models.v1_deployment import V1Deployment
from kubernetes.client.models.v1_namespace import V1Namespace
from kubernetes.client.models.v1_object_meta import V1ObjectMeta
from kubernetes.client.models.v1_owner_reference import V1OwnerReference
from kubernetes.client.models.v1_pod import V1Pod
from kubernetes.client.models.v1_role_binding import V1RoleBinding
from kubernetes.client.models.v1_role_ref import V1RoleRef
from kubernetes.client.models.v1_local_object_reference import (
    V1LocalObjectReference,
)
from kubernetes.client.models.v1_secret import V1Secret
from kubernetes.client.models.v1_service_account import V1ServiceAccount
from kubernetes.client.models.rbac_v1_subject import RbacV1Subject
from kubernetes.client.models.v1_token_review import V1TokenReview
from kubernetes.client.models.v1_token_review_spec import V1TokenReviewSpec

from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    POD_NAME_EXTRA_CLAIM,
    POD_UID_EXTRA_CLAIM,
    PROPAGATION_FOREGROUND,
    ConfigMap,
    DeploymentInfo,
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,
    NamespaceInfo,
    NamespaceSpec,
    RoleBindingSpec,
    Secret,
    ServiceAccountSpec,
    TokenReviewResult,
)

# The API group the executor ClusterRole lives in. Fixed rather than a parameter
# because a RoleBinding to anything else is not a thing this design creates.
RBAC_API_GROUP = "rbac.authorization.k8s.io"

LOG = logging.getLogger(__name__)

#: The generated client's REST layer logs every response body at DEBUG
#: (`kubernetes/client/rest.py`, `logger.debug("response body: %s", r.data)` in
#: `kubernetes==36.0.3`). A Secret create answers with the Secret, so at DEBUG
#: the node bind token (base64 in `data.token`) would reach the log. The logger
#: is pinned at INFO whenever an adapter is built, so a process-wide DEBUG level
#: cannot turn it on.
KUBERNETES_CLIENT_REST_LOGGER_NAME = "kubernetes.client.rest"


def _pinClientRestLoggerAtInfo() -> None:
    restLogger = logging.getLogger(KUBERNETES_CLIENT_REST_LOGGER_NAME)
    # NOTSET (0) included: an unset level inherits the root's, which may be DEBUG.
    if restLogger.level < logging.INFO:
        restLogger.setLevel(logging.INFO)


# Kubernetes API calls are latency-bound rather than CPU-bound, so the useful
# concurrency is set by how many executors one Executor Control process drives
# at once, not by core count. Eight is enough to keep a handful of Launches and
# Destroy polls overlapping while staying small enough that a stalled API server
# cannot convert into hundreds of parked threads.
DEFAULT_MAX_WORKERS = 8
DEFAULT_REQUEST_TIMEOUT_SECONDS = 30.0
_THREAD_NAME_PREFIX = "k8s-api"

_ResultT = TypeVar("_ResultT")


class KubernetesClientAdapter:
    """Implements `KubernetesApi` over the official client's typed API classes.

    `AppsV1Api` and `CoreV1Api` are always required. The three that carry only
    Security Controller verbs -- RBAC, networking and authentication -- are
    optional, so an Executor Control adapter is built without them and a caller
    that reaches for a verb its adapter has no client for is told so here.
    """

    def __init__(
        self,
        *,
        appsApi: Any,
        coreApi: Any,
        rbacApi: Any | None = None,
        networkingApi: Any | None = None,
        authenticationApi: Any | None = None,
        apiClient: Any | None = None,
        maxWorkers: int = DEFAULT_MAX_WORKERS,
        requestTimeoutSeconds: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
    ) -> None:
        if appsApi is None or coreApi is None:
            raise ValueError("appsApi and coreApi must be provided.")
        normalizedMaxWorkers = int(maxWorkers)
        if normalizedMaxWorkers < 1:
            raise ValueError("maxWorkers must be at least 1.")
        normalizedTimeout = float(requestTimeoutSeconds)
        if normalizedTimeout <= 0:
            raise ValueError("requestTimeoutSeconds must be positive.")
        _pinClientRestLoggerAtInfo()
        self._appsApi = appsApi
        self._coreApi = coreApi
        # Optional because Executor Control holds none of the verbs they carry:
        # its adapter is built without them, and a call that needs one fails
        # loudly here rather than at the API server with a 403.
        self._rbacApi = rbacApi
        self._networkingApi = networkingApi
        self._authenticationApi = authenticationApi
        self._apiClient = apiClient
        self._maxWorkers = normalizedMaxWorkers
        self._requestTimeoutSeconds = normalizedTimeout
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=normalizedMaxWorkers,
            thread_name_prefix=_THREAD_NAME_PREFIX,
        )
        self._inFlight = asyncio.Semaphore(normalizedMaxWorkers)
        self._closed = False

    @classmethod
    def buildInCluster(
        cls,
        *,
        maxWorkers: int = DEFAULT_MAX_WORKERS,
        requestTimeoutSeconds: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
    ) -> "KubernetesClientAdapter":
        """Build an adapter from the in-cluster ServiceAccount credentials."""
        kubernetes_config.load_incluster_config()
        return cls._buildFromLoadedConfig(
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
        )

    @classmethod
    def buildFromKubeconfig(
        cls,
        *,
        kubeconfigPath: str,
        contextName: str = "",
        maxWorkers: int = DEFAULT_MAX_WORKERS,
        requestTimeoutSeconds: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
    ) -> "KubernetesClientAdapter":
        """Build an adapter from an explicit kubeconfig file."""
        normalizedPath = (kubeconfigPath or "").strip()
        if not normalizedPath:
            raise ValueError("kubeconfigPath must be provided.")
        kubernetes_config.load_kube_config(
            config_file=normalizedPath,
            context=(contextName or "").strip() or None,
        )
        return cls._buildFromLoadedConfig(
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
        )

    @classmethod
    def _buildFromLoadedConfig(
        cls,
        *,
        maxWorkers: int,
        requestTimeoutSeconds: float,
    ) -> "KubernetesClientAdapter":
        apiClient = kubernetes_client.ApiClient()
        return cls(
            appsApi=kubernetes_client.AppsV1Api(api_client=apiClient),
            coreApi=kubernetes_client.CoreV1Api(api_client=apiClient),
            rbacApi=kubernetes_client.RbacAuthorizationV1Api(api_client=apiClient),
            networkingApi=kubernetes_client.NetworkingV1Api(api_client=apiClient),
            authenticationApi=kubernetes_client.AuthenticationV1Api(
                api_client=apiClient
            ),
            apiClient=apiClient,
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
        )

    def getMaxWorkers(self) -> int:
        return self._maxWorkers

    def getRequestTimeoutSeconds(self) -> float:
        return self._requestTimeoutSeconds

    async def _async_call(
        self,
        blockingCall: Callable[..., _ResultT],
        *,
        operation: str,
        **kwargs: Any,
    ) -> _ResultT:
        if self._closed:
            raise RuntimeError("KubernetesClientAdapter is closed.")
        boundCall = functools.partial(
            blockingCall,
            _request_timeout=self._requestTimeoutSeconds,
            **kwargs,
        )
        loop = asyncio.get_running_loop()
        async with self._inFlight:
            try:
                return await loop.run_in_executor(self._pool, boundCall)
            except ApiException as exc:
                raise KubernetesApiError(
                    status=int(getattr(exc, "status", 0) or 0),
                    reason=str(getattr(exc, "reason", "") or ""),
                    body=str(getattr(exc, "body", "") or ""),
                    operation=operation,
                ) from exc
            except Exception as exc:
                translated = self._translateTransportError(exc, operation=operation)
                if translated is exc:
                    raise
                raise translated from exc

    def _translateTransportError(
        self, exc: Exception, *, operation: str
    ) -> Exception:
        """Name a failure that carried no HTTP status, or return it unchanged.

        The client wraps only an HTTP status (and a TLS failure) in
        `ApiException`; everything below that arrives as the raw `urllib3` or
        socket exception. Two of those are facts every caller needs:

        - a timeout (`KubernetesApiTimeoutError`): the request may have landed;
        - a connection that failed (`KubernetesApiConnectionError`, status 0):
          refused, reset, unreachable, or the client's retries spent on those.

        `NewConnectionError` is tested before the timeouts because `urllib3`
        derives it from `ConnectTimeoutError`; a refused connection is not a
        timeout. `MaxRetryError` is classified by the failure that exhausted
        the retries. Anything else is returned as it came.
        """
        cause: BaseException = exc
        if isinstance(exc, urllib3.exceptions.MaxRetryError) and exc.reason is not None:
            cause = exc.reason
        if isinstance(cause, urllib3.exceptions.NewConnectionError):
            return self._connectionError(exc, operation=operation)
        if isinstance(
            cause,
            (
                urllib3.exceptions.TimeoutError,
                urllib3.exceptions.ReadTimeoutError,
                TimeoutError,
            ),
        ):
            LOG.warning(
                f"KubernetesClientAdapter timeout operation={operation} "
                f"timeout_seconds={self._requestTimeoutSeconds}"
            )
            return KubernetesApiTimeoutError(
                operation=operation,
                timeoutSeconds=self._requestTimeoutSeconds,
            )
        if isinstance(
            exc,
            (
                urllib3.exceptions.MaxRetryError,
                urllib3.exceptions.ProtocolError,
                ConnectionError,
                OSError,
            ),
        ):
            return self._connectionError(exc, operation=operation)
        return exc

    def _connectionError(
        self, exc: BaseException, *, operation: str
    ) -> KubernetesApiConnectionError:
        # The type names the failure; the message can carry a URL and is left
        # to the chained exception.
        LOG.warning(
            f"KubernetesClientAdapter connection failed operation={operation} "
            f"error={type(exc).__name__}"
        )
        return KubernetesApiConnectionError(
            operation=operation,
            reason=f"connection failed ({type(exc).__name__})",
        )

    async def async_createDeployment(
        self,
        *,
        namespace: str,
        deployment: V1Deployment,
    ) -> V1Deployment:
        return await self._async_call(
            self._appsApi.create_namespaced_deployment,
            operation="create_namespaced_deployment",
            namespace=namespace,
            body=deployment,
        )

    async def async_readDeployment(
        self,
        *,
        namespace: str,
        name: str,
    ) -> V1Deployment:
        return await self._async_call(
            self._appsApi.read_namespaced_deployment,
            operation="read_namespaced_deployment",
            namespace=namespace,
            name=name,
        )

    async def async_listPods(
        self,
        *,
        namespace: str,
        labelSelector: str,
    ) -> list[V1Pod]:
        podList = await self._async_call(
            self._coreApi.list_namespaced_pod,
            operation="list_namespaced_pod",
            namespace=namespace,
            label_selector=labelSelector,
        )
        items = getattr(podList, "items", None)
        return list(items) if items else []

    async def async_deleteDeployment(
        self,
        *,
        namespace: str,
        name: str,
        propagationPolicy: str = PROPAGATION_FOREGROUND,
        preconditionUid: str = "",
    ) -> None:
        await self._async_call(
            self._appsApi.delete_namespaced_deployment,
            operation="delete_namespaced_deployment",
            namespace=namespace,
            name=name,
            body=V1DeleteOptions(
                propagation_policy=propagationPolicy,
                preconditions=(
                    V1Preconditions(uid=preconditionUid)
                    if preconditionUid
                    else None
                ),
            ),
        )

    def _requireApi(self, api: Any, *, name: str) -> Any:
        if api is None:
            raise ValueError(
                f"{name} was not provided to KubernetesClientAdapter; "
                f"this adapter cannot perform that operation."
            )
        return api

    async def async_getNamespace(self, *, name: str) -> NamespaceInfo | None:
        try:
            namespace = await self._async_call(
                self._coreApi.read_namespace,
                operation="read_namespace",
                name=name,
            )
        except KubernetesApiError as exc:
            if exc.isNotFound():
                return None
            raise
        metadata = getattr(namespace, "metadata", None)
        return NamespaceInfo(
            name=(getattr(metadata, "name", None) or name),
            labels=dict(getattr(metadata, "labels", None) or {}),
            annotations=dict(getattr(metadata, "annotations", None) or {}),
        )

    async def async_createNamespace(self, *, spec: NamespaceSpec) -> None:
        await self._async_call(
            self._coreApi.create_namespace,
            operation="create_namespace",
            body=V1Namespace(
                api_version="v1",
                kind="Namespace",
                metadata=V1ObjectMeta(
                    name=spec.name,
                    labels=dict(spec.labels),
                    annotations=dict(spec.annotations),
                ),
            ),
        )

    async def async_deleteNamespace(self, *, name: str) -> None:
        await self._async_call(
            self._coreApi.delete_namespace,
            operation="delete_namespace",
            name=name,
        )

    async def async_createServiceAccount(
        self,
        *,
        namespace: str,
        spec: ServiceAccountSpec,
    ) -> None:
        await self._async_call(
            self._coreApi.create_namespaced_service_account,
            operation="create_namespaced_service_account",
            namespace=namespace,
            body=V1ServiceAccount(
                api_version="v1",
                kind="ServiceAccount",
                metadata=V1ObjectMeta(name=spec.name, namespace=namespace),
                automount_service_account_token=(
                    spec.automount_service_account_token
                ),
                image_pull_secrets=[
                    V1LocalObjectReference(name=name)
                    for name in spec.image_pull_secret_names
                ]
                # `None`, not an empty list: an empty `imagePullSecrets` is a
                # field the API server stores and later diffs against, and this
                # account is meant to carry none at all.
                or None,
            ),
        )

    async def async_getServiceAccount(
        self, *, namespace: str, name: str
    ) -> ServiceAccountSpec | None:
        try:
            account = await self._async_call(
                self._coreApi.read_namespaced_service_account,
                operation="read_namespaced_service_account",
                namespace=namespace,
                name=name,
            )
        except KubernetesApiError as exc:
            if exc.isNotFound():
                return None
            raise
        metadata = getattr(account, "metadata", None)
        return ServiceAccountSpec(
            name=(getattr(metadata, "name", None) or name),
            automount_service_account_token=bool(
                getattr(account, "automount_service_account_token", False)
            ),
            image_pull_secret_names=tuple(
                str(getattr(reference, "name", "") or "")
                for reference in (
                    getattr(account, "image_pull_secrets", None) or []
                )
            ),
        )

    async def async_setServiceAccountPullPosture(
        self,
        *,
        namespace: str,
        name: str,
        image_pull_secret_names: tuple[str, ...],
        automount_service_account_token: bool,
    ) -> None:
        await self._async_call(
            self._coreApi.patch_namespaced_service_account,
            operation="patch_namespaced_service_account",
            namespace=namespace,
            name=name,
            # A raw dict rather than a `V1ServiceAccount`: the generated model
            # drops `None` fields on serialization, so a model-built patch
            # cannot express "set `imagePullSecrets` to nothing". The dict can,
            # and the merge patch below replaces the whole list rather than
            # appending to it -- `imagePullSecrets` has no merge key.
            body={
                "imagePullSecrets": [
                    {"name": secretName} for secretName in image_pull_secret_names
                ]
                or None,
                # Sent as a real boolean, never omitted when false: the field is
                # three-valued on the wire (`true`, `false`, absent) and absent
                # means `true`. Leaving it out of the patch would leave a
                # `default` account created by the ServiceAccount controller
                # automounting its token.
                "automountServiceAccountToken": bool(
                    automount_service_account_token
                ),
            },
            # Stated, never left to the client to guess. Verified against the
            # locked `kubernetes==36.0.3` wheel: this operation offers no
            # `application/json`, so `ApiClient.select_header_content_type`
            # falls through to `content_types[0]` and sends a **dict** body as
            # `application/json-patch+json` -- a JSON Patch, which must be a
            # list of operations, so the API server rejects the request. Merge
            # patch is what this body is and what makes `None` mean "clear the
            # list" rather than "leave it alone" (strategic merge patch would
            # also work here, since `imagePullSecrets` has no merge key, but
            # merge patch is the narrower promise).
            _content_type="application/merge-patch+json",
        )

    async def async_deleteServiceAccount(self, *, namespace: str, name: str) -> None:
        await self._async_call(
            self._coreApi.delete_namespaced_service_account,
            operation="delete_namespaced_service_account",
            namespace=namespace,
            name=name,
        )

    async def async_getSecret(self, *, namespace: str, name: str) -> Secret | None:
        try:
            secret = await self._async_call(
                self._coreApi.read_namespaced_secret,
                operation="read_namespaced_secret",
                namespace=namespace,
                name=name,
            )
        except KubernetesApiError as exc:
            if exc.isNotFound():
                return None
            raise
        metadata = getattr(secret, "metadata", None)
        return Secret(
            name=(getattr(metadata, "name", None) or name),
            type=(getattr(secret, "type", None) or ""),
            # `data` verbatim, base64 and all. `string_data` is write-only on a
            # real API server and is never populated on a read, so a copy built
            # from it would be empty.
            data=dict(getattr(secret, "data", None) or {}),
        )

    async def async_getConfigMap(
        self, *, namespace: str, name: str
    ) -> ConfigMap | None:
        try:
            configMap = await self._async_call(
                self._coreApi.read_namespaced_config_map,
                operation="read_namespaced_config_map",
                namespace=namespace,
                name=name,
            )
        except KubernetesApiError as exc:
            if exc.isNotFound():
                return None
            raise
        metadata = getattr(configMap, "metadata", None)
        return ConfigMap(
            name=(getattr(metadata, "name", None) or name),
            # `data` verbatim; `binary_data` is not read.
            data=dict(getattr(configMap, "data", None) or {}),
        )

    async def async_createOrReplaceSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
    ) -> None:
        body = V1Secret(
            api_version="v1",
            kind="Secret",
            metadata=V1ObjectMeta(name=secret.name, namespace=namespace),
            type=secret.type,
            data=dict(secret.data),
        )
        try:
            await self._async_call(
                self._coreApi.create_namespaced_secret,
                operation="create_namespaced_secret",
                namespace=namespace,
                body=body,
            )
            return
        except KubernetesApiError as exc:
            if not exc.isConflict():
                raise
        # Replace, not patch. A patch merges keys, so a source that *dropped* a
        # key would leave the stale one behind in the copy; the whole object is
        # what has to match.
        await self._async_call(
            self._coreApi.replace_namespaced_secret,
            operation="replace_namespaced_secret",
            namespace=namespace,
            name=secret.name,
            body=body,
        )

    async def async_createOwnedSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
        ownerDeploymentName: str,
        ownerDeploymentUid: str,
    ) -> None:
        # The response is the Secret, token included; see
        # `KUBERNETES_CLIENT_REST_LOGGER_NAME` for why it is never logged.
        # Create only: a 409 propagates. `blockOwnerDeletion` is left unset,
        # because setting it needs `update` on the owner's finalizers, a verb
        # Executor Control does not hold.
        await self._async_call(
            self._coreApi.create_namespaced_secret,
            operation="create_namespaced_secret",
            namespace=namespace,
            body=V1Secret(
                api_version="v1",
                kind="Secret",
                metadata=V1ObjectMeta(
                    name=secret.name,
                    namespace=namespace,
                    owner_references=[
                        V1OwnerReference(
                            api_version="apps/v1",
                            kind="Deployment",
                            name=ownerDeploymentName,
                            uid=ownerDeploymentUid,
                        )
                    ],
                ),
                type=secret.type,
                data=dict(secret.data),
            ),
        )

    async def async_replaceSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
    ) -> None:
        # `replace_namespaced_secret` alone: no create first, which the origin
        # Secret's Role forbids, and no patch, which would merge keys.
        await self._async_call(
            self._coreApi.replace_namespaced_secret,
            operation="replace_namespaced_secret",
            namespace=namespace,
            name=secret.name,
            body=V1Secret(
                api_version="v1",
                kind="Secret",
                metadata=V1ObjectMeta(name=secret.name, namespace=namespace),
                type=secret.type,
                data=dict(secret.data),
            ),
        )

    async def async_createRoleBinding(
        self,
        *,
        namespace: str,
        spec: RoleBindingSpec,
    ) -> None:
        await self._async_call(
            self._requireApi(
                self._rbacApi, name="rbacApi"
            ).create_namespaced_role_binding,
            operation="create_namespaced_role_binding",
            namespace=namespace,
            body=V1RoleBinding(
                api_version=f"{RBAC_API_GROUP}/v1",
                kind="RoleBinding",
                metadata=V1ObjectMeta(name=spec.name, namespace=namespace),
                role_ref=V1RoleRef(
                    api_group=RBAC_API_GROUP,
                    kind="ClusterRole",
                    name=spec.cluster_role_name,
                ),
                subjects=[
                    RbacV1Subject(
                        kind="ServiceAccount",
                        name=spec.service_account_name,
                        namespace=spec.service_account_namespace,
                    )
                ],
            ),
        )

    async def async_createNetworkPolicy(
        self,
        *,
        namespace: str,
        manifest: dict[str, Any],
    ) -> None:
        await self._async_call(
            self._requireApi(
                self._networkingApi, name="networkingApi"
            ).create_namespaced_network_policy,
            operation="create_namespaced_network_policy",
            namespace=namespace,
            body=manifest,
        )

    async def async_deleteNetworkPolicy(self, *, namespace: str, name: str) -> None:
        await self._async_call(
            self._requireApi(
                self._networkingApi, name="networkingApi"
            ).delete_namespaced_network_policy,
            operation="delete_namespaced_network_policy",
            namespace=namespace,
            name=name,
        )

    async def async_listDeployments(self, *, namespace: str) -> list[DeploymentInfo]:
        deploymentList = await self._async_call(
            self._appsApi.list_namespaced_deployment,
            operation="list_namespaced_deployment",
            namespace=namespace,
        )
        items = getattr(deploymentList, "items", None) or []
        names = []
        for item in items:
            metadata = getattr(item, "metadata", None)
            names.append(DeploymentInfo(name=getattr(metadata, "name", "") or ""))
        return names

    async def async_createTokenReview(
        self,
        *,
        token: str,
        audiences: Sequence[str],
    ) -> TokenReviewResult:
        requestedAudiences = [str(audience) for audience in audiences]
        review = await self._async_call(
            self._requireApi(
                self._authenticationApi, name="authenticationApi"
            ).create_token_review,
            operation="create_token_review",
            body=V1TokenReview(
                api_version="authentication.k8s.io/v1",
                kind="TokenReview",
                spec=V1TokenReviewSpec(
                    token=token,
                    audiences=list(requestedAudiences) or None,
                ),
            ),
        )
        return _translateTokenReview(review)

    async def async_close(self) -> None:
        if self._closed:
            return
        self._closed = True
        # shutdown(wait=False) keeps the event loop from blocking on threads that
        # are mid-request; the request timeout is what bounds how long they live.
        self._pool.shutdown(wait=False, cancel_futures=True)
        if self._apiClient is not None:
            closer = getattr(self._apiClient, "close", None)
            if callable(closer):
                closer()


def _translateTokenReview(review: Any) -> TokenReviewResult:
    """Reduce a `V1TokenReview` response to the protocol's plain result.

    Written defensively because every field below is optional in the API type:
    an unauthenticated review carries no user at all, and the pod claims are
    absent for any token that is not bound to a Pod.
    """
    status = getattr(review, "status", None)
    if status is None or not getattr(status, "authenticated", False):
        return TokenReviewResult(authenticated=False)
    user = getattr(status, "user", None)
    extra = getattr(user, "extra", None) or {}
    return TokenReviewResult(
        authenticated=True,
        username=(getattr(user, "username", None) or ""),
        audiences=tuple(getattr(status, "audiences", None) or ()),
        pod_name=_firstExtraValue(extra, POD_NAME_EXTRA_CLAIM),
        pod_uid=_firstExtraValue(extra, POD_UID_EXTRA_CLAIM),
    )


def _firstExtraValue(extra: Any, key: str) -> str | None:
    """Read one of TokenReview's `extra` claims, whose values are string lists."""
    values = extra.get(key) if hasattr(extra, "get") else None
    if not values:
        return None
    if isinstance(values, str):
        return values
    return str(values[0])
