"""A `KubernetesApi` that builds its real client on first use, and keeps trying.

The Security Controller decides once, at startup, whether it can talk to the
Kubernetes API server: `--kubernetes-mode` names how to build a client, and
building one reads in-cluster credentials or a kubeconfig from disk. Building it
eagerly and treating a failure as "no client for the life of the process" is
what this wrapper exists to stop.

The failure it turns from permanent into transient is an ordinary one. A pod
whose ServiceAccount token has not been projected yet, a kubeconfig on a volume
that is still mounting, an API server that is rolling: each makes the *first*
build fail and every later build succeed. With an eager build the identity
object loop returns immediately, the supervisor sees a normal return and stops
restarting it, and every admission from then on persists a row with
`kubernetes_objects_ready` false that nothing ever retries. Flow Server then
waits on identity objects that will never be created, and the only symptom is a
job that never launches.

So the client is built on first *use*, and a build that fails is retried on the
next call. A failed build is reported as `KubernetesApiError` with a 503, which
is precisely how the rest of this package already spells "the API server could
not be reached, come back later": `IdentityObjectManager.async_retryPendingObjects`
logs it and retries the identity next pass, and `JobAdmitter` logs it and returns
the identity with its objects not ready. Neither has to learn a new failure mode.

Nothing here caches a failure and nothing here retries within a call: one build
attempt per call, so the retry cadence is the caller's poll interval rather than
a second, hidden one.

`--kubernetes-mode=disabled` never reaches this class. That mode has no client
at all, which is a deployment saying it does not manage identity namespaces, and
it is expressed by wiring no manager rather than by a wrapper that always fails.

The log line names the exception type and the mode. It carries no kubeconfig
path contents, no token, and no request body.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Callable, Optional

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    PROPAGATION_FOREGROUND,
    ConfigMap,
    DeploymentInfo,
    KubernetesApi,
    KubernetesApiError,
    NamespaceInfo,
    NamespaceSpec,
    RoleBindingSpec,
    Secret,
    ServiceAccountSpec,
    TokenReviewResult,
)

structuredLogger = lumesof_logging.getLogger(__name__)

__all__ = [
    "KUBERNETES_CLIENT_UNAVAILABLE_EVENT",
    "KUBERNETES_CLIENT_UNAVAILABLE_STATUS",
    "LazyKubernetesApi",
]

KUBERNETES_CLIENT_UNAVAILABLE_EVENT = (
    "lumesof.security_controller.kubernetes_client_unavailable"
)

# 503, not 500: the call did not fail, it never left this process, and the
# distinction is the one the retry paths already branch on -- `isNotFound` and
# `isConflict` are both false, so every caller treats it as "retry later".
KUBERNETES_CLIENT_UNAVAILABLE_STATUS = 503


class LazyKubernetesApi:
    """The `KubernetesApi` protocol over a client that is not built yet.

    Every method builds the client if it is not built, then delegates. The
    delegations are written out one by one rather than produced by `__getattr__`
    on purpose: a `__getattr__` forwarder answers *any* attribute, which is the
    property that makes a mock prove nothing, and it would also make this class
    satisfy `isinstance(..., KubernetesApi)` for a protocol it did not
    implement. A verb added to the protocol should fail to type-check here.
    """

    def __init__(self, *, factory: Callable[[], KubernetesApi], mode: str = "") -> None:
        """`factory` builds the real client; `mode` only labels the log line."""
        self._factory = factory
        self._mode = mode
        self._api: Optional[KubernetesApi] = None

    # ------------------------------------------------------------- the client

    def _requireApi(self) -> KubernetesApi:
        """The built client, building it now if this is the first use.

        Raises `KubernetesApiError` with a 503 when the build fails, after
        logging the failure once per attempt. The next call tries again: the
        failed attempt is deliberately not remembered.
        """
        if self._api is not None:
            return self._api
        try:
            api = self._factory()
        except Exception as error:
            structuredLogger.warning(
                "the Security Controller could not build a Kubernetes API client; "
                "identity objects will be retried",
                event=KUBERNETES_CLIENT_UNAVAILABLE_EVENT,
                attrs={
                    "kubernetes_mode": self._mode,
                    "exception_type": type(error).__name__,
                },
            )
            raise KubernetesApiError(
                status=KUBERNETES_CLIENT_UNAVAILABLE_STATUS,
                reason="KubernetesClientUnavailable",
                operation="build_client",
            ) from error
        self._api = api
        return api

    def isBuilt(self) -> bool:
        """Whether a real client has been built. For assertions, not for logic."""
        return self._api is not None

    # ------------------------------------------------------------- the surface

    async def async_createDeployment(
        self, *, namespace: str, deployment: Any
    ) -> Any:
        return await self._requireApi().async_createDeployment(
            namespace=namespace, deployment=deployment
        )

    async def async_readDeployment(self, *, namespace: str, name: str) -> Any:
        return await self._requireApi().async_readDeployment(
            namespace=namespace, name=name
        )

    async def async_listPods(self, *, namespace: str, labelSelector: str) -> list[Any]:
        return await self._requireApi().async_listPods(
            namespace=namespace, labelSelector=labelSelector
        )

    async def async_deleteDeployment(
        self,
        *,
        namespace: str,
        name: str,
        propagationPolicy: str = PROPAGATION_FOREGROUND,
        preconditionUid: str = "",
    ) -> None:
        await self._requireApi().async_deleteDeployment(
            namespace=namespace,
            name=name,
            propagationPolicy=propagationPolicy,
            preconditionUid=preconditionUid,
        )

    async def async_getNamespace(self, *, name: str) -> NamespaceInfo | None:
        return await self._requireApi().async_getNamespace(name=name)

    async def async_createNamespace(self, *, spec: NamespaceSpec) -> None:
        await self._requireApi().async_createNamespace(spec=spec)

    async def async_deleteNamespace(self, *, name: str) -> None:
        await self._requireApi().async_deleteNamespace(name=name)

    async def async_createServiceAccount(
        self, *, namespace: str, spec: ServiceAccountSpec
    ) -> None:
        await self._requireApi().async_createServiceAccount(
            namespace=namespace, spec=spec
        )

    async def async_getServiceAccount(
        self, *, namespace: str, name: str
    ) -> ServiceAccountSpec | None:
        return await self._requireApi().async_getServiceAccount(
            namespace=namespace, name=name
        )

    async def async_setServiceAccountPullPosture(
        self,
        *,
        namespace: str,
        name: str,
        image_pull_secret_names: tuple[str, ...],
        automount_service_account_token: bool,
    ) -> None:
        await self._requireApi().async_setServiceAccountPullPosture(
            namespace=namespace,
            name=name,
            image_pull_secret_names=image_pull_secret_names,
            automount_service_account_token=automount_service_account_token,
        )

    async def async_deleteServiceAccount(self, *, namespace: str, name: str) -> None:
        await self._requireApi().async_deleteServiceAccount(
            namespace=namespace, name=name
        )

    async def async_createRoleBinding(
        self, *, namespace: str, spec: RoleBindingSpec
    ) -> None:
        await self._requireApi().async_createRoleBinding(namespace=namespace, spec=spec)

    async def async_getSecret(self, *, namespace: str, name: str) -> Secret | None:
        return await self._requireApi().async_getSecret(
            namespace=namespace, name=name
        )

    async def async_getConfigMap(
        self, *, namespace: str, name: str
    ) -> ConfigMap | None:
        return await self._requireApi().async_getConfigMap(
            namespace=namespace, name=name
        )

    async def async_createOrReplaceSecret(
        self, *, namespace: str, secret: Secret
    ) -> None:
        await self._requireApi().async_createOrReplaceSecret(
            namespace=namespace, secret=secret
        )

    async def async_createOwnedSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
        ownerDeploymentName: str,
        ownerDeploymentUid: str,
    ) -> None:
        # Executor Control's verb (the node bind token); the Security
        # Controller never calls it, but the protocol is implemented whole.
        await self._requireApi().async_createOwnedSecret(
            namespace=namespace,
            secret=secret,
            ownerDeploymentName=ownerDeploymentName,
            ownerDeploymentUid=ownerDeploymentUid,
        )

    async def async_replaceSecret(self, *, namespace: str, secret: Secret) -> None:
        await self._requireApi().async_replaceSecret(namespace=namespace, secret=secret)

    async def async_createNetworkPolicy(
        self, *, namespace: str, manifest: dict[str, Any]
    ) -> None:
        await self._requireApi().async_createNetworkPolicy(
            namespace=namespace, manifest=manifest
        )

    async def async_deleteNetworkPolicy(self, *, namespace: str, name: str) -> None:
        await self._requireApi().async_deleteNetworkPolicy(
            namespace=namespace, name=name
        )

    async def async_listDeployments(self, *, namespace: str) -> list[DeploymentInfo]:
        return await self._requireApi().async_listDeployments(namespace=namespace)

    async def async_createTokenReview(
        self, *, token: str, audiences: Sequence[str]
    ) -> TokenReviewResult:
        return await self._requireApi().async_createTokenReview(
            token=token, audiences=audiences
        )

    async def async_close(self) -> None:
        """Close the built client, if one was ever built.

        Never builds one in order to close it: a process that shut down before
        any identity object was created has nothing to release, and building a
        client on the shutdown path would turn a clean exit into a failed one.
        """
        api = self._api
        if api is None:
            return
        self._api = None
        await api.async_close()
