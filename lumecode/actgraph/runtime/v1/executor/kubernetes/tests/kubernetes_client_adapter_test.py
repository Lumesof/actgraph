"""Tests for the bounded thread pool wrapping the blocking Kubernetes client.

The synchronous client is stubbed with a real blocking callable rather than a
mock, because what is under test is precisely what happens to threads and to the
event loop while a blocking call is in flight -- and a mock returns instantly, so
it cannot exhibit any of it.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import threading
import time
import unittest

import urllib3.exceptions
import urllib3.response
import urllib3.util
from kubernetes import client as kubernetes_client
from kubernetes.client.exceptions import ApiException
from kubernetes.client.models.v1_config_map import V1ConfigMap
from kubernetes.client.models.v1_deployment import V1Deployment
from kubernetes.client.models.v1_deployment_list import V1DeploymentList
from kubernetes.client.models.v1_namespace import V1Namespace
from kubernetes.client.models.v1_object_meta import V1ObjectMeta
from kubernetes.client.models.v1_pod import V1Pod
from kubernetes.client.models.v1_pod_list import V1PodList
from kubernetes.client.models.v1_secret import V1Secret
from kubernetes.client.models.v1_token_review import V1TokenReview
from kubernetes.client.models.v1_token_review_status import V1TokenReviewStatus
from kubernetes.client.models.v1_user_info import V1UserInfo

from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    POD_NAME_EXTRA_CLAIM,
    POD_UID_EXTRA_CLAIM,
    PROPAGATION_FOREGROUND,
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,
    NamespaceSpec,
    RoleBindingSpec,
    Secret,
    ServiceAccountSpec,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_client_adapter import (
    DEFAULT_MAX_WORKERS,
    KubernetesClientAdapter,
)

logging.basicConfig(level=logging.INFO)

NAMESPACE = "lumeflow-operators"


class _BlockingAppsApi:
    """A synchronous stand-in for `AppsV1Api` that really blocks its thread."""

    def __init__(self, *, blockSeconds: float = 0.0) -> None:
        self.blockSeconds = blockSeconds
        self.observedRequestTimeouts: list[float] = []
        self.deleteBodies: list[object] = []
        self.raiseOnCreate: BaseException | None = None
        self.deploymentNames: list[str] = []
        self._lock = threading.Lock()
        self._inFlight = 0
        self.maxObservedInFlight = 0
        self.threadNames: set[str] = set()

    def _enter(self) -> None:
        with self._lock:
            self._inFlight += 1
            self.maxObservedInFlight = max(self.maxObservedInFlight, self._inFlight)
            self.threadNames.add(threading.current_thread().name)

    def _exit(self) -> None:
        with self._lock:
            self._inFlight -= 1

    def create_namespaced_deployment(self, *, namespace, body, _request_timeout):
        self.observedRequestTimeouts.append(_request_timeout)
        self._enter()
        try:
            if self.blockSeconds:
                time.sleep(self.blockSeconds)
            if self.raiseOnCreate is not None:
                raise self.raiseOnCreate
            return body
        finally:
            self._exit()

    def read_namespaced_deployment(self, *, namespace, name, _request_timeout):
        self.observedRequestTimeouts.append(_request_timeout)
        self._enter()
        try:
            if self.blockSeconds:
                time.sleep(self.blockSeconds)
            return V1Deployment(
                api_version="apps/v1",
                kind="Deployment",
                metadata=V1ObjectMeta(name=name, namespace=namespace),
            )
        finally:
            self._exit()

    def delete_namespaced_deployment(self, *, namespace, name, body, _request_timeout):
        self.observedRequestTimeouts.append(_request_timeout)
        self.deleteBodies.append(body)
        return None

    def list_namespaced_deployment(self, *, namespace, _request_timeout):
        self.observedRequestTimeouts.append(_request_timeout)
        self._enter()
        try:
            return V1DeploymentList(
                items=[
                    V1Deployment(
                        api_version="apps/v1",
                        kind="Deployment",
                        metadata=V1ObjectMeta(name=name, namespace=namespace),
                    )
                    for name in self.deploymentNames
                ]
            )
        finally:
            self._exit()


class _StubCoreApi:
    def __init__(
        self,
        *,
        pods: list[V1Pod] | None = None,
        namespaces: dict[str, V1Namespace] | None = None,
    ) -> None:
        self._pods = pods or []
        self._namespaces = dict(namespaces or {})
        self.observedSelectors: list[str] = []
        self.createdNamespaces: list[object] = []
        self.deletedNamespaces: list[str] = []
        self.createdServiceAccounts: list[tuple[str, object]] = []
        self.serviceAccounts: dict[tuple[str, str], object] = {}
        self.patchedServiceAccounts: list[tuple[str, str, object]] = []
        self.patchContentTypes: list[str | None] = []
        self.deletedServiceAccounts: list[tuple[str, str]] = []
        self.secrets: dict[tuple[str, str], V1Secret] = {}
        self.configMaps: dict[tuple[str, str], V1ConfigMap] = {}
        self.createdSecrets: list[tuple[str, object]] = []
        self.replacedSecrets: list[tuple[str, str, object]] = []

    def list_namespaced_pod(self, *, namespace, label_selector, _request_timeout):
        self.observedSelectors.append(label_selector)
        # The real model refuses `items=None`, so an empty list is the only shape
        # an empty result can take.
        return V1PodList(items=list(self._pods))

    def read_namespace(self, *, name, _request_timeout):
        if name not in self._namespaces:
            raise ApiException(status=404, reason="NotFound")
        return self._namespaces[name]

    def create_namespace(self, *, body, _request_timeout):
        self.createdNamespaces.append(body)
        return body

    def delete_namespace(self, *, name, _request_timeout):
        self.deletedNamespaces.append(name)
        return None

    def create_namespaced_service_account(self, *, namespace, body, _request_timeout):
        self.createdServiceAccounts.append((namespace, body))
        self.serviceAccounts[(namespace, body.metadata.name)] = body
        return body

    def read_namespaced_service_account(self, *, namespace, name, _request_timeout):
        if (namespace, name) not in self.serviceAccounts:
            raise ApiException(status=404, reason="NotFound")
        return self.serviceAccounts[(namespace, name)]

    def patch_namespaced_service_account(
        self, *, namespace, name, body, _request_timeout, _content_type=None
    ):
        if (namespace, name) not in self.serviceAccounts:
            raise ApiException(status=404, reason="NotFound")
        # Recorded, because which patch the header names decides whether the
        # API server can parse the body at all: left unset, the generated
        # client picks `application/json-patch+json` for a dict body, and a
        # JSON Patch must be a list of operations.
        self.patchContentTypes.append(_content_type)
        self.patchedServiceAccounts.append((namespace, name, body))
        return self.serviceAccounts[(namespace, name)]

    def delete_namespaced_service_account(self, *, namespace, name, _request_timeout):
        self.deletedServiceAccounts.append((namespace, name))
        return None

    def read_namespaced_secret(self, *, namespace, name, _request_timeout):
        if (namespace, name) not in self.secrets:
            raise ApiException(status=404, reason="NotFound")
        return self.secrets[(namespace, name)]

    def read_namespaced_config_map(self, *, namespace, name, _request_timeout):
        if (namespace, name) not in self.configMaps:
            raise ApiException(status=404, reason="NotFound")
        return self.configMaps[(namespace, name)]

    def create_namespaced_secret(self, *, namespace, body, _request_timeout):
        key = (namespace, body.metadata.name)
        if key in self.secrets:
            raise ApiException(status=409, reason="AlreadyExists")
        self.createdSecrets.append((namespace, body))
        self.secrets[key] = body
        return body

    def replace_namespaced_secret(self, *, namespace, name, body, _request_timeout):
        # A real API server answers a `PUT` of a missing object with 404.
        if (namespace, name) not in self.secrets:
            raise ApiException(status=404, reason="NotFound")
        self.replacedSecrets.append((namespace, name, body))
        self.secrets[(namespace, name)] = body
        return body


class _StubRbacApi:
    def __init__(self) -> None:
        self.createdRoleBindings: list[tuple[str, object]] = []

    def create_namespaced_role_binding(self, *, namespace, body, _request_timeout):
        self.createdRoleBindings.append((namespace, body))
        return body


class _StubNetworkingApi:
    def __init__(self) -> None:
        self.createdNetworkPolicies: list[tuple[str, object]] = []
        self.deletedNetworkPolicies: list[tuple[str, str]] = []
        self.raiseOnCreate: BaseException | None = None

    def create_namespaced_network_policy(self, *, namespace, body, _request_timeout):
        if self.raiseOnCreate is not None:
            raise self.raiseOnCreate
        self.createdNetworkPolicies.append((namespace, body))
        return body

    def delete_namespaced_network_policy(self, *, namespace, name, _request_timeout):
        self.deletedNetworkPolicies.append((namespace, name))
        return None


class _StubAuthenticationApi:
    """A stand-in for `AuthenticationV1Api` that answers from a token table.

    Real `V1TokenReview` models in and out: the adapter's whole job on this verb
    is reducing that model to the protocol's plain result, and a stub that
    returned a convenient shape instead would leave that reduction untested.
    """

    def __init__(
        self,
        *,
        reviews: dict[str, V1TokenReviewStatus] | None = None,
    ) -> None:
        self._reviews = dict(reviews or {})
        self.observedRequests: list[object] = []

    def create_token_review(self, *, body, _request_timeout):
        self.observedRequests.append(body)
        status = self._reviews.get(body.spec.token)
        return V1TokenReview(
            api_version="authentication.k8s.io/v1",
            kind="TokenReview",
            spec=body.spec,
            status=status or V1TokenReviewStatus(authenticated=False),
        )


def _buildAdapter(
    *,
    appsApi,
    coreApi,
    rbacApi=None,
    networkingApi=None,
    authenticationApi=None,
    maxWorkers: int = 2,
    requestTimeoutSeconds: float = 7.5,
) -> KubernetesClientAdapter:
    return KubernetesClientAdapter(
        appsApi=appsApi,
        coreApi=coreApi,
        rbacApi=rbacApi,
        networkingApi=networkingApi,
        authenticationApi=authenticationApi,
        maxWorkers=maxWorkers,
        requestTimeoutSeconds=requestTimeoutSeconds,
    )


class BoundedThreadPoolTests(unittest.IsolatedAsyncioTestCase):
    async def test_concurrentCallsNeverExceedTheConfiguredBound(self) -> None:
        appsApi = _BlockingAppsApi(blockSeconds=0.05)
        adapter = _buildAdapter(appsApi=appsApi, coreApi=_StubCoreApi(), maxWorkers=2)
        self.addAsyncCleanup(adapter.async_close)
        await asyncio.gather(
            *(
                adapter.async_readDeployment(namespace=NAMESPACE, name=f"d-{index}")
                for index in range(12)
            )
        )
        self.assertEqual(appsApi.maxObservedInFlight, 2)
        # The bound is on threads too, not only on in-flight submissions.
        self.assertLessEqual(len(appsApi.threadNames), 2)

    async def test_poolThreadsAreNamedForDebuggability(self) -> None:
        appsApi = _BlockingAppsApi()
        adapter = _buildAdapter(appsApi=appsApi, coreApi=_StubCoreApi(), maxWorkers=1)
        self.addAsyncCleanup(adapter.async_close)
        await adapter.async_readDeployment(namespace=NAMESPACE, name="d-1")
        self.assertTrue(
            all(name.startswith("k8s-api") for name in appsApi.threadNames),
            appsApi.threadNames,
        )

    async def test_blockingCallDoesNotStallTheEventLoop(self) -> None:
        """The reason the pool exists.

        A synchronous client called from the loop would block every other
        executor operation in the process; a coroutine scheduled alongside the
        call must still make progress.
        """
        appsApi = _BlockingAppsApi(blockSeconds=0.2)
        adapter = _buildAdapter(appsApi=appsApi, coreApi=_StubCoreApi(), maxWorkers=2)
        self.addAsyncCleanup(adapter.async_close)
        ticks = 0

        async def _async_tick() -> None:
            nonlocal ticks
            for _ in range(20):
                await asyncio.sleep(0.005)
                ticks += 1

        await asyncio.gather(
            adapter.async_readDeployment(namespace=NAMESPACE, name="d-1"),
            _async_tick(),
        )
        self.assertEqual(ticks, 20)

    async def test_everyCallCarriesTheConfiguredRequestTimeout(self) -> None:
        appsApi = _BlockingAppsApi()
        adapter = _buildAdapter(
            appsApi=appsApi,
            coreApi=_StubCoreApi(),
            requestTimeoutSeconds=7.5,
        )
        self.addAsyncCleanup(adapter.async_close)
        await adapter.async_readDeployment(namespace=NAMESPACE, name="d-1")
        self.assertEqual(appsApi.observedRequestTimeouts, [7.5])
        self.assertEqual(adapter.getRequestTimeoutSeconds(), 7.5)


class ErrorTranslationTests(unittest.IsolatedAsyncioTestCase):
    async def test_apiExceptionBecomesAStatusCarryingError(self) -> None:
        appsApi = _BlockingAppsApi()
        appsApi.raiseOnCreate = ApiException(status=409, reason="AlreadyExists")
        adapter = _buildAdapter(appsApi=appsApi, coreApi=_StubCoreApi())
        self.addAsyncCleanup(adapter.async_close)
        with self.assertRaises(KubernetesApiError) as ctx:
            await adapter.async_createDeployment(
                namespace=NAMESPACE,
                deployment=V1Deployment(metadata=V1ObjectMeta(name="d-1")),
            )
        self.assertTrue(ctx.exception.isConflict())
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.reason, "AlreadyExists")
        self.assertEqual(ctx.exception.operation, "create_namespaced_deployment")

    async def test_notFoundIsDistinguishableFromConflict(self) -> None:
        appsApi = _BlockingAppsApi()
        appsApi.raiseOnCreate = ApiException(status=404, reason="NotFound")
        adapter = _buildAdapter(appsApi=appsApi, coreApi=_StubCoreApi())
        self.addAsyncCleanup(adapter.async_close)
        with self.assertRaises(KubernetesApiError) as ctx:
            await adapter.async_createDeployment(
                namespace=NAMESPACE,
                deployment=V1Deployment(metadata=V1ObjectMeta(name="d-1")),
            )
        self.assertTrue(ctx.exception.isNotFound())
        self.assertFalse(ctx.exception.isConflict())

    async def test_transportTimeoutBecomesATimeoutErrorWithNoStatus(self) -> None:
        appsApi = _BlockingAppsApi()
        appsApi.raiseOnCreate = urllib3.exceptions.ReadTimeoutError(
            None, "https://kubernetes.default.svc", "read timed out"
        )
        adapter = _buildAdapter(
            appsApi=appsApi,
            coreApi=_StubCoreApi(),
            requestTimeoutSeconds=3.0,
        )
        self.addAsyncCleanup(adapter.async_close)
        with self.assertRaises(KubernetesApiTimeoutError) as ctx:
            await adapter.async_createDeployment(
                namespace=NAMESPACE,
                deployment=V1Deployment(metadata=V1ObjectMeta(name="d-1")),
            )
        self.assertEqual(ctx.exception.timeoutSeconds, 3.0)
        self.assertEqual(ctx.exception.operation, "create_namespaced_deployment")


class ConnectionFailureTests(unittest.IsolatedAsyncioTestCase):
    """A call that never got an HTTP answer is a typed, status-0 error.

    The client wraps only HTTP statuses in `ApiException`; a refused or reset
    connection used to leave the adapter as the raw `urllib3` exception, which
    no caller names, so a TokenReview against an API server that was down
    answered gRPC UNKNOWN instead of UNAVAILABLE.
    """

    async def _async_createWith(self, error: BaseException) -> BaseException:
        appsApi = _BlockingAppsApi()
        appsApi.raiseOnCreate = error
        adapter = _buildAdapter(appsApi=appsApi, coreApi=_StubCoreApi())
        self.addAsyncCleanup(adapter.async_close)
        try:
            await adapter.async_createDeployment(
                namespace=NAMESPACE,
                deployment=V1Deployment(metadata=V1ObjectMeta(name="d-1")),
            )
        except BaseException as raised:  # noqa: BLE001 - returned for assertion
            return raised
        self.fail("the create did not raise")

    def _assertConnectionError(self, raised: BaseException, *, operation: str) -> None:
        self.assertIsInstance(raised, KubernetesApiConnectionError)
        # Still a KubernetesApiError, so every existing status handler sees it,
        # and its status is neither absence nor a conflict.
        self.assertIsInstance(raised, KubernetesApiError)
        self.assertEqual(raised.status, 0)
        self.assertFalse(raised.isNotFound())
        self.assertFalse(raised.isConflict())
        self.assertEqual(raised.operation, operation)

    async def test_retriesSpentOnARefusedConnectionAreAConnectionError(self) -> None:
        raised = await self._async_createWith(
            urllib3.exceptions.MaxRetryError(
                None,
                "/apis/apps/v1/namespaces/x/deployments",
                reason=urllib3.exceptions.NewConnectionError(
                    None, "Connection refused"
                ),
            )
        )
        self._assertConnectionError(raised, operation="create_namespaced_deployment")

    async def test_aRefusedConnectionIsNotATimeout(self) -> None:
        # `urllib3` derives NewConnectionError from ConnectTimeoutError.
        raised = await self._async_createWith(
            urllib3.exceptions.NewConnectionError(None, "Connection refused")
        )
        self._assertConnectionError(raised, operation="create_namespaced_deployment")

    async def test_aResetConnectionIsAConnectionError(self) -> None:
        for error in (
            urllib3.exceptions.ProtocolError(
                "Connection aborted.", ConnectionResetError(104, "reset")
            ),
            ConnectionResetError(104, "Connection reset by peer"),
            OSError(113, "No route to host"),
        ):
            with self.subTest(error=type(error).__name__):
                raised = await self._async_createWith(error)
                self._assertConnectionError(
                    raised, operation="create_namespaced_deployment"
                )

    async def test_retriesSpentOnReadTimeoutsAreATimeout(self) -> None:
        raised = await self._async_createWith(
            urllib3.exceptions.MaxRetryError(
                None,
                "/apis/apps/v1/namespaces/x/deployments",
                reason=urllib3.exceptions.ReadTimeoutError(
                    None, "/apis", "read timed out"
                ),
            )
        )
        self.assertIsInstance(raised, KubernetesApiTimeoutError)

    async def test_anythingElseLeavesTheAdapterUnchanged(self) -> None:
        error = ValueError("not a transport failure")
        raised = await self._async_createWith(error)
        self.assertIs(raised, error)

    async def test_aTokenReviewAgainstARefusingServerIsAConnectionError(self) -> None:
        """The real client and the real `urllib3` pool, against a port nothing
        listens on: what an API server that is restarting looks like."""
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        configuration = kubernetes_client.Configuration()
        configuration.host = f"http://127.0.0.1:{port}"
        apiClient = kubernetes_client.ApiClient(configuration)
        self.addCleanup(apiClient.close)
        adapter = _buildAdapter(
            appsApi=_BlockingAppsApi(),
            coreApi=_StubCoreApi(),
            authenticationApi=kubernetes_client.AuthenticationV1Api(
                api_client=apiClient
            ),
        )
        self.addAsyncCleanup(adapter.async_close)
        with self.assertRaises(KubernetesApiConnectionError) as ctx:
            await adapter.async_createTokenReview(
                token="projected-1", audiences=("security-controller",)
            )
        self._assertConnectionError(ctx.exception, operation="create_token_review")


class SurfaceTests(unittest.IsolatedAsyncioTestCase):
    async def test_deleteRequestsForegroundPropagation(self) -> None:
        appsApi = _BlockingAppsApi()
        adapter = _buildAdapter(appsApi=appsApi, coreApi=_StubCoreApi())
        self.addAsyncCleanup(adapter.async_close)
        await adapter.async_deleteDeployment(namespace=NAMESPACE, name="d-1")
        self.assertEqual(len(appsApi.deleteBodies), 1)
        self.assertEqual(
            appsApi.deleteBodies[0].propagation_policy, PROPAGATION_FOREGROUND
        )

    async def test_listPodsPassesTheSelectorAndToleratesAnEmptyList(self) -> None:
        coreApi = _StubCoreApi()
        adapter = _buildAdapter(appsApi=_BlockingAppsApi(), coreApi=coreApi)
        self.addAsyncCleanup(adapter.async_close)
        pods = await adapter.async_listPods(
            namespace=NAMESPACE,
            labelSelector="app=lumeflow-operator",
        )
        self.assertEqual(pods, [])
        self.assertEqual(coreApi.observedSelectors, ["app=lumeflow-operator"])

    async def test_listPodsReturnsTheItemsItWasGiven(self) -> None:
        pod = V1Pod(
            api_version="v1",
            kind="Pod",
            metadata=V1ObjectMeta(name="pod-1", namespace=NAMESPACE),
        )
        adapter = _buildAdapter(
            appsApi=_BlockingAppsApi(),
            coreApi=_StubCoreApi(pods=[pod]),
        )
        self.addAsyncCleanup(adapter.async_close)
        pods = await adapter.async_listPods(
            namespace=NAMESPACE,
            labelSelector="app=lumeflow-operator",
        )
        self.assertEqual([entry.metadata.name for entry in pods], ["pod-1"])

    async def test_createOwnedSecretCreatesOnceWithTheOwnerAndNeverReplaces(
        self,
    ) -> None:
        """Executor Control's one Secret verb (design §17.4): create, nothing else.

        Built on the executor's own adapter shape -- apps and core only -- so a
        verb that needed another client would fail here. The owner reference is
        what the garbage collector follows to delete the Secret with its
        Deployment; `blockOwnerDeletion` stays unset because it would need
        `update` on the Deployment's finalizers. A second create is the 409 the
        executor reads as success, and never a replace.
        """
        coreApi = _StubCoreApi()
        adapter = _buildAdapter(appsApi=_BlockingAppsApi(), coreApi=coreApi)
        self.addAsyncCleanup(adapter.async_close)
        secret = Secret(
            name="opnet-node-bind-token-30000000-0000-4000-8000-000000000001",
            type="Opaque",
            data={"token": "dG9rZW4="},
        )
        await adapter.async_createOwnedSecret(
            namespace=NAMESPACE,
            secret=secret,
            ownerDeploymentName="lf-op-11111111-22222222",
            ownerDeploymentUid="uid-7",
        )
        self.assertEqual(len(coreApi.createdSecrets), 1)
        namespace, body = coreApi.createdSecrets[0]
        self.assertEqual(namespace, NAMESPACE)
        self.assertEqual(body.metadata.name, secret.name)
        self.assertEqual(body.type, "Opaque")
        self.assertEqual(body.data, {"token": "dG9rZW4="})
        self.assertEqual(len(body.metadata.owner_references), 1)
        owner = body.metadata.owner_references[0]
        self.assertEqual(
            (owner.api_version, owner.kind, owner.name, owner.uid),
            ("apps/v1", "Deployment", "lf-op-11111111-22222222", "uid-7"),
        )
        self.assertIsNone(owner.block_owner_deletion)

        with self.assertRaises(KubernetesApiError) as ctx:
            await adapter.async_createOwnedSecret(
                namespace=NAMESPACE,
                secret=secret,
                ownerDeploymentName="lf-op-11111111-22222222",
                ownerDeploymentUid="uid-7",
            )
        self.assertTrue(ctx.exception.isConflict())
        self.assertEqual(coreApi.replacedSecrets, [])

    async def test_aDebugRootLoggerDoesNotEmitTheSecretResponseBody(self) -> None:
        """The real generated client, with only its HTTP pool replaced.

        `kubernetes/client/rest.py` logs every response body at DEBUG on
        `kubernetes.client.rest`, and a Secret create answers with the Secret.
        With the root logger at DEBUG and a capturing handler on it, the
        adapter must still not let that body -- the token in base64 -- reach a
        record.
        """
        encodedToken = "bm9kZS1iaW5kLXRva2VuLXNlY3JldC12YWx1ZQ=="
        restLogger = logging.getLogger("kubernetes.client.rest")
        previousRestLevel = restLogger.level
        restLogger.setLevel(logging.NOTSET)
        self.addCleanup(restLogger.setLevel, previousRestLevel)

        requests: list[tuple[str, str]] = []

        class _SecretAnsweringPool:
            def request(self, method, url, **kwargs):
                requests.append((method, urllib3.util.parse_url(url).path))
                body = (
                    '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s",'
                    '"namespace":"ns"},"type":"Opaque","data":{"token":"'
                    + encodedToken
                    + '"}}'
                ).encode("utf-8")
                return urllib3.response.HTTPResponse(
                    body=body,
                    status=201,
                    reason="Created",
                    headers={"Content-Type": "application/json"},
                    preload_content=True,
                )

        apiClient = kubernetes_client.ApiClient(kubernetes_client.Configuration())
        apiClient.rest_client.pool_manager = _SecretAnsweringPool()
        self.addCleanup(apiClient.close)

        records: list[logging.LogRecord] = []

        class _Capture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                records.append(record)

        root = logging.getLogger()
        previousRootLevel = root.level
        capture = _Capture(level=logging.DEBUG)
        root.addHandler(capture)
        root.setLevel(logging.DEBUG)
        self.addCleanup(root.setLevel, previousRootLevel)
        self.addCleanup(root.removeHandler, capture)

        adapter = _buildAdapter(
            appsApi=_BlockingAppsApi(),
            coreApi=kubernetes_client.CoreV1Api(api_client=apiClient),
        )
        self.addAsyncCleanup(adapter.async_close)
        await adapter.async_createOwnedSecret(
            namespace="ns",
            secret=Secret(name="s", type="Opaque", data={"token": encodedToken}),
            ownerDeploymentName="lf-op-a-b",
            ownerDeploymentUid="uid-1",
        )
        # The request really went through the generated client's REST layer.
        self.assertEqual(requests, [("POST", "/api/v1/namespaces/ns/secrets")])
        for record in records:
            self.assertNotIn(encodedToken, record.getMessage())
            self.assertNotIn(encodedToken, str(record.args))
        self.assertEqual(restLogger.level, logging.INFO)

    async def test_closingTwiceIsSafeAndFurtherCallsAreRefused(self) -> None:
        adapter = _buildAdapter(appsApi=_BlockingAppsApi(), coreApi=_StubCoreApi())
        await adapter.async_close()
        await adapter.async_close()
        with self.assertRaises(RuntimeError):
            await adapter.async_readDeployment(namespace=NAMESPACE, name="d-1")

    def test_defaultBoundIsSmallAndPositive(self) -> None:
        self.assertGreaterEqual(DEFAULT_MAX_WORKERS, 1)
        self.assertLessEqual(DEFAULT_MAX_WORKERS, 32)

    def test_invalidBoundsAreRejected(self) -> None:
        with self.assertRaises(ValueError):
            KubernetesClientAdapter(
                appsApi=_BlockingAppsApi(),
                coreApi=_StubCoreApi(),
                maxWorkers=0,
            )
        with self.assertRaises(ValueError):
            KubernetesClientAdapter(
                appsApi=_BlockingAppsApi(),
                coreApi=_StubCoreApi(),
                requestTimeoutSeconds=0,
            )
        with self.assertRaises(ValueError):
            KubernetesClientAdapter(appsApi=None, coreApi=_StubCoreApi())


class IdentitySurfaceTests(unittest.IsolatedAsyncioTestCase):
    """The verbs the Security Controller holds, over the same stub seam.

    Same shape as the tests above: real client classes are stubbed by real
    blocking callables that record what the adapter actually sent, so what is
    asserted is the request the API server would have received.
    """

    def _buildIdentityAdapter(
        self,
        *,
        appsApi=None,
        coreApi=None,
        rbacApi=None,
        networkingApi=None,
        authenticationApi=None,
    ) -> KubernetesClientAdapter:
        adapter = _buildAdapter(
            appsApi=appsApi or _BlockingAppsApi(),
            coreApi=coreApi or _StubCoreApi(),
            rbacApi=rbacApi or _StubRbacApi(),
            networkingApi=networkingApi or _StubNetworkingApi(),
            authenticationApi=authenticationApi or _StubAuthenticationApi(),
        )
        self.addAsyncCleanup(adapter.async_close)
        return adapter

    async def test_getNamespaceReturnsTheLabelsAndAnnotationsItRead(self) -> None:
        coreApi = _StubCoreApi(
            namespaces={
                "lumesof-identity-alpha": V1Namespace(
                    api_version="v1",
                    kind="Namespace",
                    metadata=V1ObjectMeta(
                        name="lumesof-identity-alpha",
                        labels={"lumesof.dev/identity": "alpha"},
                        annotations={"lumesof.dev/cluster": "c-1"},
                    ),
                )
            }
        )
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        info = await adapter.async_getNamespace(name="lumesof-identity-alpha")
        self.assertIsNotNone(info)
        self.assertEqual(info.name, "lumesof-identity-alpha")
        self.assertEqual(info.labels, {"lumesof.dev/identity": "alpha"})
        self.assertEqual(info.annotations, {"lumesof.dev/cluster": "c-1"})

    async def test_getNamespaceReturnsNoneWhenAbsentRatherThanRaising(self) -> None:
        adapter = self._buildIdentityAdapter(coreApi=_StubCoreApi(namespaces={}))
        self.assertIsNone(await adapter.async_getNamespace(name="missing"))

    async def test_getNamespaceStillRaisesOnAnyStatusOtherThanNotFound(self) -> None:
        """A 403 is not "absent". Swallowing it would let a Security Controller
        with no RBAC grant conclude the namespace must be created, forever."""

        class _ForbiddenCoreApi(_StubCoreApi):
            def read_namespace(self, *, name, _request_timeout):
                raise ApiException(status=403, reason="Forbidden")

        adapter = self._buildIdentityAdapter(coreApi=_ForbiddenCoreApi())
        with self.assertRaises(KubernetesApiError) as ctx:
            await adapter.async_getNamespace(name="lumesof-identity-alpha")
        self.assertEqual(ctx.exception.status, 403)

    async def test_createNamespaceSendsTheRequestedPosture(self) -> None:
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_createNamespace(
            spec=NamespaceSpec(
                name="lumesof-identity-alpha",
                labels={"lumesof.dev/identity": "alpha"},
                annotations={"lumesof.dev/cluster": "c-1"},
            )
        )
        self.assertEqual(len(coreApi.createdNamespaces), 1)
        body = coreApi.createdNamespaces[0]
        self.assertEqual(body.kind, "Namespace")
        self.assertEqual(body.metadata.name, "lumesof-identity-alpha")
        self.assertEqual(body.metadata.labels, {"lumesof.dev/identity": "alpha"})
        self.assertEqual(body.metadata.annotations, {"lumesof.dev/cluster": "c-1"})

    async def test_deleteNamespacePassesTheName(self) -> None:
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_deleteNamespace(name="lumesof-identity-alpha")
        self.assertEqual(coreApi.deletedNamespaces, ["lumesof-identity-alpha"])

    async def test_createServiceAccountDisablesTheAmbientApiToken(self) -> None:
        """The isolation the whole workload path rests on: the only credential a
        pod receives is the separately projected token."""
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_createServiceAccount(
            namespace="lumesof-identity-alpha",
            spec=ServiceAccountSpec(name="alpha"),
        )
        self.assertEqual(len(coreApi.createdServiceAccounts), 1)
        namespace, body = coreApi.createdServiceAccounts[0]
        self.assertEqual(namespace, "lumesof-identity-alpha")
        self.assertEqual(body.metadata.name, "alpha")
        self.assertIs(body.automount_service_account_token, False)

    async def test_createServiceAccountCarriesTheImagePullSecrets(self) -> None:
        """The reference that lets a Pod in an identity namespace pull at all.

        And `None` rather than `[]` when there are none: an empty list is a
        field the API server stores and later diffs against, and an account on a
        public-registry cluster is meant to carry no such field.
        """
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_createServiceAccount(
            namespace="lumesof-identity-alpha",
            spec=ServiceAccountSpec(name="alpha", image_pull_secret_names=("gar-pull",)),
        )
        await adapter.async_createServiceAccount(
            namespace="lumesof-identity-alpha",
            spec=ServiceAccountSpec(name="beta"),
        )
        _, withSecret = coreApi.createdServiceAccounts[0]
        _, withoutSecret = coreApi.createdServiceAccounts[1]
        self.assertEqual(
            [reference.name for reference in withSecret.image_pull_secrets],
            ["gar-pull"],
        )
        self.assertIsNone(withoutSecret.image_pull_secrets)

    async def test_getSecretReturnsTheTypeAndEncodedDataVerbatim(self) -> None:
        """Verbatim, because the copy has to be byte-identical to its source.

        `data` is what the API server returns -- base64 already -- and the type
        travels with it: a dockerconfigjson Secret stored as `Opaque` is one the
        kubelet ignores.
        """
        coreApi = _StubCoreApi()
        coreApi.secrets[("lumeflow", "gar-pull")] = V1Secret(
            api_version="v1",
            kind="Secret",
            metadata=V1ObjectMeta(name="gar-pull", namespace="lumeflow"),
            type="kubernetes.io/dockerconfigjson",
            data={".dockerconfigjson": "eyJhdXRocyI6IHt9fQ=="},
        )
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        secret = await adapter.async_getSecret(namespace="lumeflow", name="gar-pull")
        self.assertIsNotNone(secret)
        self.assertEqual(secret.name, "gar-pull")
        self.assertEqual(secret.type, "kubernetes.io/dockerconfigjson")
        self.assertEqual(secret.data, {".dockerconfigjson": "eyJhdXRocyI6IHt9fQ=="})

    async def test_getSecretReturnsNoneWhenAbsentAndRaisesOnAnythingElse(self) -> None:
        adapter = self._buildIdentityAdapter(coreApi=_StubCoreApi())
        self.assertIsNone(
            await adapter.async_getSecret(namespace="lumeflow", name="gar-pull")
        )

        class _ForbiddenCoreApi(_StubCoreApi):
            def read_namespaced_secret(self, *, namespace, name, _request_timeout):
                raise ApiException(status=403, reason="Forbidden")

        forbidden = self._buildIdentityAdapter(coreApi=_ForbiddenCoreApi())
        with self.assertRaises(KubernetesApiError) as ctx:
            await forbidden.async_getSecret(namespace="lumeflow", name="gar-pull")
        self.assertEqual(ctx.exception.status, 403)

    async def test_getConfigMapReturnsTheDataVerbatim(self) -> None:
        """Verbatim, because the reader digests the exact strings written.

        `binary_data` is on the object and is not read: the one ConfigMap read
        through this seam carries none, and `ConfigMap` has no field for it.
        """
        coreApi = _StubCoreApi()
        coreApi.configMaps[("lumeflow", "image-pull-connections")] = V1ConfigMap(
            api_version="v1",
            kind="ConfigMap",
            metadata=V1ObjectMeta(name="image-pull-connections", namespace="lumeflow"),
            data={"version": "7", "connections.json": '[{"id": "a"}]\n'},
            binary_data={"ignored": "AAEC"},
        )
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        configMap = await adapter.async_getConfigMap(
            namespace="lumeflow", name="image-pull-connections"
        )
        self.assertIsNotNone(configMap)
        self.assertEqual(configMap.name, "image-pull-connections")
        self.assertEqual(
            configMap.data, {"version": "7", "connections.json": '[{"id": "a"}]\n'}
        )

    async def test_getConfigMapReturnsNoneWhenAbsentAndRaisesOnAnythingElse(
        self,
    ) -> None:
        adapter = self._buildIdentityAdapter(coreApi=_StubCoreApi())
        self.assertIsNone(
            await adapter.async_getConfigMap(
                namespace="lumeflow", name="image-pull-connections"
            )
        )

        class _ForbiddenCoreApi(_StubCoreApi):
            def read_namespaced_config_map(self, *, namespace, name, _request_timeout):
                raise ApiException(status=403, reason="Forbidden")

        forbidden = self._buildIdentityAdapter(coreApi=_ForbiddenCoreApi())
        with self.assertRaises(KubernetesApiError) as ctx:
            await forbidden.async_getConfigMap(
                namespace="lumeflow", name="image-pull-connections"
            )
        self.assertEqual(ctx.exception.status, 403)

    async def test_createOrReplaceSecretCreatesThenReplacesOnConflict(self) -> None:
        """A 409 here is not the caller's signal; it is this verb's own retry.

        A registry credential is rotated in place, so a copy that could only be
        created would keep serving one the registry has stopped accepting. The
        second write is a *replace*, not a patch: a patch merges keys, so a
        source that dropped one would leave the stale key behind in the copy.
        """
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_createOrReplaceSecret(
            namespace="lumesof-identity-alpha",
            secret=Secret(
                name="gar-pull",
                type="kubernetes.io/dockerconfigjson",
                data={".dockerconfigjson": "b25l"},
            ),
        )
        self.assertEqual(len(coreApi.createdSecrets), 1)
        self.assertEqual(coreApi.replacedSecrets, [])

        await adapter.async_createOrReplaceSecret(
            namespace="lumesof-identity-alpha",
            secret=Secret(
                name="gar-pull",
                type="kubernetes.io/dockerconfigjson",
                data={".dockerconfigjson": "dHdv"},
            ),
        )
        self.assertEqual(len(coreApi.createdSecrets), 1)
        self.assertEqual(len(coreApi.replacedSecrets), 1)
        namespace, name, body = coreApi.replacedSecrets[0]
        self.assertEqual(namespace, "lumesof-identity-alpha")
        self.assertEqual(name, "gar-pull")
        self.assertEqual(body.type, "kubernetes.io/dockerconfigjson")
        self.assertEqual(body.data, {".dockerconfigjson": "dHdv"})

    async def test_replaceSecretReplacesAndNeverCreates(self) -> None:
        """The origin Secret's verb: a `PUT` of the whole object, and only that.

        Its Role grants `get` and `update` by name and no `create` (Security
        Controller design §6.1), so a missing Secret must surface as the 404 it
        is rather than as a create the API server would refuse.
        """
        coreApi = _StubCoreApi()
        coreApi.secrets[("lumeflow", "cluster-api-origin")] = V1Secret(
            api_version="v1",
            kind="Secret",
            metadata=V1ObjectMeta(name="cluster-api-origin", namespace="lumeflow"),
            type="Opaque",
        )
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_replaceSecret(
            namespace="lumeflow",
            secret=Secret(
                name="cluster-api-origin",
                type="Opaque",
                data={"tls.crt": "Y2hhaW4=", "tls.key": "a2V5", "client-ca-bundle.crt": "YnVuZGxl"},
            ),
        )
        self.assertEqual(coreApi.createdSecrets, [])
        self.assertEqual(len(coreApi.replacedSecrets), 1)
        namespace, name, body = coreApi.replacedSecrets[0]
        self.assertEqual((namespace, name), ("lumeflow", "cluster-api-origin"))
        self.assertEqual(body.type, "Opaque")
        self.assertEqual(
            body.data,
            {"tls.crt": "Y2hhaW4=", "tls.key": "a2V5", "client-ca-bundle.crt": "YnVuZGxl"},
        )

        with self.assertRaises(KubernetesApiError) as ctx:
            await adapter.async_replaceSecret(
                namespace="lumeflow", secret=Secret(name="absent", type="Opaque")
            )
        self.assertTrue(ctx.exception.isNotFound())
        self.assertEqual(coreApi.createdSecrets, [])

    async def test_getServiceAccountReadsBackItsPullSecretsOrAnswersNone(
        self,
    ) -> None:
        """The read the 409 repair depends on, and its absent case.

        A create that answers 409 is not proof the account matches what was
        rendered: an account made before the cluster's pull Secret existed
        names none. So the repair reads it back -- and `None` rather than a 404
        for an absent one, because "is it already what I want?" has a plain
        answer when the object is not there.
        """
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)

        self.assertIsNone(
            await adapter.async_getServiceAccount(
                namespace="lumesof-identity-alpha", name="alpha"
            )
        )

        await adapter.async_createServiceAccount(
            namespace="lumesof-identity-alpha",
            spec=ServiceAccountSpec(
                name="alpha",
                automount_service_account_token=False,
                image_pull_secret_names=("gar-pull",),
            ),
        )
        account = await adapter.async_getServiceAccount(
            namespace="lumesof-identity-alpha", name="alpha"
        )
        assert account is not None
        self.assertEqual(account.name, "alpha")
        self.assertIs(account.automount_service_account_token, False)
        self.assertEqual(account.image_pull_secret_names, ("gar-pull",))

    async def test_setServiceAccountPullPosturePatchesOnlyThoseFields(
        self,
    ) -> None:
        """A patch of two fields, and a 404 when the account is gone.

        A replace built from a rendered spec would drop the `secrets` list the
        token controller maintains on this object, so the verb has to be a
        patch and its body has to carry `imagePullSecrets`,
        `automountServiceAccountToken`, and nothing else. The empty case has to
        be expressible too: `None`, not `[]`, because an empty list is a field
        the API server stores and later diffs against.

        `automountServiceAccountToken` is asserted as a literal `False` rather
        than merely falsy: the field is three-valued on the wire and an omitted
        one means `true`, so a patch that dropped it would leave the `default`
        account of every identity namespace automounting a Kubernetes API
        token -- which on a real cluster is the only case this verb ever meets,
        because the ServiceAccount controller creates `default` first and the
        Security Controller's own create 409s.
        """
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_createServiceAccount(
            namespace="lumesof-identity-alpha",
            spec=ServiceAccountSpec(name="alpha"),
        )

        await adapter.async_setServiceAccountPullPosture(
            namespace="lumesof-identity-alpha",
            name="alpha",
            image_pull_secret_names=("gar-pull",),
            automount_service_account_token=False,
        )
        namespace, name, body = coreApi.patchedServiceAccounts[0]
        self.assertEqual(namespace, "lumesof-identity-alpha")
        self.assertEqual(name, "alpha")
        self.assertEqual(
            body,
            {
                "imagePullSecrets": [{"name": "gar-pull"}],
                "automountServiceAccountToken": False,
            },
        )
        self.assertIs(body["automountServiceAccountToken"], False)
        # Stated, not inferred. `patch_namespaced_service_account` offers no
        # `application/json`, so `ApiClient.select_header_content_type` returns
        # `content_types[0]` -- `application/json-patch+json` -- for this dict
        # body, and the API server rejects a dict sent as a JSON Patch.
        self.assertEqual(
            coreApi.patchContentTypes[0], "application/merge-patch+json"
        )

        await adapter.async_setServiceAccountPullPosture(
            namespace="lumesof-identity-alpha",
            name="alpha",
            image_pull_secret_names=(),
            automount_service_account_token=False,
        )
        self.assertEqual(
            coreApi.patchedServiceAccounts[1][2],
            {
                "imagePullSecrets": None,
                "automountServiceAccountToken": False,
            },
        )

        with self.assertRaises(KubernetesApiError) as ctx:
            await adapter.async_setServiceAccountPullPosture(
                namespace="lumesof-identity-alpha",
                name="gone",
                image_pull_secret_names=(),
                automount_service_account_token=False,
            )
        self.assertTrue(ctx.exception.isNotFound())

    async def test_deleteServiceAccountPassesTheNamespaceAndName(self) -> None:
        coreApi = _StubCoreApi()
        adapter = self._buildIdentityAdapter(coreApi=coreApi)
        await adapter.async_deleteServiceAccount(
            namespace="lumesof-identity-alpha",
            name="alpha",
        )
        self.assertEqual(
            coreApi.deletedServiceAccounts, [("lumesof-identity-alpha", "alpha")]
        )

    async def test_createRoleBindingBindsAClusterRoleToOneServiceAccount(self) -> None:
        rbacApi = _StubRbacApi()
        adapter = self._buildIdentityAdapter(rbacApi=rbacApi)
        await adapter.async_createRoleBinding(
            namespace="lumesof-identity-alpha",
            spec=RoleBindingSpec(
                name="executor-control",
                cluster_role_name="lumeflow-executor-control",
                service_account_name="executor-control",
                service_account_namespace="lumeflow-control",
            ),
        )
        self.assertEqual(len(rbacApi.createdRoleBindings), 1)
        namespace, body = rbacApi.createdRoleBindings[0]
        self.assertEqual(namespace, "lumesof-identity-alpha")
        self.assertEqual(body.metadata.name, "executor-control")
        self.assertEqual(body.role_ref.kind, "ClusterRole")
        self.assertEqual(body.role_ref.name, "lumeflow-executor-control")
        self.assertEqual(body.role_ref.api_group, "rbac.authorization.k8s.io")
        self.assertEqual(len(body.subjects), 1)
        self.assertEqual(body.subjects[0].kind, "ServiceAccount")
        self.assertEqual(body.subjects[0].name, "executor-control")
        self.assertEqual(body.subjects[0].namespace, "lumeflow-control")

    async def test_createNetworkPolicyPassesTheRenderedManifestThrough(self) -> None:
        """The manifest is the rendering library's, not the adapter's. Anything
        the adapter re-modelled here would be the second copy of the policy the
        design forbids."""
        networkingApi = _StubNetworkingApi()
        adapter = self._buildIdentityAdapter(networkingApi=networkingApi)
        manifest = {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {"name": "default-deny"},
            "spec": {"podSelector": {}, "policyTypes": ["Ingress", "Egress"]},
        }
        await adapter.async_createNetworkPolicy(
            namespace="lumesof-identity-alpha",
            manifest=manifest,
        )
        self.assertEqual(
            networkingApi.createdNetworkPolicies,
            [("lumesof-identity-alpha", manifest)],
        )

    async def test_networkPolicyConflictBecomesAConflictError(self) -> None:
        networkingApi = _StubNetworkingApi()
        networkingApi.raiseOnCreate = ApiException(status=409, reason="AlreadyExists")
        adapter = self._buildIdentityAdapter(networkingApi=networkingApi)
        with self.assertRaises(KubernetesApiError) as ctx:
            await adapter.async_createNetworkPolicy(
                namespace="lumesof-identity-alpha",
                manifest={"metadata": {"name": "default-deny"}},
            )
        self.assertTrue(ctx.exception.isConflict())
        self.assertEqual(
            ctx.exception.operation, "create_namespaced_network_policy"
        )

    async def test_deleteNetworkPolicyPassesTheNamespaceAndName(self) -> None:
        networkingApi = _StubNetworkingApi()
        adapter = self._buildIdentityAdapter(networkingApi=networkingApi)
        await adapter.async_deleteNetworkPolicy(
            namespace="lumesof-identity-alpha",
            name="default-deny",
        )
        self.assertEqual(
            networkingApi.deletedNetworkPolicies,
            [("lumesof-identity-alpha", "default-deny")],
        )

    async def test_listDeploymentsReturnsNamesAndToleratesAnEmptyNamespace(
        self,
    ) -> None:
        appsApi = _BlockingAppsApi()
        adapter = self._buildIdentityAdapter(appsApi=appsApi)
        self.assertEqual(
            await adapter.async_listDeployments(namespace="lumesof-identity-alpha"), []
        )
        appsApi.deploymentNames = ["op-1", "op-2"]
        listed = await adapter.async_listDeployments(namespace="lumesof-identity-alpha")
        self.assertEqual([entry.name for entry in listed], ["op-1", "op-2"])

    async def test_tokenReviewCarriesTheRequestedAudiencesAndReturnsThePod(
        self,
    ) -> None:
        authenticationApi = _StubAuthenticationApi(
            reviews={
                "projected-1": V1TokenReviewStatus(
                    authenticated=True,
                    audiences=["security-controller"],
                    user=V1UserInfo(
                        username="system:serviceaccount:lumesof-identity-alpha:alpha",
                        extra={
                            POD_NAME_EXTRA_CLAIM: ["operator-abc"],
                            POD_UID_EXTRA_CLAIM: ["uid-123"],
                        },
                    ),
                )
            }
        )
        adapter = self._buildIdentityAdapter(authenticationApi=authenticationApi)
        result = await adapter.async_createTokenReview(
            token="projected-1",
            audiences=("security-controller",),
        )
        self.assertTrue(result.authenticated)
        self.assertEqual(
            result.username, "system:serviceaccount:lumesof-identity-alpha:alpha"
        )
        self.assertEqual(result.audiences, ("security-controller",))
        self.assertEqual(result.pod_name, "operator-abc")
        self.assertEqual(result.pod_uid, "uid-123")
        self.assertEqual(len(authenticationApi.observedRequests), 1)
        sent = authenticationApi.observedRequests[0]
        self.assertEqual(sent.spec.token, "projected-1")
        self.assertEqual(sent.spec.audiences, ["security-controller"])

    async def test_tokenReviewReturnsUnauthenticatedWithoutRaising(self) -> None:
        adapter = self._buildIdentityAdapter(
            authenticationApi=_StubAuthenticationApi(reviews={})
        )
        result = await adapter.async_createTokenReview(
            token="unknown",
            audiences=("security-controller",),
        )
        self.assertFalse(result.authenticated)
        self.assertEqual(result.username, "")
        self.assertIsNone(result.pod_name)
        self.assertIsNone(result.pod_uid)

    async def test_tokenReviewToleratesAnAuthenticatedTokenWithNoPodClaims(
        self,
    ) -> None:
        """A token that is not bound to a Pod carries neither extra claim, and
        the exchange path must still authenticate it rather than fail on the
        missing keys."""
        adapter = self._buildIdentityAdapter(
            authenticationApi=_StubAuthenticationApi(
                reviews={
                    "projected-1": V1TokenReviewStatus(
                        authenticated=True,
                        audiences=["security-controller"],
                        user=V1UserInfo(
                            username=(
                                "system:serviceaccount:lumeflow-control:"
                                "flow-server"
                            )
                        ),
                    )
                }
            )
        )
        result = await adapter.async_createTokenReview(
            token="projected-1",
            audiences=("security-controller",),
        )
        self.assertTrue(result.authenticated)
        self.assertIsNone(result.pod_name)
        self.assertIsNone(result.pod_uid)

    async def test_everyIdentityVerbCarriesTheConfiguredRequestTimeout(self) -> None:
        appsApi = _BlockingAppsApi()
        adapter = self._buildIdentityAdapter(appsApi=appsApi)
        await adapter.async_listDeployments(namespace="lumesof-identity-alpha")
        self.assertEqual(appsApi.observedRequestTimeouts, [7.5])

    async def test_verbsWithNoClientAreRefusedRatherThanCrashing(self) -> None:
        """Executor Control's adapter is built without these three clients, and
        holds none of their RBAC verbs. Reaching for one is a programming error
        and says so here, not as an `AttributeError` inside a pool thread."""
        adapter = _buildAdapter(appsApi=_BlockingAppsApi(), coreApi=_StubCoreApi())
        self.addAsyncCleanup(adapter.async_close)
        with self.assertRaises(ValueError):
            await adapter.async_createRoleBinding(
                namespace="lumesof-identity-alpha",
                spec=RoleBindingSpec(
                    name="executor-control",
                    cluster_role_name="lumeflow-executor-control",
                    service_account_name="executor-control",
                    service_account_namespace="lumeflow-control",
                ),
            )
        with self.assertRaises(ValueError):
            await adapter.async_createNetworkPolicy(
                namespace="lumesof-identity-alpha",
                manifest={"metadata": {"name": "default-deny"}},
            )
        with self.assertRaises(ValueError):
            await adapter.async_deleteNetworkPolicy(
                namespace="lumesof-identity-alpha",
                name="default-deny",
            )
        with self.assertRaises(ValueError):
            await adapter.async_createTokenReview(token="t", audiences=("a",))


if __name__ == "__main__":
    unittest.main()
