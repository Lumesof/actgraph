"""A failing-capable fake Kubernetes API for tests.

This is deliberately not a `unittest.mock`. A mock answers every attribute, so a
test written against one confirms that the code ran rather than that it is right:
it cannot distinguish a 409 from a 404, it cannot notice that Destroy asked for
the wrong propagation policy, and it will happily accept a call to a method the
real client does not have.

What this fake does instead:

1. it implements exactly the operations of the narrow protocol, and stores and
   returns **real** `V1Deployment` and `V1Pod` models for the lifecycle verbs and
   the protocol's own plain values for the identity ones;
2. it can fail on demand -- a queued `KubernetesApiError` with any status, or a
   `KubernetesApiTimeoutError` -- so 409, 404, and timeout paths are reachable;
3. it applies the server-populated fields a real API server would add on create,
   which is what makes the canonical-hash argument testable: the hash must not
   move when those appear;
4. it can hold a Deployment or its Pods for a configurable number of polls after
   a delete, so the Destroy wait loop and its timeout are exercised rather than
   short-circuited;
5. it records every call in order, so write ordering -- which is the entire
   restart-recovery argument -- can be asserted rather than assumed;
6. it enforces the API server's invariants on the identity objects: a duplicate
   name is a 409, a namespaced create into a namespace that does not exist is a
   404, deleting a namespace deletes everything under it -- the copied image
   pull Secret included -- and a TokenReview is answered only from tokens the
   test actually projected -- refusing an unknown token, a token whose Pod or
   ServiceAccount is gone, and an audience the token does not carry.
"""

from __future__ import annotations

import asyncio
import copy
import datetime
from dataclasses import dataclass, field
from collections.abc import Sequence
from typing import Any

from kubernetes.client.models.v1_container_state import V1ContainerState
from kubernetes.client.models.v1_container_state_running import V1ContainerStateRunning
from kubernetes.client.models.v1_container_state_terminated import (
    V1ContainerStateTerminated,
)
from kubernetes.client.models.v1_container_state_waiting import V1ContainerStateWaiting
from kubernetes.client.models.v1_container_status import V1ContainerStatus
from kubernetes.client.models.v1_deployment import V1Deployment
from kubernetes.client.models.v1_deployment_status import V1DeploymentStatus
from kubernetes.client.models.v1_object_meta import V1ObjectMeta
from kubernetes.client.models.v1_pod import V1Pod
from kubernetes.client.models.v1_pod_condition import V1PodCondition
from kubernetes.client.models.v1_pod_status import V1PodStatus

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.workload_lifecycle import ReconcileSnapshot
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    HTTP_CONFLICT,
    HTTP_NOT_FOUND,
    PROPAGATION_FOREGROUND,
    ConfigMap,
    DeploymentInfo,
    KubernetesApiError,
    KubernetesApiTimeoutError,
    NamespaceInfo,
    NamespaceSpec,
    RoleBindingSpec,
    Secret,
    ServiceAccountSpec,
    TokenReviewResult,
)

OPERATION_CREATE = "create_deployment"
OPERATION_READ = "read_deployment"
OPERATION_LIST_PODS = "list_pods"
OPERATION_DELETE = "delete_deployment"
OPERATION_GET_NAMESPACE = "get_namespace"
#: The ServiceAccount Kubernetes creates in every namespace. Spelled out here
#: rather than imported from `//lumecode/actgraph/cluster:namespace_posture`,
#: which also defines it: this fake stands in for the Kubernetes API and must
#: not take a dependency on the component whose renderer it is used to test.
DEFAULT_SERVICE_ACCOUNT_NAME = "default"

OPERATION_CREATE_NAMESPACE = "create_namespace"
OPERATION_DELETE_NAMESPACE = "delete_namespace"
OPERATION_CREATE_SERVICE_ACCOUNT = "create_service_account"
OPERATION_GET_SERVICE_ACCOUNT = "get_service_account"
OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS = "patch_service_account_pull_secrets"
OPERATION_DELETE_SERVICE_ACCOUNT = "delete_service_account"
OPERATION_CREATE_ROLE_BINDING = "create_role_binding"
OPERATION_GET_SECRET = "get_secret"
OPERATION_GET_CONFIG_MAP = "get_config_map"
OPERATION_CREATE_OR_REPLACE_SECRET = "create_or_replace_secret"
OPERATION_CREATE_OWNED_SECRET = "create_owned_secret"
OPERATION_REPLACE_SECRET = "replace_secret"
OPERATION_CREATE_NETWORK_POLICY = "create_network_policy"
OPERATION_DELETE_NETWORK_POLICY = "delete_network_policy"
OPERATION_LIST_DEPLOYMENTS = "list_deployments"
OPERATION_CREATE_TOKEN_REVIEW = "create_token_review"


@dataclass
class ProjectedToken:
    """One token the fake API server considers to have been projected.

    Held so the fake can answer a TokenReview the way the real server does:
    from what it actually issued, against the ServiceAccount and Pod that are
    still there, rather than from a value a test asserted into existence.
    """

    namespace: str
    serviceAccount: str
    podName: str | None
    podUid: str | None
    audiences: tuple[str, ...]
    invalidated: bool = False


@dataclass
class RecordedCall:
    operation: str
    namespace: str
    name: str = ""
    labelSelector: str = ""
    propagationPolicy: str = ""
    preconditionUid: str = ""
    audiences: tuple[str, ...] = ()


@dataclass
class FakeKubernetesApi:
    """In-memory Kubernetes API over real models."""

    deployments: dict[tuple[str, str], V1Deployment] = field(default_factory=dict)
    pods: dict[str, list[V1Pod]] = field(default_factory=dict)
    namespaces: dict[str, NamespaceInfo] = field(default_factory=dict)
    serviceAccounts: dict[tuple[str, str], ServiceAccountSpec] = field(
        default_factory=dict
    )
    roleBindings: dict[tuple[str, str], RoleBindingSpec] = field(default_factory=dict)
    secrets: dict[tuple[str, str], Secret] = field(default_factory=dict)
    #: The owning Deployment's uid of each Secret created with an owner
    #: reference. Deleting that Deployment deletes the Secret, as the API
    #: server's garbage collector does.
    secretOwnerUids: dict[tuple[str, str], str] = field(default_factory=dict)
    configMaps: dict[tuple[str, str], ConfigMap] = field(default_factory=dict)
    networkPolicies: dict[tuple[str, str], dict[str, Any]] = field(
        default_factory=dict
    )
    projectedTokens: dict[str, ProjectedToken] = field(default_factory=dict)
    nextProjectedToken: int = 1
    calls: list[RecordedCall] = field(default_factory=list)
    queuedFailures: dict[str, list[Exception]] = field(default_factory=dict)
    #: Number of further reads that keep reporting a deleted Deployment present.
    deploymentLingerReads: int = 0
    #: Number of further list calls that keep reporting Pods after a delete.
    podLingerLists: int = 0
    closed: bool = False
    nextResourceVersion: int = 1
    #: Events that hold a call inside the API, keyed by operation. See `gate`.
    _gates: dict[str, list["asyncio.Event"]] = field(default_factory=dict)

    # -------------------------------------------------------- test programming

    def gate(self, operation: str) -> asyncio.Event:
        """Hold an operation inside the call until the returned event is set.

        Lets a test park one lifecycle call mid-flight and drive a second one
        against it, so an interleaving is exercised for real rather than
        simulated by calling things in a suggestive order.
        """
        event = asyncio.Event()
        self._gates.setdefault(operation, []).append(event)
        return event

    async def _async_awaitGate(self, operation: str) -> None:
        pending = self._gates.get(operation)
        if not pending:
            return
        await pending.pop(0).wait()

    def queueFailure(self, operation: str, error: Exception) -> None:
        """Queue one failure to be raised by the next call to `operation`."""
        self.queuedFailures.setdefault(operation, []).append(error)

    def queueApiError(self, operation: str, *, status: int, reason: str = "") -> None:
        self.queueFailure(
            operation,
            KubernetesApiError(status=status, reason=reason, operation=operation),
        )

    def queueTimeout(self, operation: str, *, timeoutSeconds: float = 1.0) -> None:
        self.queueFailure(
            operation,
            KubernetesApiTimeoutError(
                operation=operation,
                timeoutSeconds=timeoutSeconds,
            ),
        )

    def putDeployment(self, deployment: V1Deployment) -> None:
        """Place a Deployment as if the API server already held it."""
        namespace = deployment.metadata.namespace
        name = deployment.metadata.name
        self.deployments[(namespace, name)] = deployment

    def putPods(self, namespace: str, pods: list[V1Pod]) -> None:
        self.pods[namespace] = list(pods)

    def putNamespace(self, spec: NamespaceSpec) -> None:
        """Place a namespace as if the API server already held it."""
        self.namespaces[spec.name] = NamespaceInfo(
            name=spec.name,
            labels=dict(spec.labels),
            annotations=dict(spec.annotations),
        )

    def putConfigMap(self, namespace: str, configMap: ConfigMap) -> None:
        """Place a ConfigMap as if the API server already held it."""
        self.configMaps[(namespace, configMap.name)] = ConfigMap(
            name=configMap.name, data=dict(configMap.data)
        )

    def issueProjectedToken(
        self,
        *,
        namespace: str,
        serviceAccount: str,
        podName: str | None = None,
        podUid: str | None = None,
        audiences: tuple[str, ...] = (),
    ) -> str:
        """Project a token for a ServiceAccount and return its opaque value.

        The only way a token exists in this fake. A test cannot assert a token
        into being reviewable, which is what keeps the audience and lifetime
        rules below reachable: every review answers from this table.
        """
        token = f"projected-token-{self.nextProjectedToken}"
        self.nextProjectedToken += 1
        self.projectedTokens[token] = ProjectedToken(
            namespace=namespace,
            serviceAccount=serviceAccount,
            podName=podName,
            podUid=podUid,
            audiences=tuple(audiences),
        )
        return token

    def operationCount(self, operation: str) -> int:
        return sum(1 for call in self.calls if call.operation == operation)

    def callOperations(self) -> list[str]:
        return [call.operation for call in self.calls]

    # ------------------------------------------------------------- the surface

    async def async_createDeployment(
        self,
        *,
        namespace: str,
        deployment: V1Deployment,
    ) -> V1Deployment:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE,
                namespace=namespace,
                name=deployment.metadata.name,
            )
        )
        self._raiseQueued(OPERATION_CREATE)
        await self._async_awaitGate(OPERATION_CREATE)
        # The same 404 the API server answers, and the same guard every other
        # namespaced create here carries. A Deployment is the one object the
        # executor creates into an *identity* namespace it did not make, so a
        # fake that accepted a create into a namespace that does not exist is
        # exactly the fake that would let a launch-before-the-namespace-exists
        # bug pass its tests.
        self._requireNamespace(namespace, operation=OPERATION_CREATE)
        key = (namespace, deployment.metadata.name)
        if key in self.deployments:
            raise KubernetesApiError(
                status=HTTP_CONFLICT,
                reason="AlreadyExists",
                operation=OPERATION_CREATE,
            )
        stored = self._applyServerDefaults(deployment, namespace=namespace)
        self.deployments[key] = stored
        return copy.deepcopy(stored)

    async def async_readDeployment(self, *, namespace: str, name: str) -> V1Deployment:
        self.calls.append(
            RecordedCall(operation=OPERATION_READ, namespace=namespace, name=name)
        )
        self._raiseQueued(OPERATION_READ)
        key = (namespace, name)
        if key not in self.deployments:
            if self.deploymentLingerReads > 0:
                # A foreground delete that has not finished yet: the object is
                # still readable while its dependents are removed.
                self.deploymentLingerReads -= 1
                return self._buildLingeringDeployment(namespace=namespace, name=name)
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=OPERATION_READ,
            )
        return copy.deepcopy(self.deployments[key])

    async def async_listPods(
        self,
        *,
        namespace: str,
        labelSelector: str,
    ) -> list[V1Pod]:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_LIST_PODS,
                namespace=namespace,
                labelSelector=labelSelector,
            )
        )
        self._raiseQueued(OPERATION_LIST_PODS)
        if self.podLingerLists > 0:
            self.podLingerLists -= 1
            return [
                buildPod(
                    namespace=namespace,
                    name="lingering-pod",
                    labels=_parseLabelSelector(labelSelector),
                    phase="Running",
                )
            ]
        selected = _parseLabelSelector(labelSelector)
        matched = []
        for pod in self.pods.get(namespace, []):
            labels = (pod.metadata.labels or {}) if pod.metadata is not None else {}
            if all(labels.get(key) == value for key, value in selected.items()):
                matched.append(copy.deepcopy(pod))
        return matched

    async def async_deleteDeployment(
        self,
        *,
        namespace: str,
        name: str,
        propagationPolicy: str = PROPAGATION_FOREGROUND,
        preconditionUid: str = "",
    ) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_DELETE,
                namespace=namespace,
                name=name,
                propagationPolicy=propagationPolicy,
                preconditionUid=preconditionUid,
            )
        )
        self._raiseQueued(OPERATION_DELETE)
        # Gated before the precondition is evaluated, so a test can replace the
        # object here and exercise the read-then-delete window for real.
        await self._async_awaitGate(OPERATION_DELETE)
        key = (namespace, name)
        if key not in self.deployments:
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=OPERATION_DELETE,
            )
        if preconditionUid:
            # A real API server rejects a uid precondition mismatch with 409.
            storedUid = self.deployments[key].metadata.uid or ""
            if storedUid != preconditionUid:
                raise KubernetesApiError(
                    status=HTTP_CONFLICT,
                    reason="Conflict",
                    operation=OPERATION_DELETE,
                )
        selector = self.deployments[key].spec.selector.match_labels or {}
        deletedUid = self.deployments[key].metadata.uid or ""
        del self.deployments[key]
        # The garbage collector: a dependent whose owner reference names the
        # deleted object's uid goes with it.
        for secretKey, ownerUid in list(self.secretOwnerUids.items()):
            if secretKey[0] == namespace and deletedUid and ownerUid == deletedUid:
                self.secrets.pop(secretKey, None)
                del self.secretOwnerUids[secretKey]
        remaining = []
        for pod in self.pods.get(namespace, []):
            labels = (pod.metadata.labels or {}) if pod.metadata is not None else {}
            if all(labels.get(key2) == value for key2, value in selector.items()):
                # A token projected into a Pod dies with the Pod: the real
                # TokenReview refuses a bound token whose Pod is gone.
                self._invalidateTokensForPod(
                    namespace=namespace,
                    podName=pod.metadata.name if pod.metadata is not None else "",
                )
                continue
            remaining.append(pod)
        self.pods[namespace] = remaining

    async def async_getNamespace(self, *, name: str) -> NamespaceInfo | None:
        self.calls.append(
            RecordedCall(operation=OPERATION_GET_NAMESPACE, namespace=name, name=name)
        )
        self._raiseQueued(OPERATION_GET_NAMESPACE)
        return self.namespaces.get(name)

    async def async_createNamespace(self, *, spec: NamespaceSpec) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE_NAMESPACE,
                namespace=spec.name,
                name=spec.name,
            )
        )
        self._raiseQueued(OPERATION_CREATE_NAMESPACE)
        await self._async_awaitGate(OPERATION_CREATE_NAMESPACE)
        if spec.name in self.namespaces:
            raise KubernetesApiError(
                status=HTTP_CONFLICT,
                reason="AlreadyExists",
                operation=OPERATION_CREATE_NAMESPACE,
            )
        self.putNamespace(spec)
        # Kubernetes' own ServiceAccount controller creates `default` in every
        # new namespace, and it does so before anything else gets to. Modelled
        # here because leaving it out made the fake disagree with a real cluster
        # in exactly the way that matters: a caller creating `default` got a
        # clean create instead of the 409 every real cluster returns, so the
        # 409 repair path was never exercised and the rendered
        # `automountServiceAccountToken: false` looked applied when on a real
        # cluster it never was.
        #
        # The account it creates leaves `automountServiceAccountToken` unset,
        # which the API server reads as `true`, and names no `imagePullSecrets`.
        # `automount_service_account_token=True` is that default made explicit;
        # the seam has no third state and does not need one, since every reader
        # of this field asks "does a Pod get an API token?".
        self.serviceAccounts.setdefault(
            (spec.name, DEFAULT_SERVICE_ACCOUNT_NAME),
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=True,
                image_pull_secret_names=(),
            ),
        )

    async def async_deleteNamespace(self, *, name: str) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_DELETE_NAMESPACE, namespace=name, name=name
            )
        )
        self._raiseQueued(OPERATION_DELETE_NAMESPACE)
        if name not in self.namespaces:
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=OPERATION_DELETE_NAMESPACE,
            )
        del self.namespaces[name]
        # Everything namespaced under it goes with it. The cascade is the whole
        # reason identity removal can delete one object and know the identity's
        # credentials are gone.
        for store in (
            self.serviceAccounts,
            self.roleBindings,
            self.networkPolicies,
            self.secrets,
            self.configMaps,
            self.deployments,
        ):
            for key in [key for key in store if key[0] == name]:
                del store[key]
        self.pods.pop(name, None)
        for projected in self.projectedTokens.values():
            if projected.namespace == name:
                projected.invalidated = True

    async def async_createServiceAccount(
        self,
        *,
        namespace: str,
        spec: ServiceAccountSpec,
    ) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE_SERVICE_ACCOUNT,
                namespace=namespace,
                name=spec.name,
            )
        )
        self._raiseQueued(OPERATION_CREATE_SERVICE_ACCOUNT)
        await self._async_awaitGate(OPERATION_CREATE_SERVICE_ACCOUNT)
        self._requireNamespace(namespace, operation=OPERATION_CREATE_SERVICE_ACCOUNT)
        key = (namespace, spec.name)
        if key in self.serviceAccounts:
            raise KubernetesApiError(
                status=HTTP_CONFLICT,
                reason="AlreadyExists",
                operation=OPERATION_CREATE_SERVICE_ACCOUNT,
            )
        self.serviceAccounts[key] = spec

    async def async_getServiceAccount(
        self, *, namespace: str, name: str
    ) -> ServiceAccountSpec | None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_GET_SERVICE_ACCOUNT,
                namespace=namespace,
                name=name,
            )
        )
        self._raiseQueued(OPERATION_GET_SERVICE_ACCOUNT)
        return self.serviceAccounts.get((namespace, name))

    async def async_setServiceAccountPullPosture(
        self,
        *,
        namespace: str,
        name: str,
        image_pull_secret_names: tuple[str, ...],
        automount_service_account_token: bool,
    ) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS,
                namespace=namespace,
                name=name,
            )
        )
        self._raiseQueued(OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS)
        key = (namespace, name)
        existing = self.serviceAccounts.get(key)
        if existing is None:
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS,
            )
        # Only the two patched fields move, which is what makes this a patch:
        # the account's other fields are the ones a replace would silently drop.
        self.serviceAccounts[key] = ServiceAccountSpec(
            name=existing.name,
            automount_service_account_token=bool(automount_service_account_token),
            image_pull_secret_names=tuple(image_pull_secret_names),
        )

    async def async_deleteServiceAccount(self, *, namespace: str, name: str) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_DELETE_SERVICE_ACCOUNT,
                namespace=namespace,
                name=name,
            )
        )
        self._raiseQueued(OPERATION_DELETE_SERVICE_ACCOUNT)
        key = (namespace, name)
        if key not in self.serviceAccounts:
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=OPERATION_DELETE_SERVICE_ACCOUNT,
            )
        del self.serviceAccounts[key]
        for projected in self.projectedTokens.values():
            if projected.namespace == namespace and projected.serviceAccount == name:
                projected.invalidated = True

    async def async_createRoleBinding(
        self,
        *,
        namespace: str,
        spec: RoleBindingSpec,
    ) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE_ROLE_BINDING,
                namespace=namespace,
                name=spec.name,
            )
        )
        self._raiseQueued(OPERATION_CREATE_ROLE_BINDING)
        self._requireNamespace(namespace, operation=OPERATION_CREATE_ROLE_BINDING)
        key = (namespace, spec.name)
        if key in self.roleBindings:
            raise KubernetesApiError(
                status=HTTP_CONFLICT,
                reason="AlreadyExists",
                operation=OPERATION_CREATE_ROLE_BINDING,
            )
        self.roleBindings[key] = spec

    async def async_getSecret(self, *, namespace: str, name: str) -> Secret | None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_GET_SECRET, namespace=namespace, name=name
            )
        )
        self._raiseQueued(OPERATION_GET_SECRET)
        # A read in a namespace that does not exist is a 404 on a real API
        # server, and the adapter turns a 404 into `None`, so both absences
        # arrive here as the same answer and no caller has to tell them apart.
        return self.secrets.get((namespace, name))

    async def async_getConfigMap(
        self, *, namespace: str, name: str
    ) -> ConfigMap | None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_GET_CONFIG_MAP, namespace=namespace, name=name
            )
        )
        self._raiseQueued(OPERATION_GET_CONFIG_MAP)
        # As for a Secret: the adapter turns a 404 into `None`. A copy is
        # returned so a caller cannot edit the stored object in place.
        stored = self.configMaps.get((namespace, name))
        if stored is None:
            return None
        return ConfigMap(name=stored.name, data=dict(stored.data))

    async def async_createOrReplaceSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
    ) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE_OR_REPLACE_SECRET,
                namespace=namespace,
                name=secret.name,
            )
        )
        self._raiseQueued(OPERATION_CREATE_OR_REPLACE_SECRET)
        await self._async_awaitGate(OPERATION_CREATE_OR_REPLACE_SECRET)
        # The same namespace guard the other namespaced writes have: a copy
        # written into a namespace that was never created is how a caller would
        # come to believe an identity's objects are ready when its namespace
        # creation had failed.
        self._requireNamespace(namespace, operation=OPERATION_CREATE_OR_REPLACE_SECRET)
        # No 409. Replacing is the point of the verb: a rotated registry
        # credential has to be able to overwrite the copy.
        self.secrets[(namespace, secret.name)] = Secret(
            name=secret.name, type=secret.type, data=dict(secret.data)
        )

    async def async_createOwnedSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
        ownerDeploymentName: str,
        ownerDeploymentUid: str,
    ) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE_OWNED_SECRET,
                namespace=namespace,
                name=secret.name,
            )
        )
        self._raiseQueued(OPERATION_CREATE_OWNED_SECRET)
        await self._async_awaitGate(OPERATION_CREATE_OWNED_SECRET)
        self._requireNamespace(namespace, operation=OPERATION_CREATE_OWNED_SECRET)
        key = (namespace, secret.name)
        if key in self.secrets:
            raise KubernetesApiError(
                status=HTTP_CONFLICT,
                reason="AlreadyExists",
                operation=OPERATION_CREATE_OWNED_SECRET,
            )
        # The API server accepts an owner reference to an object it cannot
        # find and the garbage collector then deletes the dependent. Modelled as
        # a refusal-free create whose owner must exist for it to survive: an
        # owner reference naming no live Deployment is dropped immediately.
        owner = self.deployments.get((namespace, ownerDeploymentName))
        if owner is None or (owner.metadata.uid or "") != ownerDeploymentUid:
            return
        self.secrets[key] = Secret(
            name=secret.name, type=secret.type, data=dict(secret.data)
        )
        self.secretOwnerUids[key] = ownerDeploymentUid

    async def async_replaceSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
    ) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_REPLACE_SECRET,
                namespace=namespace,
                name=secret.name,
            )
        )
        self._raiseQueued(OPERATION_REPLACE_SECRET)
        # A `PUT` of a Secret that does not exist is a 404 on a real API
        # server: the verb never creates.
        if (namespace, secret.name) not in self.secrets:
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=OPERATION_REPLACE_SECRET,
            )
        self.secrets[(namespace, secret.name)] = Secret(
            name=secret.name, type=secret.type, data=dict(secret.data)
        )

    async def async_createNetworkPolicy(
        self,
        *,
        namespace: str,
        manifest: dict[str, Any],
    ) -> None:
        name = ((manifest or {}).get("metadata") or {}).get("name", "")
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE_NETWORK_POLICY,
                namespace=namespace,
                name=name,
            )
        )
        self._raiseQueued(OPERATION_CREATE_NETWORK_POLICY)
        self._requireNamespace(namespace, operation=OPERATION_CREATE_NETWORK_POLICY)
        key = (namespace, name)
        if key in self.networkPolicies:
            raise KubernetesApiError(
                status=HTTP_CONFLICT,
                reason="AlreadyExists",
                operation=OPERATION_CREATE_NETWORK_POLICY,
            )
        self.networkPolicies[key] = copy.deepcopy(manifest)

    async def async_deleteNetworkPolicy(self, *, namespace: str, name: str) -> None:
        self.calls.append(
            RecordedCall(
                operation=OPERATION_DELETE_NETWORK_POLICY,
                namespace=namespace,
                name=name,
            )
        )
        self._raiseQueued(OPERATION_DELETE_NETWORK_POLICY)
        key = (namespace, name)
        if key not in self.networkPolicies:
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=OPERATION_DELETE_NETWORK_POLICY,
            )
        del self.networkPolicies[key]

    async def async_listDeployments(self, *, namespace: str) -> list[DeploymentInfo]:
        self.calls.append(
            RecordedCall(operation=OPERATION_LIST_DEPLOYMENTS, namespace=namespace)
        )
        self._raiseQueued(OPERATION_LIST_DEPLOYMENTS)
        # A list in a namespace that does not exist is an empty list on a real
        # API server, not a 404, so the idle check sees "nothing here" either
        # way and no caller has to distinguish them.
        return [
            DeploymentInfo(name=name)
            for (storedNamespace, name) in sorted(self.deployments)
            if storedNamespace == namespace
        ]

    async def async_createTokenReview(
        self,
        *,
        token: str,
        audiences: Sequence[str],
    ) -> TokenReviewResult:
        requested = tuple(audiences)
        self.calls.append(
            RecordedCall(
                operation=OPERATION_CREATE_TOKEN_REVIEW,
                namespace="",
                audiences=requested,
            )
        )
        self._raiseQueued(OPERATION_CREATE_TOKEN_REVIEW)
        projected = self.projectedTokens.get(token)
        if projected is None or projected.invalidated:
            return TokenReviewResult(authenticated=False)
        granted = tuple(
            audience for audience in requested if audience in projected.audiences
        )
        if requested and not granted:
            # The real server answers an audience mismatch as unauthenticated
            # rather than as an error, and a caller that treated a token for
            # another audience as valid would be the confused-deputy this check
            # exists to prevent.
            return TokenReviewResult(authenticated=False)
        return TokenReviewResult(
            authenticated=True,
            username=(
                f"system:serviceaccount:{projected.namespace}:"
                f"{projected.serviceAccount}"
            ),
            audiences=granted or projected.audiences,
            pod_name=projected.podName,
            pod_uid=projected.podUid,
        )

    async def async_close(self) -> None:
        self.closed = True

    # ------------------------------------------------------------------ detail

    def _requireNamespace(self, namespace: str, *, operation: str) -> None:
        """Refuse a namespaced create into a namespace that does not exist.

        The API server's 404 here is what stops the Security Controller from
        believing an identity's objects are ready when its namespace creation
        silently failed.
        """
        if namespace not in self.namespaces:
            raise KubernetesApiError(
                status=HTTP_NOT_FOUND,
                reason="NotFound",
                operation=operation,
            )

    def _invalidateTokensForPod(self, *, namespace: str, podName: str) -> None:
        for projected in self.projectedTokens.values():
            if projected.namespace == namespace and projected.podName == podName:
                projected.invalidated = True

    def _raiseQueued(self, operation: str) -> None:
        queued = self.queuedFailures.get(operation)
        if queued:
            raise queued.pop(0)

    def _applyServerDefaults(
        self,
        deployment: V1Deployment,
        *,
        namespace: str,
    ) -> V1Deployment:
        """Add the fields a real API server populates on create.

        Present so a test can prove the canonical hash does not move when they
        appear. A fake that echoed the request unchanged would make the
        server-populated-field exclusion untestable.
        """
        stored = copy.deepcopy(deployment)
        stored.metadata.namespace = namespace
        stored.metadata.uid = f"uid-{self.nextResourceVersion}"
        stored.metadata.resource_version = str(self.nextResourceVersion)
        stored.metadata.generation = 1
        stored.metadata.creation_timestamp = datetime.datetime(
            2026, 8, 22, 12, 0, 0, tzinfo=datetime.timezone.utc
        )
        stored.status = V1DeploymentStatus(replicas=1, ready_replicas=0)
        self._applyServerSpecDefaults(stored)
        self.nextResourceVersion += 1
        return stored

    @staticmethod
    def _applyServerSpecDefaults(stored: V1Deployment) -> None:
        """Default the *spec* fields a real API server fills in on create.

        Separate from the metadata bookkeeping above because these are the ones
        that would silently move the canonical hash if the drop-set missed them,
        and because PR 9's integration work wants a fake whose stored object has
        the same shape a real server returns.
        """
        if stored.spec.revision_history_limit is None:
            stored.spec.revision_history_limit = 10
        if stored.spec.progress_deadline_seconds is None:
            stored.spec.progress_deadline_seconds = 600
        podSpec = stored.spec.template.spec
        if podSpec.restart_policy is None:
            podSpec.restart_policy = "Always"
        if podSpec.termination_grace_period_seconds is None:
            podSpec.termination_grace_period_seconds = 30
        if podSpec.dns_policy is None:
            podSpec.dns_policy = "ClusterFirst"
        if podSpec.scheduler_name is None:
            podSpec.scheduler_name = "default-scheduler"
        if podSpec.enable_service_links is None:
            podSpec.enable_service_links = True
        for container in list(podSpec.init_containers or []) + list(
            podSpec.containers or []
        ):
            if container.image_pull_policy is None:
                container.image_pull_policy = "IfNotPresent"
            if container.termination_message_path is None:
                container.termination_message_path = "/dev/termination-log"
            if container.termination_message_policy is None:
                container.termination_message_policy = "File"
            for probe in (
                container.startup_probe,
                container.readiness_probe,
                container.liveness_probe,
            ):
                if probe is None:
                    continue
                if probe.success_threshold is None:
                    probe.success_threshold = 1
                if probe.timeout_seconds is None:
                    probe.timeout_seconds = 1
                if probe.failure_threshold is None:
                    probe.failure_threshold = 3
                if probe.period_seconds is None:
                    probe.period_seconds = 10
                # `initialDelaySeconds` is omitempty: a real server returns an
                # explicitly set 0 as absent, so the fake drops it rather than
                # echoing it back and hiding the asymmetry.
                if probe.initial_delay_seconds == 0:
                    probe.initial_delay_seconds = None

    @staticmethod
    def _buildLingeringDeployment(*, namespace: str, name: str) -> V1Deployment:
        return V1Deployment(
            api_version="apps/v1",
            kind="Deployment",
            metadata=V1ObjectMeta(
                name=name,
                namespace=namespace,
                deletion_timestamp=datetime.datetime(
                    2026, 8, 22, 12, 5, 0, tzinfo=datetime.timezone.utc
                ),
            ),
        )


def _parseLabelSelector(labelSelector: str) -> dict[str, str]:
    selected: dict[str, str] = {}
    for term in (labelSelector or "").split(","):
        if not term:
            continue
        key, _, value = term.partition("=")
        selected[key] = value
    return selected


def buildPod(
    *,
    namespace: str,
    name: str,
    labels: dict[str, str],
    phase: str = "Running",
    reason: str = "",
    conditions: list[V1PodCondition] | None = None,
    containerStatuses: list[V1ContainerStatus] | None = None,
    initContainerStatuses: list[V1ContainerStatus] | None = None,
    creationTimestamp: datetime.datetime | None = None,
    deletionTimestamp: datetime.datetime | None = None,
    includeStatus: bool = True,
) -> V1Pod:
    """Build a real `V1Pod`, including the deliberately underpopulated shapes."""
    metadata = V1ObjectMeta(
        name=name,
        namespace=namespace,
        labels=dict(labels),
        creation_timestamp=creationTimestamp,
        deletion_timestamp=deletionTimestamp,
    )
    if not includeStatus:
        return V1Pod(api_version="v1", kind="Pod", metadata=metadata)
    return V1Pod(
        api_version="v1",
        kind="Pod",
        metadata=metadata,
        status=V1PodStatus(
            phase=phase,
            reason=reason or None,
            conditions=conditions,
            container_statuses=containerStatuses,
            init_container_statuses=initContainerStatuses,
        ),
    )


def buildRunningContainerStatus(
    *,
    name: str,
    ready: bool = True,
    restartCount: int = 0,
    startedAt: datetime.datetime | None = None,
) -> V1ContainerStatus:
    return V1ContainerStatus(
        name=name,
        image="registry/image@sha256:" + "a" * 64,
        image_id="",
        ready=ready,
        restart_count=restartCount,
        state=V1ContainerState(running=V1ContainerStateRunning(started_at=startedAt)),
    )


def buildWaitingContainerStatus(
    *,
    name: str,
    reason: str,
    message: str = "",
    restartCount: int = 0,
) -> V1ContainerStatus:
    return V1ContainerStatus(
        name=name,
        image="registry/image@sha256:" + "a" * 64,
        image_id="",
        ready=False,
        restart_count=restartCount,
        state=V1ContainerState(
            waiting=V1ContainerStateWaiting(reason=reason, message=message or None)
        ),
    )


def buildTerminatedContainerStatus(
    *,
    name: str,
    exitCode: int,
    reason: str,
    signal: int = 0,
    finishedAt: datetime.datetime | None = None,
    restartCount: int = 0,
    asLastState: bool = False,
) -> V1ContainerStatus:
    terminated = V1ContainerStateTerminated(
        exit_code=exitCode,
        reason=reason,
        signal=signal or None,
        finished_at=finishedAt,
    )
    if asLastState:
        return V1ContainerStatus(
            name=name,
            image="registry/image@sha256:" + "a" * 64,
            image_id="",
            ready=False,
            restart_count=restartCount,
            state=V1ContainerState(running=V1ContainerStateRunning()),
            last_state=V1ContainerState(terminated=terminated),
        )
    return V1ContainerStatus(
        name=name,
        image="registry/image@sha256:" + "a" * 64,
        image_id="",
        ready=False,
        restart_count=restartCount,
        state=V1ContainerState(terminated=terminated),
    )


def buildBareContainerStatus(name: str) -> V1ContainerStatus:
    """A container status with neither state nor last_state, as kubelet emits
    briefly at startup. The status mapper must tolerate it."""
    return V1ContainerStatus(
        name=name,
        image="registry/image@sha256:" + "a" * 64,
        image_id="",
        ready=False,
        restart_count=0,
    )


def buildUnschedulableCondition(*, message: str) -> V1PodCondition:
    return V1PodCondition(
        type="PodScheduled",
        status="False",
        reason="Unschedulable",
        message=message,
    )


@dataclass
class RecordedReconcileRow:
    """The one durable row every call for an executor shares.

    Production's `_ExecutorMetadata` is cached per executor, so a Launch and a
    Destroy for the same executor mutate and read the *same* object. A writer
    that kept its state privately would make each call look like it had its own
    row, which is exactly the shape in which the stale-snapshot bug is
    invisible: an in-flight Launch's namespace would never become visible to the
    Destroy waiting behind it. One shared row per test reproduces production.
    """

    reconcileState: int = executor_control_service_pb2.RECONCILE_UNKNOWN
    namespace: str = ""
    deploymentName: str = ""
    canonicalSpecHash: str = ""


@dataclass
class RecordingReconcileStateWriter:
    """Records reconciliation writes in order, without a database.

    The executor decides when each transition happens relative to the API calls,
    so the assertion that matters is the interleaving. Recording the writes and
    the fake's call log side by side is what makes that interleaving checkable.

    `row` is the shared durable state. Writes update it and `async_readSnapshot`
    reads it back, so a backend that re-reads after taking its lock sees what a
    concurrent call persisted -- the behaviour operator design §7.7 requires of
    Destroy.
    """

    api: FakeKubernetesApi | None = None
    writes: list[tuple[str, Any]] = field(default_factory=list)
    row: RecordedReconcileRow = field(default_factory=RecordedReconcileRow)

    async def async_recordIntended(
        self,
        *,
        namespace: str,
        deploymentName: str,
        canonicalSpecHash: str,
    ) -> None:
        self.writes.append(
            (
                "intended",
                {
                    "namespace": namespace,
                    "deploymentName": deploymentName,
                    "canonicalSpecHash": canonicalSpecHash,
                    "callsBefore": len(self.api.calls) if self.api else 0,
                },
            )
        )
        self.row.reconcileState = executor_control_service_pb2.RECONCILE_INTENDED
        self.row.namespace = namespace
        self.row.deploymentName = deploymentName
        self.row.canonicalSpecHash = canonicalSpecHash

    async def async_recordObserved(self) -> None:
        self.writes.append(
            ("observed", {"callsBefore": len(self.api.calls) if self.api else 0})
        )
        self.row.reconcileState = executor_control_service_pb2.RECONCILE_OBSERVED

    async def async_recordDestroying(self) -> None:
        self.writes.append(
            ("destroying", {"callsBefore": len(self.api.calls) if self.api else 0})
        )
        self.row.reconcileState = executor_control_service_pb2.RECONCILE_DESTROYING

    async def async_readSnapshot(self) -> ReconcileSnapshot:
        """The shared row as it stands now, the way production re-reads it."""
        return ReconcileSnapshot(
            reconcileState=self.row.reconcileState,
            namespace=self.row.namespace,
            deploymentName=self.row.deploymentName,
            canonicalSpecHash=self.row.canonicalSpecHash,
        )

    def states(self) -> list[str]:
        return [state for state, _ in self.writes]
