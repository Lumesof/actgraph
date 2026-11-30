"""Narrow Kubernetes API surface the operator executor depends on.

The protocol declared here is deliberately much smaller than the official
Kubernetes Python client. It exposes exactly the operations the Executor Control
`Role` grants verbs for in the design's concrete-values section: create, get and
delete on `apps/deployments`, get/list on core `pods`, and create -- only create --
on core `secrets`, for the node bind token (§10.6, §17.4). Nothing here can
update or patch a Deployment, which is what the not-patched rule requires, and
nothing here watches, because no component of this design runs an informer.

Narrowing the surface is also what makes a *failing-capable* fake possible. A
fake that implements a handful of methods can return 409, 404, a timeout, or a
malformed object, whereas a mock of the official client answers every attribute
and so proves only that the code ran.

The protocol carries a second, smaller set of verbs that the *Security
Controller* is permitted rather than the executor: namespaces, ServiceAccounts,
RoleBindings and NetworkPolicies, a Deployment listing for the idle check, the
one image pull Secret it copies into each identity namespace, the
`image-pull-connections` ConfigMap it reads, and TokenReview. They live here because the Security Controller design fixes this
protocol and its fake as the only seam through which Kubernetes is faked, so a
second protocol would mean a second fake and two sets of invariants. The two
grants stay distinct where it matters -- the operator design's Executor Control
Role grants none of the verbs below -- and, as above, every result is a plain
value rather than a client model, so a caller cannot reach past the seam into
the official client's object graph.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    # Type-only. The module has `from __future__ import annotations`, so every
    # annotation below is a string and none of these are evaluated at runtime.
    #
    # Guarded rather than imported outright because the *error types* in this
    # module are named in `ExecutorControlService`'s except clauses, while the
    # official Kubernetes client is a heavyweight wheel that only the adapter and
    # the Deployment builder actually need.
    #
    # The reach of that is easy to underestimate, so it is spelled out. The
    # control service imports `kubernetes_executor` lazily, and
    # `kubernetes_executor` imports this module at its own scope -- so the lazy
    # import pulls this one in on the *first launch, status read, or destroy*,
    # whichever backend served it. `StandaloneGraphTestDriver` drives the local
    # development backend through that same control service, and its target
    # carries no Kubernetes wheel by design. Un-guarding these two lines
    # therefore breaks the local development harness on its first RPC, not the
    # deployed binary.
    #
    # This guard predates the move of the shared lifecycle dataclasses out to
    # `executor/workload_lifecycle.py`. That move did retire half its original
    # justification -- the local backend no longer imports anything from this
    # package at all -- but not the half above, which runs through the control
    # service rather than through the backend. The adapter still imports the real
    # classes, so a genuinely missing dependency still fails at process start in
    # the deployed binary, which is where it should.
    from kubernetes.client.models.v1_deployment import V1Deployment
    from kubernetes.client.models.v1_pod import V1Pod

# HTTP statuses this design assigns meaning to. 409 is not an error by itself:
# it is the duplicate-Launch signal resolved against the canonical spec hash.
HTTP_NOT_FOUND = 404
HTTP_CONFLICT = 409

# Foreground propagation removes dependents before the Deployment disappears,
# which is what lets Destroy wait on a single object and know the Pods went
# with it.
PROPAGATION_FOREGROUND = "Foreground"

# Extra claims the API server attaches to a TokenReview result for a *bound*
# ServiceAccount token -- one projected into a Pod. They are the only way to
# learn which Pod presented the token, which is what the Security Controller
# design's token exchange logs alongside the minted token's `jti`. They are
# absent for a legacy or unbound token, so both fields are optional.
POD_NAME_EXTRA_CLAIM = "authentication.kubernetes.io/pod-name"
POD_UID_EXTRA_CLAIM = "authentication.kubernetes.io/pod-uid"


@dataclass(frozen=True)
class NamespaceSpec:
    """The namespace posture a caller asks for, independent of client models."""

    name: str
    labels: Mapping[str, str] = field(default_factory=dict)
    annotations: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class NamespaceInfo:
    """What a namespace read observes. Deliberately not a `V1Namespace`.

    Returning a plain value rather than the client model keeps the protocol
    implementable without the Kubernetes wheel, which is the property that lets
    the fake enforce API-server invariants without one.
    """

    name: str
    labels: Mapping[str, str] = field(default_factory=dict)
    annotations: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ServiceAccountSpec:
    """A ServiceAccount to create in an identity namespace.

    `automount_service_account_token` is false for every identity ServiceAccount
    this design creates: the ambient Kubernetes API token stays disabled, and the
    only credential a pod receives is the separately projected token of the
    Security Controller design's token exchange.

    `image_pull_secret_names` is expressible here because it is the field that
    makes a Pod in an identity namespace able to pull an operator image from a
    private registry: the namespace posture renderer puts it on both accounts,
    and a seam that could not carry it would drop it silently and leave every
    such Pod in ImagePullBackOff. It is a Secret *reference*, not a credential;
    the Secret itself is copied by the verbs below.
    """

    name: str
    automount_service_account_token: bool = False
    image_pull_secret_names: tuple[str, ...] = ()


@dataclass(frozen=True)
class Secret:
    """One Secret, in the form the API server carries it on the wire.

    `data` holds the API server's own representation -- each value base64
    encoded -- and is passed through unchanged in both directions. That is what
    makes a copy byte-identical to its source: nothing here decodes, re-encodes,
    or normalizes a value, so a registry credential cannot be reshaped between
    the namespace the deploy wrote it into and the identity namespace it is
    copied to.

    The same type is returned by a read and accepted by a write, unlike the
    namespace pair above, because a copy is exactly a read followed by a write
    of what was read and a second type would only invite a field to be dropped
    in between.

    Values are never logged. `type` is the Kubernetes secret type, for example
    `kubernetes.io/dockerconfigjson`, and is part of what is copied: a
    dockerconfigjson Secret written as `Opaque` is one the kubelet ignores.
    """

    name: str
    type: str = "Opaque"
    data: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ConfigMap:
    """One ConfigMap, as the API server carries its string `data` on the wire.

    `data` is passed through verbatim: the reader parses and digests the exact
    strings that were written, so nothing here strips, re-encodes or reorders a
    value. `binaryData` is not read; the one ConfigMap read through this seam
    carries none.
    """

    name: str
    data: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RoleBindingSpec:
    """A namespaced RoleBinding of one ClusterRole to one ServiceAccount.

    Only this shape is expressible: the executor ClusterRole of the operator
    design is bound per identity namespace and nowhere else, so there is no
    subject list and no ClusterRoleBinding to express.
    """

    name: str
    cluster_role_name: str
    service_account_name: str
    service_account_namespace: str


@dataclass(frozen=True)
class DeploymentInfo:
    """The name of one Deployment in a namespace.

    Names are all the idle check of the Security Controller design needs: an
    identity namespace that still holds any Deployment is kept, and nothing about
    that decision looks at a Deployment's spec or status.
    """

    name: str


@dataclass(frozen=True)
class TokenReviewResult:
    """The outcome of a TokenReview, reduced to what the exchange path uses.

    `authenticated` false is a *normal* answer, not an error: an expired token,
    a token for a deleted Pod, and an audience the token does not carry all
    arrive this way, and the caller answers each with the same refusal.
    """

    authenticated: bool
    username: str = ""
    audiences: tuple[str, ...] = ()
    pod_name: str | None = None
    pod_uid: str | None = None


class KubernetesApiError(RuntimeError):
    """A Kubernetes API call returned a non-success HTTP status.

    The status is carried structurally rather than parsed back out of a message
    because the whole idempotency argument turns on telling 404 and 409 apart.
    """

    def __init__(
        self,
        *,
        status: int,
        reason: str = "",
        body: str = "",
        operation: str = "",
    ) -> None:
        super().__init__(
            f"Kubernetes API {operation or 'call'} failed status={status} reason={reason}"
        )
        self.status = int(status)
        self.reason = reason
        self.body = body
        self.operation = operation

    def isNotFound(self) -> bool:
        return self.status == HTTP_NOT_FOUND

    def isConflict(self) -> bool:
        return self.status == HTTP_CONFLICT


class KubernetesApiConnectionError(KubernetesApiError):
    """A Kubernetes API call never got an answer: the connection failed.

    A refused or reset connection, a host that cannot be reached, retries spent
    on either. There is no HTTP status, so `status` is 0, which is neither
    404 nor 409: a caller that branches on those never reads it as absence or
    a conflict. It is a `KubernetesApiError` so that the callers which already
    treat an unexpected status as transient cover it without naming it. Not
    every caller does: what each one does is its own handling of an unexpected
    `KubernetesApiError`.

    - The Security Controller's readers and writers treat it as transient and
      retry on their next pass; the ones that report it name it as a failed
      connection rather than quoting status 0.
    - The executor's Destroy delete reports it as an incomplete Destroy that
      leaves the metadata for a retry, naming the failed connection.
    - The executor's Launch create and its Deployment reads re-raise it, as
      they re-raise any status other than 404 or 409.

    A caller that reports this error must not quote its `status`: no HTTP
    status came back.
    """

    def __init__(self, *, operation: str, reason: str = "") -> None:
        super().__init__(
            status=0,
            reason=reason or "connection failed",
            operation=operation,
        )


class KubernetesApiTimeoutError(RuntimeError):
    """A Kubernetes API call did not complete inside its request timeout.

    Distinct from `KubernetesApiError` because a timeout carries no status: the
    call may or may not have landed, so a create that times out must be resolved
    by the 409 path on retry rather than treated as a failure.
    """

    def __init__(self, *, operation: str, timeoutSeconds: float) -> None:
        super().__init__(
            f"Kubernetes API {operation} timed out after {timeoutSeconds}s"
        )
        self.operation = operation
        self.timeoutSeconds = timeoutSeconds


@runtime_checkable
class KubernetesApi(Protocol):
    """The only Kubernetes operations the executor is permitted to perform."""

    async def async_createDeployment(
        self,
        *,
        namespace: str,
        deployment: V1Deployment,
    ) -> V1Deployment:
        """Create a Deployment. Raises `KubernetesApiError` with status 409 when
        an object already exists at that name."""
        ...

    async def async_readDeployment(
        self,
        *,
        namespace: str,
        name: str,
    ) -> V1Deployment:
        """Read a Deployment. Raises `KubernetesApiError` with status 404 when
        absent; absence is a normal, load-bearing observation here, so callers
        catch it rather than receiving `None`."""
        ...

    async def async_listPods(
        self,
        *,
        namespace: str,
        labelSelector: str,
    ) -> list[V1Pod]:
        """List Pods selected by a label selector."""
        ...

    async def async_deleteDeployment(
        self,
        *,
        namespace: str,
        name: str,
        propagationPolicy: str = PROPAGATION_FOREGROUND,
        preconditionUid: str = "",
    ) -> None:
        """Delete a Deployment. Raises `KubernetesApiError` with status 404 when
        already absent, which Destroy treats as success.

        `preconditionUid` closes the window between the ownership read and this
        call. Without it the object could be deleted and recreated in between and
        this call would delete the replacement. It is a parameter on an existing
        verb, not a new verb: the protocol still grants no `update` or `patch`,
        which is what makes the immutable-conflict path enforceable by type.

        A uid mismatch surfaces as `KubernetesApiError` with status 409.
        """
        ...

    async def async_createOwnedSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
        ownerDeploymentName: str,
        ownerDeploymentUid: str,
    ) -> None:
        """Create a Secret owned by a Deployment. Never replaces one.

        Executor Control's one Secret verb (design §17.4): `create` and nothing
        else, so a Secret already at the name is a 409 `KubernetesApiError` for
        the caller to read, not something this call reads or overwrites. The
        owner reference names the Deployment by uid, so the garbage collector
        deletes the Secret with it and no Secret `delete` is ever needed.
        """
        ...

    async def async_getNamespace(self, *, name: str) -> NamespaceInfo | None:
        """Read a namespace, or `None` when it does not exist.

        `None` rather than a 404 because the caller's question is "must I create
        this?", and a namespace that is absent is the expected answer on the
        first admission of every identity -- unlike a missing Deployment, whose
        absence is a lifecycle observation the reconciler branches on.
        """
        ...

    async def async_createNamespace(self, *, spec: NamespaceSpec) -> None:
        """Create a namespace. Raises `KubernetesApiError` with status 409 when
        one already exists at that name."""
        ...

    async def async_deleteNamespace(self, *, name: str) -> None:
        """Delete a namespace and, with it, everything namespaced under it.

        Raises `KubernetesApiError` with status 404 when already absent, which
        identity removal treats as success.
        """
        ...

    async def async_createServiceAccount(
        self,
        *,
        namespace: str,
        spec: ServiceAccountSpec,
    ) -> None:
        """Create a ServiceAccount. 409 on a duplicate name, 404 when the
        namespace does not exist."""
        ...

    async def async_getServiceAccount(
        self, *, namespace: str, name: str
    ) -> ServiceAccountSpec | None:
        """Read a ServiceAccount, or `None` when it does not exist.

        `None` rather than a 404 for the same reason `async_getNamespace`
        returns it: the caller's question is "is this already what I want?",
        and absence is an ordinary answer.

        The one caller is the Security Controller repairing an account created
        before the cluster's image pull Secret existed. A create that returns
        409 is not proof the existing object matches what was rendered, and for
        `imagePullSecrets` it very often is not: the first identity of a
        cluster whose `gar-pull` Secret has not been applied yet gets an
        account naming no pull Secret, and nothing would ever revisit it.
        """
        ...

    async def async_setServiceAccountPullPosture(
        self,
        *,
        namespace: str,
        name: str,
        image_pull_secret_names: tuple[str, ...],
        automount_service_account_token: bool,
    ) -> None:
        """Set a ServiceAccount's `imagePullSecrets` and automount flag.

        A patch of those two fields rather than a replace of the object. A
        ServiceAccount carries state this component did not write -- the
        `secrets` list the token controller maintains, and whatever labels or
        annotations a cluster policy added -- and a replace built from a
        rendered spec would drop all of it. The narrow verb is also what keeps
        the RBAC grant readable: `patch serviceaccounts` exists for this and
        for nothing else.

        Two fields and not one, because on a real cluster the account this
        repairs is usually the namespace's `default`, and the ServiceAccount
        controller created it *before* the Security Controller's own create
        could -- which is why that create returns 409 in the first place. An
        account created that way has `automountServiceAccountToken` unset,
        which Kubernetes reads as **true**: every Pod in the namespace that
        does not opt out gets an ambient Kubernetes API token. The rendered
        posture says false, so the repair has to carry the flag or the design's
        "Pods hold no API token" claim is true only of the accounts this
        controller managed to create first.

        404 when the ServiceAccount or its namespace is absent.
        """
        ...

    async def async_deleteServiceAccount(self, *, namespace: str, name: str) -> None:
        """Delete a ServiceAccount, invalidating every token projected from it.

        404 when the ServiceAccount or its namespace is already absent.
        """
        ...

    async def async_createRoleBinding(
        self,
        *,
        namespace: str,
        spec: RoleBindingSpec,
    ) -> None:
        """Bind a ClusterRole inside one namespace. 409 on a duplicate name, 404
        when the namespace does not exist."""
        ...

    async def async_getSecret(self, *, namespace: str, name: str) -> Secret | None:
        """Read a Secret, or `None` when it does not exist.

        `None` rather than a 404 for the same reason `async_getNamespace`
        answers that way: the caller's question is "is there one to copy?", and
        a cluster on a public registry legitimately has none. Only the image
        pull Secret of the operator design is read through this; nothing in this
        design reads a Secret it did not itself write, and the Security
        Controller's grant names that one Secret.
        """
        ...

    async def async_getConfigMap(
        self, *, namespace: str, name: str
    ) -> ConfigMap | None:
        """Read a ConfigMap, or `None` when it does not exist.

        `None` rather than a 404 for the same reason as `async_getSecret`: the
        caller's question is "is there one?", and absence is a legitimate
        answer. The one ConfigMap read in this design is the Security
        Controller's `image-pull-connections` in its control namespace, and the
        controller's Role scopes its `get` to that name.
        """
        ...

    async def async_createOrReplaceSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
    ) -> None:
        """Write a Secret, replacing one that already exists at that name.

        Unlike every other create in this protocol a 409 is *not* the caller's
        signal here: a registry credential is rotated in place, so the copy in
        an identity namespace has to be able to catch up with its source. The
        replace is therefore part of this one verb rather than a second one, so
        no caller can write a create-only copy that silently keeps stale
        credentials.

        404 when the namespace does not exist.
        """
        ...

    async def async_replaceSecret(
        self,
        *,
        namespace: str,
        secret: Secret,
    ) -> None:
        """Replace an existing Secret's type and data. Never creates one.

        For a Secret the caller may only `update`: the origin Secret of the
        Security Controller design §6.1, which the cluster manifest renders and
        whose Role grants `get` and `update` by name and no `create`. A `PUT`
        and nothing else, so a missing Secret is a 404 the caller reports, not
        a create the Role would refuse with 403.
        """
        ...

    async def async_createNetworkPolicy(
        self,
        *,
        namespace: str,
        manifest: dict[str, Any],
    ) -> None:
        """Create a NetworkPolicy from a rendered manifest.

        The manifest is passed through rather than modelled because its content
        is owned by the cluster manifest builder's rendering library, which is
        the single copy of the namespace posture; re-typing it here would be the
        second copy the design forbids.

        409 on a duplicate name, 404 when the namespace does not exist.
        """
        ...

    async def async_deleteNetworkPolicy(self, *, namespace: str, name: str) -> None:
        """Delete a NetworkPolicy. 404 when already absent."""
        ...

    async def async_listDeployments(self, *, namespace: str) -> list[DeploymentInfo]:
        """List the Deployments in a namespace, by name.

        Used only by the idle check that refuses to remove an identity whose
        namespace still holds preserved resources.
        """
        ...

    async def async_createTokenReview(
        self,
        *,
        token: str,
        audiences: Sequence[str],
    ) -> TokenReviewResult:
        """Ask the API server to authenticate a projected ServiceAccount token.

        A token the server does not accept -- expired, unknown, bound to a Pod
        that no longer exists, or not carrying any of `audiences` -- comes back
        with `authenticated` false rather than as an exception.
        """
        ...

    async def async_close(self) -> None:
        """Release transport resources, including any thread pool."""
        ...
