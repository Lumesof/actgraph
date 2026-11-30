"""Create and remove the Kubernetes objects one workload identity runs under.

This is step 4 of Security Controller design §8.3 "Admission" and the removal
paragraph that follows it. Admission (`admission.py`) has already committed the
identity's key, its namespace name, and its ServiceAccount name; this module is
what makes those names exist on the cluster, and what takes them away again once
nothing has referenced the identity for a day.

Three properties are the whole design, and each is here for a reason:

- **The posture is rendered, never restated.** Every object comes out of
  `//lumecode/actgraph/cluster:namespace_posture`'s `renderIdentityNamespace`,
  which is the same function the cluster manifest builder calls for the operator
  namespace it renders at deploy time (design §8.2). A second copy of any policy
  is what this module exists to avoid: an identity namespace with a *subtly*
  different egress rule denies the address the sidecar actually dials, and
  because the OpNet heartbeat is the readiness authority the symptom is a job
  hanging at readiness with nothing naming the cause. A manifest kind the
  renderer emits that this module has no seam call for is therefore a hard
  error naming the kind, not a silent skip: skipping is how a policy would go
  missing from a namespace that still reports itself ready.

- **Adoption is verified, never assumed.** A namespace name is a random draw
  whose uniqueness is checked against this cluster's *database*, and the
  database is not the cluster. A namespace can already exist at that name --
  left by an earlier life of the same cluster, or created by something else --
  with no row to show for it, and adopting it would run this identity's Pods
  and project its tokens inside policies and workloads somebody else wrote. So
  an existing namespace is read back and its `lumesof.dev/service-principal`
  annotation must name this principal. If it does not, the identity's row is
  moved to a freshly drawn name and the pass restarts on it; after
  `MAX_NAMESPACE_DRAWS` refusals the identity is left not ready, which is a
  state `ResolveServiceAccount` already reports to Flow Server as "wait".
  Adoption also requires the **incarnation** (design §8.3, *Incarnation
  pinning*): a namespace created for a pinned row carries
  `lumesof.dev/identity-uuid`, and a namespace carrying it is adopted only by
  a row pinned to that UUID -- never by an unpinned row, and never by the
  successor of a deleted identity, whose namespace may still stand with a
  failed operator's preserved resources.

- **Applying is idempotent, and admission never fails because of Kubernetes.**
  Every create treats a 409 as "already there" -- for the Namespace itself only
  after the ownership check above has been repeated -- so a pass that failed
  half-way can simply be run again; and `JobAdmitter` catches whatever this raises,
  returning the identity with `kubernetes_objects_ready` false. Flow Server is
  told the truth and waits; `async_retryPendingObjects` finishes the job. The
  alternative -- failing the admission -- would turn a transient API server
  blip into a rejected job whose capability token has already been burned.

- **The registry pull Secret travels with the namespace.** On a cluster whose
  operator images come from a private registry, the deploy writes one
  `dockerconfigjson` Secret into the control namespace, and a namespace without
  a copy of it renders operator Pods that sit in ImagePullBackOff -- a job that
  is admitted, launched, and then never becomes ready, with nothing in the
  Security Controller naming the cause. So the pull Secret is written into the
  identity namespace and named on the rendered ServiceAccounts. With a
  `PullCredentialComposer` (`pull_credential.py`, design §8.3 "The image pull
  credential") it is the composed document -- the LORe entry and the registry
  entries of the accepted mappings, with that Secret's entries as the by-key
  fallback -- and otherwise a copy of that Secret. It is compared before it is written, so
  a rotated credential catches up on the next pass and an unrotated one costs
  nothing; and it needs no cleanup, because deleting the namespace deletes it.

- **Removal is refused while the namespace holds anything.** The operator
  design preserves a failed operator's Deployment and Pods for debugging until
  an explicit cleanup, so an identity namespace holding preserved resources is
  kept, unrenewed, until they are gone. And the readiness flag is cleared
  *before* the namespace is deleted, so an admission that arrives in the middle
  of a removal observes the truth rather than a stale `ready`. That admission
  also re-references the identity, which is why `async_deleteIdentity` can
  refuse: the row survives with its objects marked not ready, and the next
  retry pass recreates the namespace under the name the identity already holds.
  An identity whose incarnation ended is not idle-removed: its row is released
  at zero references, with no grace period, and its namespace recorded in
  `tab_released_identity_namespaces`; the drain below deletes each recorded
  namespace under the same preserved-resources rule, then forgets the record.

Log lines here name a principal and a namespace. They carry no key material and
no token.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Awaitable, Callable, Mapping
import asyncio
import logging
import uuid

from lumecode.actgraph.cluster.namespace_posture import (
    SECURITY_CONTROLLER_API_PORT,
    SERVICE_PRINCIPAL_ANNOTATION_KEY,
    IdentityNamespaceSpec,
    renderIdentityNamespace,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApi,
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,
    NamespaceSpec,
    RoleBindingSpec,
    Secret,
    ServiceAccountSpec,
)
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    ImagePullConnectionsOutcome,
    ImagePullConnectionsReader,
)
from lumecode.actgraph.security_controller.workload.pull_credential import (
    ComposedDocument,
    PullCredentialComposer,
    secretDigest,
)
from lumecode.actgraph.security_controller.workload.store import (
    IdentityMissing,
    IdentityStillReferenced,
    WorkloadIdentityRecord,
    WorkloadStore,
)

logger = logging.getLogger(__name__)

__all__ = [
    "DEFAULT_GRACE_PERIOD",
    "DEFAULT_POLL_INTERVAL_SECONDS",
    "IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT",
    "IDENTITY_UUID_ANNOTATION_KEY",
    "IDENTITY_PULL_SECRET_MISSING_EVENT",
    "IDENTITY_REMOVAL_DEFERRED_EVENT",
    "MAX_NAMESPACE_DRAWS",
    "PULL_SECRET_SOURCE_UNREADABLE_EVENT",
    "IdentityNamespaceConflict",
    "IdentityObjectManager",
    "UnsupportedIdentityManifestError",
]

# Design §8.3: "An identity that stays at zero references for 24 hours is
# removed." The grace period exists so a job that ends and a successor that
# starts minutes later do not race namespace deletion.
DEFAULT_GRACE_PERIOD = timedelta(hours=24)
# The background pass. Faster than renewal's five minutes because a pending
# namespace blocks a job that is already admitted and waiting to launch.
DEFAULT_POLL_INTERVAL_SECONDS = 60.0

#: How many pull-Secret reconcile passes may answer "already verified" from
#: memory before one re-reads every ready identity's ServiceAccounts.
#:
#: The pass runs once per `DEFAULT_POLL_INTERVAL_SECONDS`, so 10 is about ten
#: minutes of bounded drift: if a cluster administrator edits an identity
#: namespace's ServiceAccount by hand -- the only writer that can, since the
#: namespace's own Pods hold no Kubernetes API token -- the reference and the
#: automount flag are repaired within that window rather than at the next
#: restart. The alternative to a sweep is trusting the in-memory set forever,
#: which turns one hand edit into a permanent `ImagePullBackOff` or a
#: permanently automounted `default`. The alternative to the set is what this
#: replaces: two unconditional `get serviceaccounts` per ready identity per
#: minute, for the life of the process, to confirm nothing changed.
PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES = 10

IDENTITY_REMOVAL_DEFERRED_EVENT = "lumesof.security_controller.identity_removal_deferred"
IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT = (
    "lumesof.security_controller.identity_namespace_adoption_refused"
)
IDENTITY_PULL_SECRET_MISSING_EVENT = (
    "lumesof.security_controller.identity_pull_secret_missing"
)
PULL_SECRET_SOURCE_UNREADABLE_EVENT = (
    "lumesof.security_controller.pull_secret_source_unreadable"
)

#: The annotation naming the incarnation an identity namespace was created
#: for (operator execution design §17.2; Security Controller design §8.3,
#: *Incarnation pinning*). Applied here rather than by the shared renderer, so
#: the operator namespace the cluster manifest builder renders is unchanged:
#: only an identity row has an incarnation. The value is the pinned identity
#: UUID in its canonical lowercase form.
IDENTITY_UUID_ANNOTATION_KEY = "lumesof.dev/identity-uuid"

# How many namespace names one `async_ensureObjects` pass may draw before it
# gives up on this identity. Three, because a single refusal already means
# something on the cluster is holding a name this cluster's database believes is
# free, and a pass that redrew indefinitely would spin against it rather than
# leaving a row an operator can look at.
MAX_NAMESPACE_DRAWS = 3

_KIND_NAMESPACE = "Namespace"
_KIND_SERVICE_ACCOUNT = "ServiceAccount"
_KIND_ROLE_BINDING = "RoleBinding"
_KIND_NETWORK_POLICY = "NetworkPolicy"


class _SourceRead(Enum):
    """What one read of the configured pull Secret found.

    `ABSENT` is a 404 and nothing else: the control namespace holds no Secret
    of that name, which on a cluster that pulls only from public registries is
    the normal state (design §8.3, "Bootstrap and availability": a 404 is
    absence). `FAILED` is every other way the read did not produce a Secret --
    a non-404 status or a timeout -- and says nothing about whether it exists.
    """

    OK = "ok"
    ABSENT = "absent"
    FAILED = "failed"


class IdentityNamespaceConflict(RuntimeError):
    """Every namespace name this identity drew was already owned by someone else.

    The identity is left not ready and its row keeps the last name it drew, so
    `ResolveServiceAccount` refuses with `FAILED_PRECONDITION` and Flow Server
    waits rather than launching a Pod into a namespace this cluster does not
    control. The next pass tries again.
    """


class _NamespaceOwnedByAnotherPrincipal(Exception):
    """Internal: a namespace exists at this name and is not this identity's.

    Carries both principals so the warning can name them. Never escapes this
    module: `async_ensureObjects` turns it into a redraw, or, once the draws run
    out, into `IdentityNamespaceConflict`. `detail` is what the warning says
    the namespace is, so a subclass can refuse for another reason through the
    same loop.
    """

    def __init__(
        self,
        *,
        namespace: str,
        expected: str,
        observed: str,
        detail: str | None = None,
    ) -> None:
        self.namespace = namespace
        self.expected = expected
        self.observed = observed
        self.detail = (
            f"annotated for {observed or 'no principal at all'}"
            if detail is None
            else detail
        )
        super().__init__(f"namespace {namespace} for {expected} is {self.detail}")


class _NamespacePinnedToAnotherIncarnation(_NamespaceOwnedByAnotherPrincipal):
    """Internal: this principal's namespace, for an incarnation not the row's.

    The principal annotation matches, but the namespace carries an
    `IDENTITY_UUID_ANNOTATION_KEY` the row is not pinned to -- the namespace
    of a deleted predecessor, or one an unpinned row may not adopt. Redrawn
    exactly like a stranger's namespace.
    """

    def __init__(
        self,
        *,
        namespace: str,
        principal: str,
        observed_identity_uuid: str,
        identity_uuid: uuid.UUID | None,
    ) -> None:
        pinned = (
            "an unpinned row"
            if identity_uuid is None
            else f"a row pinned to {identity_uuid}"
        )
        super().__init__(
            namespace=namespace,
            expected=principal,
            observed=principal,
            detail=(
                f"pinned to another incarnation ({observed_identity_uuid}), and "
                f"the identity is {pinned}"
            ),
        )
        self.observed_identity_uuid = observed_identity_uuid
        self.identity_uuid = identity_uuid


class UnsupportedIdentityManifestError(RuntimeError):
    """The renderer emitted a kind this module has no seam call for.

    Raised rather than skipped. The renderer is the single copy of the identity
    namespace posture, so a kind appearing here that this module cannot apply
    means the posture grew an object the Security Controller is not creating --
    and a namespace missing one of its NetworkPolicies would still report itself
    ready. Failing names the kind so the omission is fixed rather than shipped.
    """


class IdentityObjectManager:
    """Owns the Kubernetes objects behind every workload identity on a cluster."""

    def __init__(
        self,
        *,
        api: KubernetesApi,
        store: WorkloadStore,
        control_namespace: str,
        security_controller_port: int = SECURITY_CONTROLLER_API_PORT,
        image_pull_secret_name: str = "",
        clock: Callable[[], datetime],
        grace_period: timedelta = DEFAULT_GRACE_PERIOD,
        poll_interval_seconds: float = DEFAULT_POLL_INTERVAL_SECONDS,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        image_pull_connections: ImagePullConnectionsReader | None = None,
        pull_credential: PullCredentialComposer | None = None,
    ) -> None:
        if not control_namespace:
            raise ValueError("control_namespace must be provided")
        if grace_period < timedelta(0):
            raise ValueError("grace_period must not be negative")
        if poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be positive")
        self._api = api
        self._store = store
        self._controlNamespace = control_namespace
        self._securityControllerPort = int(security_controller_port)
        self._imagePullSecretName = str(image_pull_secret_name).strip()
        #: Whether the last pass found the configured source Secret unreadable.
        #: Damps the ERROR to the pass that first sees it, and re-arms once a
        #: read succeeds or finds it absent so a second outage is reported
        #: again. Set only on `_SourceRead.FAILED`.
        self._pullSecretSourceUnreadable = False
        #: Whether the last pass found the configured source Secret absent (a
        #: 404). Damps the INFO to the pass that first sees it, and re-arms
        #: once a read returns OK or FAILED.
        self._pullSecretSourceAbsent = False
        # Principals already warned about a source Secret that is not there.
        # The warning is once per identity rather than once per pass: every
        # reconcile tick would otherwise re-log it a minute apart forever, and
        # the condition it reports -- a cluster configured for a private
        # registry that has none -- is a deploy-time mistake, not an event.
        self._pullSecretMissingWarned: set[str] = set()
        # SHA-256 of the pull Secret this process last wrote into each
        # identity namespace. It stands in for reading the copy back, which the
        # controller has no grant to do -- see `_async_writePullSecret`. Empty
        # at startup, so the first pass after a restart writes every namespace
        # once and every pass after that writes only what the deploy changed.
        self._pullSecretDigestByNamespace: dict[str, str] = {}
        # Namespaces whose ServiceAccount pull posture this process has read
        # and found correct. See `PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES`.
        self._verifiedPullSecretReferences: set[str] = set()
        self._pullSecretReconcilePasses = 0
        # The image pull connections ConfigMap reader, read once per
        # pull-Secret pass. Its last outcome is held for the composition that
        # uses it.
        self._imagePullConnections = image_pull_connections
        self._lastImagePullConnections: ImagePullConnectionsOutcome | None = None
        # The composer of design §8.3 "The image pull credential". With one,
        # and a Secret name configured, the Secret written into identity
        # namespaces is the composed document; without one (tests, or a
        # cluster that names no Secret) the pass copies the source as before.
        self._pullCredential = pull_credential
        self._clock = clock
        self._gracePeriod = grace_period
        self._pollIntervalSeconds = float(poll_interval_seconds)
        self._sleep = sleep
        # One lock per principal, so admission's post-commit ensure and the
        # retry pass never build the same identity's namespace at the same
        # time. It is a *process* guard and not the correctness argument: two
        # Security Controller processes (a restart overlapping its
        # predecessor, or a future replica) share no lock, which is why
        # `async_markKubernetesObjectsReady` and `async_redrawNamespaceName`
        # are both guarded on the namespace name in the database as well. The
        # lock is what keeps the common case from doing the work twice; the
        # database guards are what keep it correct.
        self._ensureLocks: dict[str, asyncio.Lock] = {}

    # ------------------------------------------------------------- creation

    async def async_ensureObjects(self, *, principal: str) -> None:
        """Make this identity's namespace and its posture exist, then mark it ready.

        Idempotent from any partial state: every create treats a 409 as the
        object already being there, so a pass interrupted after the Namespace
        but before the policies completes on the next run. Any other API error
        propagates, because a 403 or a 500 is not a state this can complete
        through and the caller -- admission, or the retry pass -- must see it.

        "Already there" is **verified**, not assumed. The namespace name is a
        random draw checked for uniqueness against this cluster's database, and
        the database is not the cluster: a namespace left by an earlier life of
        the same cluster, or created by anything else, can sit at that name
        without a row to show for it. Adopting it blindly on the 409 would put
        this identity's operator Pods -- and its projected tokens -- inside a
        namespace whose NetworkPolicies and existing workloads someone else
        wrote. So an existing namespace is read back and its
        `lumesof.dev/service-principal` annotation must name *this* principal.
        If it does not, the row is moved to a freshly drawn name and the pass
        starts over on that name, up to `MAX_NAMESPACE_DRAWS` times; the
        namespace that was refused is left exactly as it was found.

        There is no window in which a Pod launches into an abandoned namespace:
        `kubernetes_objects_ready` is set only after the verified namespace and
        its ServiceAccount exist, and the redraw clears it in the same
        transaction that changes the name, so `ResolveServiceAccount` either
        refuses or answers with the final name.

        Serialized per principal. Admission calls this after its transaction
        commits and the retry pass calls it for every not-ready row, so two
        passes for one identity are ordinary rather than exotic -- and two
        passes each refusing the same stranger-owned name and redrawing
        independently is how the row ends up naming one namespace while a
        posture was built at another. The lock removes that in this process;
        the namespace-guarded store updates below remove it between processes.
        """
        async with self._ensureLockFor(principal):
            await self._async_ensureObjectsLocked(principal=principal)

    def _ensureLockFor(self, principal: str) -> asyncio.Lock:
        lock = self._ensureLocks.get(principal)
        if lock is None:
            lock = asyncio.Lock()
            self._ensureLocks[principal] = lock
        return lock

    async def _async_ensureObjectsLocked(self, *, principal: str) -> None:
        """Build this identity's namespace, or raise.

        The draw budget bounds two different races, and exhausting it is a
        failure in both: a name refused because another principal owns it, and
        a name this pass built that the row moved off before the pass could
        mark it ready. Returning normally out of the second one would tell
        `async_retryPendingObjects` the identity is ready while the row still
        says it is not -- it would count the identity as completed and stop
        reporting it -- so every exit from the loop that has not marked the row
        ready raises.
        """
        record = await self._async_requireIdentity(principal=principal)
        for draw in range(1, MAX_NAMESPACE_DRAWS + 1):
            try:
                await self._async_applyPosture(record=record, principal=principal)
            except _NamespaceOwnedByAnotherPrincipal as conflict:
                logger.warning(
                    "%s: the namespace %s wanted for %s is %s; drawing a new "
                    "name (draw %d of %d)",
                    IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT,
                    conflict.namespace,
                    conflict.expected,
                    conflict.detail,
                    draw,
                    MAX_NAMESPACE_DRAWS,
                )
                if draw == MAX_NAMESPACE_DRAWS:
                    raise IdentityNamespaceConflict(
                        f"every one of the {MAX_NAMESPACE_DRAWS} namespace names "
                        f"drawn for {principal} was already owned by another "
                        f"principal; the identity is not ready"
                    ) from conflict
                record = await self._store.async_redrawNamespaceName(
                    principal=principal,
                    refused_namespace_name=conflict.namespace,
                )
                continue
            builtNamespace = record.namespace_name
            if await self._store.async_markKubernetesObjectsReady(
                principal=principal, namespace_name=builtNamespace
            ):
                logger.info(
                    "the identity namespace %s for %s holds its full posture",
                    builtNamespace,
                    principal,
                )
                return
            # The row moved under this pass, so the namespace just built is
            # nobody's. Delete it -- everything in it was created by this pass
            # a moment ago, and the namespace delete takes its ServiceAccount,
            # RoleBinding and NetworkPolicies with it -- and continue on the
            # name the row now holds.
            await self._async_discardOrphanedNamespace(
                namespace=builtNamespace, principal=principal
            )
            record = await self._async_requireIdentity(principal=principal)
            if record.kubernetes_objects_ready:
                # The pass that moved the row finished first; there is nothing
                # left to build.
                return
            continue
        raise IdentityNamespaceConflict(
            f"the identity row for {principal} moved off the namespace this "
            f"pass built on every one of the {MAX_NAMESPACE_DRAWS} draws it "
            f"was given; the identity is not ready"
        )

    async def _async_discardOrphanedNamespace(
        self, *, namespace: str, principal: str
    ) -> None:
        """Delete a namespace this pass built at a name the row no longer holds.

        Best effort, and deliberately non-fatal: leaving it costs an idle
        namespace, while raising here would fail an ensure whose only problem
        is that another pass got there first. A not-found is the expected
        outcome when the two passes built the same name.
        """
        logger.warning(
            "%s: deleting the identity namespace %s built for %s at a name the "
            "row no longer holds",
            IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT,
            namespace,
            principal,
        )
        self._forgetPullSecretCopy(namespace=namespace)
        try:
            await self._api.async_deleteNamespace(name=namespace)
        except KubernetesApiError as error:
            if not error.isNotFound():
                logger.warning(
                    "could not delete the orphaned identity namespace %s for %s: "
                    "%s",
                    namespace,
                    principal,
                    error,
                )

    async def _async_applyPosture(
        self, *, record: WorkloadIdentityRecord, principal: str
    ) -> None:
        """Create every rendered object for one namespace name, or refuse it.

        Reads the namespace before rendering anything, so a name that is already
        somebody else's costs one GET rather than a namespace's worth of
        half-applied policy.

        The image pull Secret is read from the control namespace *before* the
        posture is rendered and copied into the identity namespace as soon as
        that namespace exists, because the rendered ServiceAccounts name it: the
        renderer is told which pull Secrets a namespace has, and it is only
        honest to name one that is about to be there. The copy therefore lands
        between the Namespace and the ServiceAccounts of the same pass, and a
        pass that fails after the Namespace re-copies on the next one.

        A Secret this pass does not have -- absent (a 404), or unreadable for
        any other reason, a 403 or a 503 -- does not stop the identity being
        created. The posture is rendered without the reference, one WARNING per
        principal says so when the read failed (a 404 is absence and is not
        warned about), and
        the reconcile pass adds the reference once the Secret is readable
        again. Neither case asserts the empty reference set: an account that
        already exists keeps the `imagePullSecrets` it has, because an earlier
        copy of the Secret and its references may still be in the namespace.
        Aborting here instead is what a bare non-404 status used to do, and it
        left a brand-new identity not ready -- which
        `ResolveServiceAccount` reports to Flow Server as "wait" -- because
        RBAC had drifted or an API server was rolling.

        With a composer (design §8.3, "Content and publication") no Secret is
        read here: a namespace created between passes gets the composer's
        last non-empty document, and with none it is created without a
        reference and without a Secret, the empty-document rule. The
        reconcile pass adds both once a document exists. The empty rendered
        set is not asserted over a 409 either: an account that already exists
        keeps its references, as on every pass whose document is empty.
        """
        await self._async_requireOwnedOrAbsent(
            namespace=record.namespace_name,
            principal=principal,
            identity_uuid=record.identity_uuid,
        )
        sourceSecret: Secret | None
        if self._composing():
            assert self._pullCredential is not None
            document = self._pullCredential.lastDocument()
            sourceSecret = None if document is None else document.secret
            referencesUntrusted = document is None
        else:
            sourceSecret, referencesUntrusted = await self._async_readPullSecretSource(
                principal=principal
            )
        manifests = renderIdentityNamespace(
            IdentityNamespaceSpec(
                namespace_name=record.namespace_name,
                control_namespace=self._controlNamespace,
                service_principal=principal,
                service_account_name=record.service_account_name,
                security_controller_port=self._securityControllerPort,
                image_pull_secret_names=(
                    () if sourceSecret is None else (sourceSecret.name,)
                ),
            )
        )
        for manifest in manifests:
            if str(manifest.get("kind", "")) == _KIND_NAMESPACE:
                # A pinned row's namespace is created carrying its
                # incarnation, which is what lets the adoption check refuse
                # it to anyone else -- a successor above all.
                manifest = _withIdentityUuidAnnotation(
                    manifest, identity_uuid=record.identity_uuid
                )
            await self._async_applyManifest(
                namespace=record.namespace_name,
                manifest=manifest,
                imagePullSecretsTrusted=not referencesUntrusted,
            )
            if sourceSecret is not None and str(manifest.get("kind", "")) == (
                _KIND_NAMESPACE
            ):
                # Keyed off the kind rather than off the list position: the
                # renderer owns the order, and a copy written before the
                # namespace exists is a 404 that would fail the whole pass.
                await self._async_writePullSecret(
                    namespace=record.namespace_name, secret=sourceSecret
                )

    def _composing(self) -> bool:
        """Whether the Secret written is the composed document, not a copy."""
        return self._pullCredential is not None and bool(self._imagePullSecretName)

    async def _async_readConfiguredPullSecret(
        self,
    ) -> tuple[Secret | None, _SourceRead, str]:
        """Read the configured pull Secret, and say which of three facts held.

        The API surface splits the outcomes: `async_getSecret` answers `None`
        for a 404 -- there is no such Secret -- and **raises**
        `KubernetesApiError` for every other status and
        `KubernetesApiTimeoutError` when the call did not complete. A 403
        because the control-namespace Role has not been applied yet or RBAC
        has drifted, a 429, a 503 from an API server that is rolling: all of
        those left this method by raising, past callers that handled only the
        404.

        The three facts this returns are not the same to the callers:

        - `OK`: the Secret was read.
        - `ABSENT`: a 404. The control namespace holds no Secret of that name.
          The design treats that as absence, not as a fault (§8.3, "Bootstrap
          and availability"): every cluster is rendered with the flag, and a
          cluster that pulls only from public registries never has the Secret.
        - `FAILED`: any other status, a timeout, or any other exception from
          the read (a transport failure, say). This pass cannot tell
          whether the Secret exists. It must be survivable, because the work
          that does not depend on the Secret is the work that keeps operator
          Pods from carrying an ambient Kubernetes API token. Turning it into
          "there is no Secret" would be worse than raising, though: the
          rendered posture for a cluster with no Secret names no references,
          and asserting it would strip a good `imagePullSecrets` off every
          ServiceAccount on one bad read. So the callers suppress the
          reference half of their work rather than inverting it.

        Returns `(secret, OK, "")`, `(None, ABSENT, "")`, or
        `(None, FAILED, reason)`, where `reason` is a phrase naming what went
        wrong and, for an error status, the status the API server gave.
        """
        try:
            secret = await self._api.async_getSecret(
                namespace=self._controlNamespace, name=self._imagePullSecretName
            )
        except asyncio.CancelledError:
            raise
        except KubernetesApiConnectionError:
            # No HTTP answer: the API server answered nothing to quote.
            return (
                None,
                _SourceRead.FAILED,
                "the connection to the API server failed",
            )
        except KubernetesApiError as error:
            return (
                None,
                _SourceRead.FAILED,
                f"the API server answered status={error.status}",
            )
        except KubernetesApiTimeoutError as error:
            # A timeout carries no status: the call may not have reached the
            # API server at all. It is the same fact to every caller here --
            # this pass cannot read the Secret -- and it used to escape this
            # method entirely, past handlers that named only the status class.
            return (
                None,
                _SourceRead.FAILED,
                f"the read timed out after {error.timeoutSeconds}s",
            )
        except Exception as error:
            # Anything else out of the `get` is the same fact: this pass
            # cannot read the Secret. Named by type; the message may carry
            # bytes.
            return (
                None,
                _SourceRead.FAILED,
                f"the read failed ({type(error).__name__})",
            )
        if secret is None:
            return None, _SourceRead.ABSENT, ""
        return secret, _SourceRead.OK, ""

    async def _async_readPullSecretSource(
        self, *, principal: str
    ) -> tuple[Secret | None, bool]:
        """The deploy's pull Secret, and whether the rendered references are untrusted.

        `None` when no pull Secret name is configured (an empty
        `--image-pull-secret-name`, which no deploy renders), in which case no
        Secret verb is called.

        `None` too when the configured Secret **is absent** -- a 404: the
        control namespace holds no Secret of that name. Every cluster is
        rendered with the Secret's name and the `secrets` grant, and a
        public-registry cluster's deploy writes no such Secret, so there the
        read is a 404. A 404 is absence (design §8.3, "Bootstrap and
        availability"), not a failure, so no warning is logged; the second
        element is still `True` (see below).

        `None` too whenever the configured Secret **cannot be read** for any
        reason but absence -- the API server refused the read with a 403, a
        429, a 5xx, or the read timed out. That is one decision here: create
        the identity without the Secret, warn once per principal, and let the
        next pass fix the reference if the Secret becomes readable. Failing
        admission instead would cost every job on the cluster its capability
        token for a condition no retry of *this* call can fix, and a bare raise
        -- which is what every non-404 status used to do -- aborted the whole
        admission and with it the readiness of a new identity, over an RBAC
        drift or one unhappy API server.

        The second element says the rendered reference set is **not**
        authoritative. It is `False` only when this cluster names no Secret or
        the named one was read, in which case the rendered set is the truth and
        may be asserted. It is `True` for a configured Secret that is absent or
        unreadable, because an earlier copy and the references naming it may
        still be in the namespace, and asserting the empty set over a 409 would
        strip them.
        """
        if not self._imagePullSecretName:
            return None, False
        secret, outcome, unreadable = await self._async_readConfiguredPullSecret()
        if outcome is _SourceRead.OK:
            return secret, False
        if outcome is _SourceRead.ABSENT:
            return None, True
        if principal not in self._pullSecretMissingWarned:
            self._pullSecretMissingWarned.add(principal)
            logger.warning(
                "%s: the image pull Secret %s could not be read in the control "
                "namespace %s (%s); the identity namespace for %s is created "
                "without it, and its operator Pods will fail to pull from a "
                "private registry",
                IDENTITY_PULL_SECRET_MISSING_EVENT,
                self._imagePullSecretName,
                self._controlNamespace,
                unreadable,
                principal,
            )
        return None, True

    async def _async_writePullSecret(self, *, namespace: str, secret: Secret) -> bool:
        """Make the identity namespace's pull Secret match `secret`, byte for byte.

        `secret` is the composed document when a composer is configured, and
        the source Secret otherwise. Written only when it is not already known
        to match. The document changes on every rotation, so a create-once
        write would keep serving a credential the registry has stopped
        accepting; and an unconditional write would rewrite every identity
        namespace on the cluster once a minute forever.

        **The copy is not read back**, and that is an RBAC decision rather than
        an optimization. The Security Controller holds `get` on `secrets` only
        through a namespaced Role in the *control* namespace: cluster-wide
        `get secrets/<name>` together with the unrestricted `create secrets`
        this copy needs would let a compromised controller plant a
        `kubernetes.io/service-account-token` Secret at that name in any
        namespace and read back the token the token controller populates it
        with. So there is no read of a Secret outside the control namespace,
        and "does the copy already match?" is answered from a digest of the
        source this process last wrote to that namespace.

        The consequence, stated so nobody has to rediscover it: a copy edited
        out from under this process is not noticed until the process restarts,
        when the watermark is empty and every namespace is written once. An
        identity namespace is created and owned by this controller and its Pods
        hold no Kubernetes API token, so the only writer that could do that is
        a cluster administrator.

        The watermark is a SHA-256 over the type and the encoded data, never
        the values themselves: the data *is* the registry credential, and it is
        not logged and not kept in memory beyond the pass that writes it.

        Returns whether it wrote, which is what `async_reconcilePullSecrets`
        counts and what lets a test say "this pass changed nothing" rather than
        only "the copies agree".
        """
        digest = secretDigest(secret)
        if self._pullSecretDigestByNamespace.get(namespace) == digest:
            return False
        await self._api.async_createOrReplaceSecret(
            namespace=namespace,
            # The given Secret's own `type`: the source's on the copy path, and
            # `kubernetes.io/dockerconfigjson` for a composed document. A
            # Secret's `type` is immutable on a real API server, so a replace
            # that named a different one is rejected with a 422.
            secret=Secret(name=secret.name, type=secret.type, data=dict(secret.data)),
        )
        self._pullSecretDigestByNamespace[namespace] = digest
        # The source moved, so the accounts have to be looked at again: a
        # rotation that renames the Secret leaves every account naming the old
        # name, and this is the only thing that would notice.
        self._verifiedPullSecretReferences.discard(namespace)
        logger.info(
            "wrote the image pull Secret %s into %s",
            secret.name,
            namespace,
        )
        return True

    def _forgetPullSecretCopy(self, *, namespace: str) -> None:
        """Drop what this process believes it wrote to `namespace`.

        Called wherever a namespace of that name stops existing or starts
        existing empty: both deletes and a Namespace create that really created
        one. The watermark is a statement about a *live* copy, and a name
        outlives the namespace that held it -- `_async_removeOne` deletes a
        namespace and the re-admission path rebuilds one under the same row and
        therefore the same name. Keeping a stale digest there makes the copy
        step decide the Secret is already in place and skip it, leaving a
        namespace whose operator Pods cannot pull.
        """
        self._pullSecretDigestByNamespace.pop(namespace, None)
        # The ServiceAccount verification goes with it, and for the same
        # reason: a namespace rebuilt under the same name has brand-new
        # accounts, and remembering that the old ones were correct would skip
        # the read that repairs the new `default`.
        self._verifiedPullSecretReferences.discard(namespace)

    async def _async_requireOwnedOrAbsent(
        self, *, namespace: str, principal: str, identity_uuid: uuid.UUID | None
    ) -> None:
        """Pass if this namespace is absent, or this incarnation's to adopt.

        A namespace with no `lumesof.dev/service-principal` annotation at all is
        refused exactly like one carrying a different principal: the renderer
        puts that annotation on every namespace this component creates, so its
        absence means the object came from somewhere else.

        The principal matching is not enough when the namespace names an
        incarnation (design §8.3, *Incarnation pinning*): a namespace carrying
        `IDENTITY_UUID_ANNOTATION_KEY` is adopted only by a row pinned to that
        UUID, and never by `identity_uuid=None`, an unpinned row. One carrying
        no incarnation and this principal is adopted, as before pinning.
        """
        existing = await self._api.async_getNamespace(name=namespace)
        if existing is None:
            return
        observed = str(existing.annotations.get(SERVICE_PRINCIPAL_ANNOTATION_KEY, ""))
        if observed != principal:
            raise _NamespaceOwnedByAnotherPrincipal(
                namespace=namespace, expected=principal, observed=observed
            )
        observedIncarnation = existing.annotations.get(IDENTITY_UUID_ANNOTATION_KEY)
        if observedIncarnation is None:
            return
        if identity_uuid is None or _parsedUuid(observedIncarnation) != identity_uuid:
            raise _NamespacePinnedToAnotherIncarnation(
                namespace=namespace,
                principal=principal,
                observed_identity_uuid=str(observedIncarnation),
                identity_uuid=identity_uuid,
            )

    async def async_retryPendingObjects(self) -> int:
        """Finish every identity whose objects admission could not create.

        Returns the number of identities that are ready as a result. One
        identity failing does not stop the pass: the failures are independent,
        and an identity blocked by a policy webhook must not hold up the
        namespace another job is waiting on.
        """
        completed = 0
        for record in (
            await self._store.async_listIdentitiesWithPendingKubernetesObjects()
        ):
            try:
                await self.async_ensureObjects(principal=record.principal)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning(
                    "could not create the Kubernetes objects for %s in namespace %s; "
                    "will retry: %s",
                    record.principal,
                    record.namespace_name,
                    error,
                )
                continue
            completed += 1
        return completed

    # ------------------------------------------------------------- removal

    async def async_removeIdleIdentities(self) -> list[str]:
        """Remove every identity nothing has referenced for the grace period.

        Returns the principals whose namespace and row are gone. The idle check
        and the two orderings it depends on are in the module docstring; the
        short version is that the namespace goes before the row, the readiness
        flag goes before the namespace, and a re-admission that lands in between
        wins.
        """
        cutoff = self._clock() - self._gracePeriod
        removed: list[str] = []
        for record in await self._store.async_listIdentitiesUnreferencedSince(
            before=cutoff
        ):
            if await self._async_removeOne(record=record):
                removed.append(record.principal)
        return removed

    async def _async_holdsPreservedResources(
        self, *, namespace: str, principal: str
    ) -> bool:
        """Whether `namespace` still holds a Deployment or a Pod, logged if so.

        The operator design preserves a failed operator's resources for
        debugging until an explicit cleanup, so a namespace holding any is
        kept. Both removals ask this: the idle identity's and the released
        namespace's.
        """
        deployments = await self._api.async_listDeployments(namespace=namespace)
        # Every Pod in the namespace, not a selected subset: a Pod left behind
        # by a deleted Deployment, or one an operator created outside the
        # executor's labels, is still a preserved resource.
        pods = await self._api.async_listPods(namespace=namespace, labelSelector="")
        if not deployments and not pods:
            return False
        logger.info(
            "%s: keeping the identity namespace %s for %s; it still holds "
            "%d Deployment(s) and %d Pod(s)",
            IDENTITY_REMOVAL_DEFERRED_EVENT,
            namespace,
            principal,
            len(deployments),
            len(pods),
        )
        return True

    async def _async_removeOne(self, *, record: WorkloadIdentityRecord) -> bool:
        """Remove one idle identity, or say why it was left alone."""
        principal = record.principal
        namespace = record.namespace_name
        if await self._async_holdsPreservedResources(
            namespace=namespace, principal=principal
        ):
            return False

        # Before the delete, never after. See the module docstring.
        await self._store.async_markKubernetesObjectsNotReady(principal=principal)
        self._forgetPullSecretCopy(namespace=namespace)
        try:
            await self._api.async_deleteNamespace(name=namespace)
        except KubernetesApiError as error:
            if not error.isNotFound():
                logger.warning(
                    "could not delete the identity namespace %s for %s; will retry: "
                    "%s",
                    namespace,
                    principal,
                    error,
                )
                return False
            # Already gone: the removal that created this state is complete as
            # far as Kubernetes is concerned, and the row still has to go.

        try:
            await self._store.async_deleteIdentity(principal=principal)
        except IdentityStillReferenced:
            # A job was admitted for this identity between the idle check and
            # here. Its key is untouched and its row survives with the objects
            # marked not ready, so the next retry pass recreates the namespace.
            logger.info(
                "%s was re-admitted while its namespace was being removed; keeping "
                "its identity and recreating the namespace",
                principal,
            )
            return False
        except IdentityMissing:
            # Another pass removed it. Nothing left to do and nothing wrong.
            logger.info("the identity for %s was already removed", principal)
            return False
        logger.info(
            "removed the idle identity %s and its namespace %s", principal, namespace
        )
        return True

    async def async_drainReleasedNamespaces(self) -> list[str]:
        """Delete every released namespace that holds nothing, then forget it.

        Design §8.3, *Incarnation pinning*, Release: the transaction that
        released an ended identity recorded its namespace in
        `tab_released_identity_namespaces`, and this is what deletes it --
        with its ServiceAccount, which invalidates every token projected from
        it. A namespace still holding a Deployment or a Pod is kept, and so is
        its record, under the same debug-preservation rule as idle removal; a
        not-found counts as deleted. The record goes only once the namespace
        has, so a failed delete is retried on the next pass.

        No row names a recorded namespace -- it was released with the row
        that named it, and no draw takes a recorded name -- so nothing here
        touches a namespace a live identity runs in. Returns the namespaces
        whose records were forgotten.
        """
        drained: list[str] = []
        for released in await self._store.async_listReleasedNamespaces():
            namespace = released.namespace_name
            if await self._async_holdsPreservedResources(
                namespace=namespace, principal=released.principal
            ):
                continue
            self._forgetPullSecretCopy(namespace=namespace)
            try:
                await self._api.async_deleteNamespace(name=namespace)
            except KubernetesApiError as error:
                if not error.isNotFound():
                    logger.warning(
                        "could not delete the released identity namespace %s of "
                        "%s; will retry: %s",
                        namespace,
                        released.principal,
                        error,
                    )
                    continue
            await self._store.async_deleteReleasedNamespace(namespace)
            logger.info(
                "removed the released identity namespace %s of %s (incarnation %s)",
                namespace,
                released.principal,
                released.identity_uuid,
            )
            drained.append(namespace)
        return drained

    # --------------------------------------------------------------- the loop

    async def async_runForever(self) -> None:
        """Retry pending objects, reconcile, release and remove, sleep, repeat.

        Never returns on its own and never raises past a single pass: every
        part of it absorbs its own failures, because the pass that fails this
        minute is the pass that has to succeed next minute.
        """
        while True:
            await self.async_runOnce()
            await self._sleep(self._pollIntervalSeconds)

    async def async_runOnce(self) -> None:
        """One pass of the loop, exposed so a test drives it without a clock race.

        In order: pending objects, pull Secrets, the release of ended
        identities, the drain of the namespaces they released, and idle
        removal. Each part fails alone.
        """
        try:
            await self.async_retryPendingObjects()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning("the pending-object pass failed; will retry: %s", error)
        try:
            await self.async_reconcilePullSecrets()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning(
                "the image pull Secret pass failed; will retry: %s", error
            )
        try:
            # Ended identities at zero references are released with no grace
            # period, and their namespaces recorded for the drain below.
            await self._store.async_releaseEndedIdentities()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning(
                "the ended identity release pass failed; will retry: %s", error
            )
        try:
            await self.async_drainReleasedNamespaces()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning(
                "the released namespace removal pass failed; will retry: %s", error
            )
        try:
            await self.async_removeIdleIdentities()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning("the identity removal pass failed; will retry: %s", error)

    async def async_reconcilePullSecrets(self) -> int:
        """Bring every identity namespace's pull Secret copy up to the source.

        This is the step that makes the copy a *reconciled* object rather than
        a create-once one, and without it rotation never reaches a ready
        identity: `async_ensureObjects` -- the only other place the copy is
        written -- is called at admission and by the pending-object pass, and
        neither ever runs again for an identity whose objects are ready. The
        deploy rewrites `gar-pull` on every run, so after the next deploy every
        existing identity namespace holds a credential the registry has stopped
        accepting, and every operator Pod launched into one fails at image
        pull. Nothing about that is visible until a job runs.

        Only identities whose Kubernetes objects are **ready** are reconciled.
        A not-ready row's `namespace_name` is a name this controller has not
        established ownership of -- the draw loop refuses a name another
        principal owns and the row keeps naming it -- and no Pod is ever
        launched into it, because `ResolveServiceAccount` refuses a not-ready
        identity. The pass that makes such a row ready writes the copy itself.

        The source is read **once** per pass and compared against each copy;
        only a copy whose type or data differs is written. An unconditional
        write would rewrite every identity namespace on the cluster once a
        minute forever, which is a lot of API traffic and a lot of resource
        versions for an object that changes at deploy time.

        The *reference and automount* half of the pass runs on every cluster,
        including one that names no pull Secret at all, and including one whose
        configured Secret cannot be read this pass -- for **any** reason: not
        there at all, or an API server that refused the read with a 403, a 429
        or a 5xx. In all of those it reconciles the automount flag alone and
        leaves references untouched. Only the Secret
        read and the copy are behind `--image-pull-secret-name`. Returning early when no
        Secret is named used to skip both halves, which meant a public-registry
        cluster never re-verified anything: `default`'s `automountService
        AccountToken: false` is the posture that keeps an operator Pod from
        picking up the namespace's default token, and an edit that flipped it
        back stayed flipped for the life of the identity, because
        `async_ensureObjects` is never called again for a ready one. With no
        Secret named the rendered posture simply carries no pull-secret names,
        so the reconcile below asserts exactly the posture the renderer
        produces for that cluster.

        The image pull connections ConfigMap, when a reader is configured,
        is read once per pass beside the source Secret (design §8.3, "Read and
        validation"), and its outcome is held on the manager.

        With a composer, the Secret written is not the source but the document
        it composes from the accepted connections and the source read (design
        §8.3, "The image pull credential"): the same bytes into every ready
        identity namespace, whose accounts name it. A pass whose document is
        empty writes nothing and changes no reference.

        Returns the number of Secrets written. Never raises for one namespace:
        an identity whose namespace is mid-deletion must not stop the rest.
        """
        self._pullSecretReconcilePasses += 1
        sweeping = (
            self._pullSecretReconcilePasses
            % PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
            == 0
        )
        if sweeping:
            # A full re-verify. See the constant: this is the bounded repair
            # for a ServiceAccount edited out from under the controller, which
            # the in-memory set would otherwise hide until the next restart.
            self._verifiedPullSecretReferences.clear()
        source: Secret | None = None
        outcome: _SourceRead | None = None
        if self._imagePullSecretName:
            # Every way the read can fail arrives here, not just the 404. The
            # bare `async_getSecret` this used to be raised on any other status
            # -- 403 from RBAC drift, 429, 5xx -- and that raise left this
            # method before the per-identity loop, so one refused read aborted
            # the automount repair for every identity on the cluster and
            # reported it as a single generic warning from the loop above.
            source, outcome, unreadable = (
                await self._async_readConfiguredPullSecret()
            )
            # Re-armed by any read that is not a 404, so a second absence after
            # a Secret came and went is reported again.
            wasAbsent = self._pullSecretSourceAbsent
            self._pullSecretSourceAbsent = outcome is _SourceRead.ABSENT
            if outcome is _SourceRead.ABSENT:
                # A 404 is absence, not a fault (design §8.3, "Bootstrap and
                # availability"): every cluster is rendered with the flag, and
                # one that pulls only from public registries never has the
                # Secret. Logged once per transition into absence, at INFO.
                self._pullSecretSourceUnreadable = False
                if not wasAbsent and self._composing():
                    logger.info(
                        "no image pull Secret named %s in %s; the composed "
                        "document carries no copied entries",
                        self._imagePullSecretName,
                        self._controlNamespace,
                    )
                elif not wasAbsent:
                    logger.info(
                        "no image pull Secret named %s in %s; identity "
                        "namespaces keep the pull credential they hold and no "
                        "reference is changed",
                        self._imagePullSecretName,
                        self._controlNamespace,
                    )
            elif outcome is _SourceRead.FAILED:
                # Reported once, at ERROR, on the pass that first cannot read
                # it: a cluster whose configured Secret cannot be read for a
                # reason other than absence is a deploy-time mistake worth
                # waking someone for, and one ERROR a minute for the life of
                # the cluster is how it gets buried instead. The reason is on
                # the line because "timed out" and "the API server said 403"
                # need different people to fix them.
                if not self._pullSecretSourceUnreadable and self._composing():
                    self._pullSecretSourceUnreadable = True
                    logger.error(
                        "%s: the image pull Secret %s could not be read in %s "
                        "(%s); the composed document uses the copied entries of "
                        "the last read, and with none held since restart "
                        "nothing is written. The automount posture is still "
                        "being reconciled",
                        PULL_SECRET_SOURCE_UNREADABLE_EVENT,
                        self._imagePullSecretName,
                        self._controlNamespace,
                        unreadable,
                    )
                elif not self._pullSecretSourceUnreadable:
                    self._pullSecretSourceUnreadable = True
                    logger.error(
                        "the image pull Secret %s could not be read in %s (%s); "
                        "operator Pods in identity namespaces will not be able "
                        "to pull from a private registry until it can. The "
                        "automount posture is still being reconciled",
                        self._imagePullSecretName,
                        self._controlNamespace,
                        unreadable,
                    )
                else:
                    logger.debug(
                        "the image pull Secret %s could not be read in %s (%s); "
                        "nothing to copy",
                        self._imagePullSecretName,
                        self._controlNamespace,
                        unreadable,
                    )
                # The pass continues, with the *reference* half suppressed and
                # the automount half still running. Those two are separate
                # facts. A configured name whose Secret cannot be read is not
                # the same fact as "this cluster names no Secret", so
                # reconciling references against an empty rendered set would
                # *strip* a good reference off every ServiceAccount on one
                # unlucky read -- which is why references are left exactly as
                # they are below. `automountServiceAccountToken: false` has
                # nothing to do with the registry: it is the posture that keeps
                # an operator Pod from picking up the namespace's default API
                # token, and returning early here meant one unreadable Secret
                # silently disabled that repair for the life of the cluster.
            else:
                self._pullSecretSourceUnreadable = False
        if self._imagePullConnections is not None:
            # Never raises for a failed read of any kind; see the reader.
            self._lastImagePullConnections = (
                await self._imagePullConnections.async_read()
            )
        composing = self._composing()
        document: ComposedDocument | None = None
        if composing:
            assert self._pullCredential is not None
            connections = self._lastImagePullConnections
            document = await self._pullCredential.async_compose(
                # `accepted` already excludes a mapping the LORe key shadows.
                mappings=() if connections is None else connections.accepted,
                source=source,
                source_read_ok=outcome is not _SourceRead.FAILED,
                # A rejected or unreadable ConfigMap with no set observed since
                # restart says nothing about the attachments; design §8.3
                # "Read and validation" writes nothing then. An observed
                # absence is a known set (no attachments), so a later failed
                # read after one still composes. No reader configured: known.
                connections_known=(connections is None or connections.known),
            )
        written = 0
        for record in await self._store.async_listIdentities():
            if not record.kubernetes_objects_ready:
                # A row whose objects are not ready names a namespace this
                # controller has not established ownership of: after
                # `MAX_NAMESPACE_DRAWS` refusals the name it holds may be a
                # stranger's, and writing `gar-pull` and patching a
                # ServiceAccount there would be this pass editing another
                # tenant's namespace once a minute for the life of the cluster.
                # Skipping costs nothing: `ResolveServiceAccount` refuses a
                # not-ready identity, so no Pod is launched into that namespace
                # -- and the pass that does make it ready writes the copy
                # itself, on the name it has just verified.
                continue
            try:
                if composing:
                    if document is not None and await self._async_writePullSecret(
                        namespace=record.namespace_name, secret=document.secret
                    ):
                        written += 1
                    if record.namespace_name in self._verifiedPullSecretReferences:
                        continue
                    # A non-empty document is written and named on both
                    # accounts. An empty one (or the residual) writes nothing
                    # and changes no reference, leaving an earlier Secret and
                    # its references in place (design §8.3, "Bootstrap and
                    # availability"); that is its whole answer, so the
                    # namespace is verified either way, as on an absent
                    # source. A later non-empty document is a new digest for
                    # this namespace, and its write drops the entry.
                    await self._async_reconcileIdentityPullSecretReferences(
                        record=record,
                        source=None if document is None else document.secret,
                        automount_only=document is None,
                    )
                    self._verifiedPullSecretReferences.add(record.namespace_name)
                    continue
                if source is not None and await self._async_writePullSecret(
                    namespace=record.namespace_name, secret=source
                ):
                    written += 1
                if record.namespace_name in self._verifiedPullSecretReferences:
                    # Already read this process, the source has not moved since,
                    # and the namespace has not been rebuilt -- both of which
                    # drop the entry. Reading again would be two
                    # `get serviceaccounts` per ready identity per minute
                    # forever to confirm nothing changed. Three cases put an
                    # entry here or not:
                    # - source read (or no Secret configured): the references
                    #   were reconciled, so they are verified.
                    # - source absent (a 404): the automount posture was
                    #   reconciled and the references were deliberately left
                    #   as they are, which is the whole of what an absent
                    #   source asks for; nothing changes until the Secret
                    #   appears, and its first copy drops the entry. The
                    #   tenth-pass sweep re-verifies.
                    # - source unreadable (any other failure): never an entry,
                    #   so a namespace whose references were left alone during
                    #   an outage is repaired on the next pass that can read
                    #   the source rather than waiting for the sweep.
                    continue
                # Automount-only whenever a configured Secret is not in hand:
                # absent, because with nothing to name the references are left
                # as they are (design §8.3, "Bootstrap and availability"), and
                # unreadable, because asserting the empty set would strip a
                # good reference on one bad read. With no Secret configured
                # the empty rendered set is the truth and is asserted.
                automountOnly = bool(self._imagePullSecretName) and source is None
                await self._async_reconcileIdentityPullSecretReferences(
                    record=record,
                    source=source,
                    automount_only=automountOnly,
                )
                if not automountOnly or outcome is _SourceRead.ABSENT:
                    # A pass that reconciled the references has verified them,
                    # and so has an absent-source pass: leaving them as they
                    # are is its whole answer. An unreadable-source pass has
                    # said nothing about them.
                    self._verifiedPullSecretReferences.add(record.namespace_name)
            except asyncio.CancelledError:
                raise
            except KubernetesApiError as error:
                if error.isNotFound():
                    logger.warning(
                        "identity namespace %s for %s is missing; marking not "
                        "ready so the retry pass rebuilds it: %s",
                        record.namespace_name,
                        record.principal,
                        error,
                    )
                    try:
                        await self._store.async_markKubernetesObjectsNotReady(
                            principal=record.principal
                        )
                    except Exception as mark_error:
                        logger.warning(
                            "could not mark identity %s not ready after missing "
                            "namespace: %s",
                            record.principal,
                            mark_error,
                        )
                else:
                    logger.warning(
                        "could not reconcile the image pull Secret in the identity "
                        "namespace %s for %s; will retry: %s",
                        record.namespace_name,
                        record.principal,
                        error,
                    )
            except Exception as error:
                logger.warning(
                    "could not reconcile the image pull Secret in the identity "
                    "namespace %s for %s; will retry: %s",
                    record.namespace_name,
                    record.principal,
                    error,
                )
        return written

    async def _async_reconcileIdentityPullSecretReferences(
        self,
        *,
        record: WorkloadIdentityRecord,
        source: Secret | None,
        automount_only: bool = False,
    ) -> None:
        """Make this identity's ServiceAccounts name the pull Secret.

        The copy existing is half the job; an account that does not reference
        it pulls anonymously anyway. An identity created while the cluster had
        no `gar-pull` has accounts naming nothing, and it is marked ready, so
        `async_ensureObjects` -- where the 409 repair lives -- is never called
        for it again. This pass is the only thing that reaches it.

        Which accounts, and what they should name, comes from the renderer
        rather than from a list here: `renderIdentityNamespace` is what decides
        that both the identity account and the namespace's `default` carry the
        reference, and a second copy of that decision in this module is how the
        two come to disagree.
        """
        manifests = renderIdentityNamespace(
            IdentityNamespaceSpec(
                namespace_name=record.namespace_name,
                control_namespace=self._controlNamespace,
                service_principal=record.principal,
                service_account_name=record.service_account_name,
                security_controller_port=self._securityControllerPort,
                # `()` on a cluster that names no Secret, which is the posture
                # the renderer produces there -- automount off, no pull-secret
                # names -- and is exactly what must be re-asserted.
                image_pull_secret_names=(
                    () if source is None else (source.name,)
                ),
            )
        )
        for manifest in manifests:
            if str(manifest.get("kind", "")) != _KIND_SERVICE_ACCOUNT:
                continue
            await self._async_reconcileServiceAccountPullPosture(
                namespace=record.namespace_name,
                name=str(_mapping(manifest.get("metadata")).get("name", "")),
                # `None` means "leave whatever references are there". The
                # rendered set is only an authority on references when the
                # source Secret was actually read; see the caller.
                rendered=(
                    None if automount_only else _imagePullSecretNames(manifest)
                ),
                renderedAutomount=bool(
                    manifest.get("automountServiceAccountToken", False)
                ),
            )

    # ----------------------------------------------------------------- private

    async def _async_requireIdentity(self, *, principal: str) -> WorkloadIdentityRecord:
        record = await self._store.async_loadIdentity(principal=principal)
        if record is None:
            raise IdentityMissing(f"no workload identity is held for {principal}")
        return record

    async def _async_applyManifest(
        self,
        *,
        namespace: str,
        manifest: Mapping[str, Any],
        imagePullSecretsTrusted: bool,
    ) -> None:
        """Create one rendered object, treating "already exists" as success.

        `imagePullSecretsTrusted=False` says the rendered `imagePullSecrets`
        are not an authority this pass: an ensure whose configured source
        Secret could not be read or is absent must not assert an empty
        reference set on an account that already exists.

        With one exception, and it is the reason this method takes the principal
        the hard way. A 409 on the *Namespace* is not proof the object is this
        identity's: another writer can have created a namespace at the same name
        between the ownership read and this call. So that one 409 is resolved by
        reading the namespace back and checking its annotation again, which is
        the same check `_async_requireOwnedOrAbsent` makes and raises the same
        refusal. Every other kind is namespaced *inside* a namespace whose
        ownership has already been established, so a 409 there really is an
        earlier pass of this same code.
        """
        kind = str(manifest.get("kind", ""))
        metadata = _mapping(manifest.get("metadata"))
        name = str(metadata.get("name", ""))
        annotations = _stringMapping(metadata.get("annotations"))
        principal = str(annotations.get(SERVICE_PRINCIPAL_ANNOTATION_KEY, ""))
        # The incarnation this pass is creating the namespace for, which
        # `_async_applyPosture` wrote onto the manifest; absent for an
        # unpinned row.
        renderedIncarnation = annotations.get(IDENTITY_UUID_ANNOTATION_KEY)
        try:
            if kind == _KIND_NAMESPACE:
                await self._api.async_createNamespace(
                    spec=NamespaceSpec(
                        name=name,
                        labels=_stringMapping(metadata.get("labels")),
                        annotations=_stringMapping(metadata.get("annotations")),
                    )
                )
                # Created, not adopted: this namespace holds nothing, so
                # whatever this process last wrote to a namespace of that name
                # says nothing about it. Left in place, the pull-Secret
                # watermark would match the source and the copy step would skip
                # -- and the new namespace would never get a pull Secret at
                # all. A name is reused whenever a namespace is deleted and
                # rebuilt under the same row, which is what the re-admission
                # path of `_async_removeOne` does.
                self._forgetPullSecretCopy(namespace=name)
            elif kind == _KIND_SERVICE_ACCOUNT:
                await self._api.async_createServiceAccount(
                    namespace=namespace,
                    spec=ServiceAccountSpec(
                        name=name,
                        automount_service_account_token=bool(
                            manifest.get("automountServiceAccountToken", False)
                        ),
                        # Read off the manifest, never re-derived from the flag:
                        # the renderer decides which pull Secrets an account
                        # names, and computing it a second time here is how the
                        # account would come to name a Secret the namespace does
                        # not hold.
                        image_pull_secret_names=_imagePullSecretNames(manifest),
                    ),
                )
            elif kind == _KIND_ROLE_BINDING:
                await self._api.async_createRoleBinding(
                    namespace=namespace, spec=_roleBindingSpec(manifest)
                )
            elif kind == _KIND_NETWORK_POLICY:
                await self._api.async_createNetworkPolicy(
                    namespace=namespace, manifest=dict(manifest)
                )
            else:
                raise UnsupportedIdentityManifestError(
                    f"the identity namespace renderer emitted a {kind!r} named "
                    f"{name!r}, which the Security Controller has no Kubernetes API "
                    f"call for; it cannot be applied and must not be skipped"
                )
        except KubernetesApiError as error:
            if error.isConflict():
                if kind == _KIND_NAMESPACE:
                    # Raced, not idempotent. Re-read and re-check rather than
                    # adopt: see the docstring.
                    await self._async_requireOwnedOrAbsent(
                        namespace=name,
                        principal=principal,
                        identity_uuid=(
                            None
                            if renderedIncarnation is None
                            else _parsedUuid(renderedIncarnation)
                        ),
                    )
                elif kind == _KIND_SERVICE_ACCOUNT:
                    await self._async_reconcileServiceAccountPullPosture(
                        namespace=namespace,
                        name=name,
                        rendered=(
                            _imagePullSecretNames(manifest)
                            if imagePullSecretsTrusted
                            else None
                        ),
                        renderedAutomount=bool(
                            manifest.get("automountServiceAccountToken", False)
                        ),
                    )
                logger.info(
                    "the %s %s in namespace %s already exists", kind, name, namespace
                )
                return
            raise

    async def _async_reconcileServiceAccountPullPosture(
        self,
        *,
        namespace: str,
        name: str,
        rendered: tuple[str, ...] | None,
        renderedAutomount: bool,
    ) -> None:
        """Repair an account whose pull posture no longer matches the render.

        `rendered=None` reconciles the automount flag alone and leaves
        `imagePullSecrets` exactly as it is, for the one caller that knows the
        rendered reference set is not trustworthy: a pass whose configured
        source Secret could not be read this time, or (on the admission path)
        was absent. Asserting an empty set there
        would strip a good reference off every account on one bad read.

        A 409 on a ServiceAccount used to mean "done". It does not, for two
        fields.

        `imagePullSecrets`: the account that already exists may have been
        created when this cluster had no image pull Secret, in which case it
        names none and every operator Pod launched under it sits in
        `ImagePullBackOff` against a private registry. Nothing else would ever
        revisit it -- `async_ensureObjects` is not called again for a ready
        identity, and the account is not recreated.

        `automountServiceAccountToken`: on a real cluster the 409 on the
        namespace's `default` account is not a race with an earlier pass of
        this code, it is the *normal* case. Kubernetes' ServiceAccount
        controller creates `default` as soon as the namespace exists, before
        this controller's create runs, and the account it creates leaves the
        flag unset -- which the API server reads as `true`. So without this
        field the rendered `automountServiceAccountToken: false` was never once
        applied to `default` on a real cluster, and every operator Pod that did
        not opt out carried an ambient Kubernetes API token. The design's "Pods
        hold no API token" justification for copying the pull Secret depends on
        this being repaired.

        Read back and patched only when the account differs in **either**
        field, so the ordinary case costs one GET and no write. A predicate over
        `imagePullSecrets` alone would have skipped every `default` account that
        already named the right Secret and still automounted. Patched rather
        than replaced: the token controller maintains a `secrets` list on this
        object that a replace built from a rendered spec would drop.
        """
        existing = await self._api.async_getServiceAccount(
            namespace=namespace, name=name
        )
        if existing is None:
            # Deleted between the failed create and this read. The next pass
            # creates it; treating this as an error would fail an ensure over a
            # state that has already resolved itself.
            return
        desiredReferences = (
            tuple(existing.image_pull_secret_names)
            if rendered is None
            else tuple(rendered)
        )
        if (
            tuple(existing.image_pull_secret_names) == desiredReferences
            and bool(existing.automount_service_account_token)
            == bool(renderedAutomount)
        ):
            return
        await self._api.async_setServiceAccountPullPosture(
            namespace=namespace,
            name=name,
            image_pull_secret_names=desiredReferences,
            automount_service_account_token=bool(renderedAutomount),
        )
        logger.info(
            "updated the pull posture of the ServiceAccount %s in %s: "
            "imagePullSecrets %s -> %s, automountServiceAccountToken %s -> %s",
            name,
            namespace,
            list(existing.image_pull_secret_names),
            list(desiredReferences),
            bool(existing.automount_service_account_token),
            bool(renderedAutomount),
        )


def _roleBindingSpec(manifest: Mapping[str, Any]) -> RoleBindingSpec:
    """The one RoleBinding shape the renderer emits, read off the manifest.

    Read rather than reconstructed from constants: the renderer owns the
    ClusterRole name and the Executor Control ServiceAccount, and re-deriving
    either here would be the second copy of the posture this module refuses to
    hold.
    """
    metadata = _mapping(manifest.get("metadata"))
    roleRef = _mapping(manifest.get("roleRef"))
    subjects = manifest.get("subjects") or []
    if len(subjects) != 1:
        raise UnsupportedIdentityManifestError(
            f"the identity RoleBinding {metadata.get('name')!r} names "
            f"{len(subjects)} subjects; the Kubernetes API seam expresses exactly "
            f"one"
        )
    subject = _mapping(subjects[0])
    return RoleBindingSpec(
        name=str(metadata.get("name", "")),
        cluster_role_name=str(roleRef.get("name", "")),
        service_account_name=str(subject.get("name", "")),
        service_account_namespace=str(subject.get("namespace", "")),
    )


def _withIdentityUuidAnnotation(
    manifest: Mapping[str, Any], *, identity_uuid: uuid.UUID | None
) -> Mapping[str, Any]:
    """The rendered Namespace, carrying the row's incarnation if it has one.

    A copy: the renderer's output is not edited in place. An unpinned row's
    namespace is created without the annotation, as before pinning.
    """
    if identity_uuid is None:
        return manifest
    metadata = dict(_mapping(manifest.get("metadata")))
    annotations = _stringMapping(metadata.get("annotations"))
    annotations[IDENTITY_UUID_ANNOTATION_KEY] = str(identity_uuid)
    metadata["annotations"] = annotations
    return {**manifest, "metadata": metadata}


def _parsedUuid(value: str) -> uuid.UUID | None:
    """An identity-UUID annotation's value, or `None` when it is not a UUID.

    `None` never equals a pin, so an unparseable annotation is refused rather
    than adopted.
    """
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return None


def _imagePullSecretNames(manifest: Mapping[str, Any]) -> tuple[str, ...]:
    """The `imagePullSecrets` names on a rendered ServiceAccount, in order."""
    entries = manifest.get("imagePullSecrets") or []
    return tuple(str(_mapping(entry).get("name", "")) for entry in entries)


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _stringMapping(value: Any) -> dict[str, str]:
    source = _mapping(value)
    return {str(key): str(item) for key, item in source.items()}
