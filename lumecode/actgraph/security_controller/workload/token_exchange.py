"""Exchange a pod's projected Kubernetes token for a Lumesof access token.

This is the "Token exchange" half of Security Controller design §8.3, and the
cluster end of identity design §12: the one call a workload makes to obtain a
credential, and the only place on this component where a Kubernetes identity
becomes a Lumesof one.

Five properties are the whole of the security argument, and each is here rather
than at the wire because a transport is not where a mapping decision belongs:

- **Kubernetes decides who is calling, not this process.** The bearer is a
  projected ServiceAccount token and it is checked with the API server's
  TokenReview, with `audiences=("security-controller",)`. That single call
  settles the signature, the lifetime, the audience, and -- because a projected
  token is bound to the Pod it was mounted into -- whether the Pod still
  exists. An `authenticated` false answer covers all four and is refused the
  same way, because telling them apart tells a caller how to make the next
  attempt differ.

- **The mapping has exactly two branches, and neither is a wildcard.** A
  ServiceAccount in an identity namespace maps, through the identity table, to
  that identity's principal and key; Flow Server's own ServiceAccount in the
  control namespace maps to `flowServerPrincipal(cluster_id)` and the key of
  §6. Anything else maps to nothing at all. In particular the control namespace
  is *not* a branch: the Security Controller's own ServiceAccount lives there,
  and mapping "any control-namespace pod" to Flow Server would hand the Flow
  Server credential -- which admits jobs -- to every pod of the control plane.

- **The subject follows the ServiceAccount and cannot be asked for.**
  `MintAccessTokenRequest` carries an audience and nothing else, so there is no
  field with which a pod could name another principal. This module never reads
  a subject from a request; the only source is the TokenReview result.

- **The audience is one of two values, checked before anything else.** Empty
  means the environment's ordinary audience (`LUMESOF_ORDINARY_AUDIENCE`),
  which may also be asked for by name; the only other accepted value is the identity
  audience this Security Controller was started with, which a workload asks
  for to federate outbound (OIDC design §18). Anything else is
  `UnsupportedAudience` before the TokenReview: the audience is a property of
  the request, not of the caller, so a wrong one costs neither a Kubernetes
  round trip nor a key unwrap. The refused value is neither logged nor echoed:
  it arrives before the caller is authenticated, so only its length is
  recorded. The identity audience is minted for a WORKLOAD identity only; Flow
  Server's principal is a cluster principal, which never federates, and is
  refused it after the mapping and before the unwrap.

- **No certificate is a retryable refusal, not a failure.** The first pod of a
  cold identity and one whose identity lapsed while unreferenced both arrive
  before the issuance loop has run. They get `FAILED_PRECONDITION` and the word
  "retry", and the client library of §8.3 backs off across the gap. An expired
  certificate is the same answer for the same reason -- minting under it would
  produce a token no verifier accepts, which is a harder failure to read than a
  refusal.

- **Nothing about a token is logged.** The success record carries the principal,
  the minted token's `jti`, and the Pod name and UID the TokenReview reported,
  which is exactly what design §8.3 names. The projected token is never logged,
  never included in an error message, and never sent anywhere but the
  TokenReview it authenticates; the minted token is returned to its caller and
  goes nowhere else.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable, Optional
import uuid

from grpclib.const import Status

from lumecode.base.python.logging import lumesof_logging
from lumecode.iam.service_identity_tokens.contract import InvalidServiceTokenError
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.actgraph.cluster.namespace_posture import IDENTITY_TOKEN_AUDIENCE
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApi,
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,
)
from lumecode.actgraph.security_controller.custody.keys import (
    KeyWrapper,
    flowServerPrincipal,
    unwrapRecord,
)
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.health_report import (
    MintedAccessToken,
    TokenMinter,
)
from lumecode.actgraph.security_controller.workload.store import (
    WorkloadIdentityRecord,
    WorkloadStore,
)

__all__ = [
    "EXCHANGE_AUDIENCE",
    "ReviewedServiceAccount",
    "TOKEN_EXCHANGED_EVENT",
    "TOKEN_EXCHANGE_REFUSED_EVENT",
    "WORKLOAD_TOKEN_LIFETIME",
    "MappedIdentity",
    "NoUsableCertificate",
    "NotAKnownServiceAccount",
    "TokenExchange",
    "TokenExchangeError",
    "TokenReviewUnavailable",
    "UnauthenticatedProjectedToken",
    "UnsupportedAudience",
    "async_reviewProjectedToken",
]

#: Design §8.3 and operator execution design §8.1: the projected volume every
#: operator pod and Flow Server's own pod mounts carries this audience, and the
#: TokenReview asks for exactly it. Taken from the rendering library rather than
#: restated, so the token the cluster projects and the audience this process
#: demands cannot drift apart.
EXCHANGE_AUDIENCE = IDENTITY_TOKEN_AUDIENCE

#: Design §8.3: the exchange mints one hour, the same as every other access
#: token this component produces.
WORKLOAD_TOKEN_LIFETIME = timedelta(hours=1)

TOKEN_EXCHANGED_EVENT = "lumesof.security_controller.token_exchanged"
TOKEN_EXCHANGE_REFUSED_EVENT = "lumesof.security_controller.token_exchange_refused"

_SERVICE_ACCOUNT_USERNAME_PREFIX = "system:serviceaccount:"

structuredLogger = lumesof_logging.getLogger(__name__)


class TokenExchangeError(Exception):
    """A refusal, carrying the gRPC status the adapter answers with.

    The status lives on the exception rather than at the call site so that the
    module that makes a decision is the module that names its consequence:
    §8.3's two refusals differ in whether the caller should retry, and a
    transport re-deriving that from a message would be one edit away from
    turning a permanent refusal into an infinite retry.
    """

    status: Status = Status.PERMISSION_DENIED


class UnauthenticatedProjectedToken(TokenExchangeError):
    """The API server did not accept the bearer as a live, in-audience token.

    Expired, unknown, wrong audience, or bound to a Pod that is gone. All four
    are one answer on purpose.
    """

    status = Status.PERMISSION_DENIED


class NotAKnownServiceAccount(TokenExchangeError):
    """The ServiceAccount is real but maps to no principal on this cluster."""

    status = Status.PERMISSION_DENIED


class NoUsableCertificate(TokenExchangeError):
    """The mapped principal holds no certificate, or holds an expired one.

    Retryable: the issuance loop of §8.3 closes the gap, and the client library
    backs off across it.
    """

    status = Status.FAILED_PRECONDITION


class TokenReviewUnavailable(TokenExchangeError):
    """The Kubernetes API server could not be asked.

    Distinct from a refusal, and retryable: a pod that presented a perfectly
    good token during an API-server blip must not be told its identity is
    unknown.
    """

    status = Status.UNAVAILABLE

    #: `failure` values: the API server answered with an error status; the
    #: review did not complete in time; the connection to the API server
    #: failed. Only the first carries a `kubernetes_status`.
    FAILURE_STATUS = "status"
    FAILURE_TIMEOUT = "timeout"
    FAILURE_CONNECTION = "connection"

    def __init__(
        self,
        message: str,
        *,
        failure: str,
        kubernetes_status: Optional[int] = None,
    ) -> None:
        super().__init__(message)
        #: Which of the three outages this was, for the caller's refusal
        #: record: `FAILURE_STATUS`, `FAILURE_TIMEOUT` or `FAILURE_CONNECTION`.
        self.failure = failure
        #: The API server's HTTP status when `failure` is `FAILURE_STATUS`;
        #: `None` when no HTTP status came back (a timeout or a failed
        #: connection). It names the outage, never the token.
        self.kubernetes_status = kubernetes_status


class UnsupportedAudience(TokenExchangeError):
    """The request asked for an audience the exchange does not mint.

    Not retryable: the same request is refused the same way every time, and the
    refusal names the request, not the caller's identity.
    """

    status = Status.INVALID_ARGUMENT


@dataclass(frozen=True)
class ReviewedServiceAccount:
    """The ServiceAccount the Kubernetes API server says a projected token is.

    Everything here comes from the TokenReview answer and nothing from the
    caller: the token is never parsed in this process.
    """

    namespace: str
    service_account_name: str
    pod_name: Optional[str]
    pod_uid: Optional[str]


async def async_reviewProjectedToken(
    api: KubernetesApi, projected_token: str
) -> ReviewedServiceAccount:
    """Have the API server authenticate a projected ServiceAccount token.

    The one TokenReview of design §8.3, shared by every caller on this
    component that accepts a projected token: the token exchange, and the four
    admission RPCs Flow Server makes with its own pod's token. One function so
    the two cannot disagree on the audience demanded or on what an answer
    means.

    - The API server could not be asked -- an error status, a timeout, or a
      connection that failed: `TokenReviewUnavailable`, retryable, whose
      `failure` says which of the three it was.
    - It answered `authenticated` false -- expired, unknown, another audience,
      or bound to a Pod that is gone: `UnauthenticatedProjectedToken`.
    - It answered `authenticated` true without `security-controller` among the
      audiences it confirmed: `UnauthenticatedProjectedToken`. The TokenReview
      contract asks a client that sets `spec.audiences` to check the answer
      carries one; an authenticator that is not audience-aware says `true`
      with no audiences, meaning only "valid for the API server itself".
    - It authenticated something that is not a ServiceAccount:
      `NotAKnownServiceAccount`.

    The token is handed to the TokenReview and to nothing else; it is not
    logged, stored, or copied into an error.
    """
    try:
        review = await api.async_createTokenReview(
            token=projected_token, audiences=(EXCHANGE_AUDIENCE,)
        )
    except KubernetesApiConnectionError:
        # No answer at all, so no status to report: the connection failed.
        raise TokenReviewUnavailable(
            "the connection to the Kubernetes API server failed; retry",
            failure=TokenReviewUnavailable.FAILURE_CONNECTION,
        ) from None
    except KubernetesApiError as error:
        raise TokenReviewUnavailable(
            "the Kubernetes API server could not review the projected token; "
            "retry",
            failure=TokenReviewUnavailable.FAILURE_STATUS,
            kubernetes_status=error.status,
        ) from None
    except KubernetesApiTimeoutError:
        # No answer is not a refusal: the token may be perfectly good.
        raise TokenReviewUnavailable(
            "the Kubernetes API server did not answer the TokenReview in time; "
            "retry",
            failure=TokenReviewUnavailable.FAILURE_TIMEOUT,
        ) from None
    if not review.authenticated:
        raise UnauthenticatedProjectedToken(
            "the projected ServiceAccount token was not accepted by the "
            "Kubernetes API server"
        )
    if EXCHANGE_AUDIENCE not in review.audiences:
        raise UnauthenticatedProjectedToken(
            "the Kubernetes API server did not confirm the projected "
            "ServiceAccount token for this audience"
        )
    namespace, serviceAccountName = _parseServiceAccountUsername(review.username)
    return ReviewedServiceAccount(
        namespace=namespace,
        service_account_name=serviceAccountName,
        pod_name=review.pod_name,
        pod_uid=review.pod_uid,
    )


@dataclass(frozen=True)
class MappedIdentity:
    """A principal and the key material a token for it is minted under.

    `certificate_der` is non-optional here on purpose: the mapping only ever
    produces one for an identity that already passed the certificate check, so
    a caller cannot reach the minter with a `None` it forgot to test.

    `wrap_scheme` is carried straight off whichever row the mapping read --
    both branches have one -- because the wrapped bytes alone do not say how
    they were wrapped, and `unwrapRecord` refuses to guess.

    `is_workload` records which branch of the mapping produced this: true for
    an identity-table row, false for Flow Server's own principal. Only a
    workload may be minted the identity audience.
    """

    principal: str
    wrapped_private_key: bytes
    wrap_scheme: str
    certificate_der: bytes
    is_workload: bool


class TokenExchange:
    """`MintAccessToken` of design §8.3, without any transport."""

    def __init__(
        self,
        *,
        api: KubernetesApi,
        store: WorkloadStore,
        security_store: SecurityStore,
        wrapper: KeyWrapper,
        minter: TokenMinter,
        cluster_id: uuid.UUID,
        control_namespace: str,
        flow_server_service_account_name: str,
        clock: Callable[[], datetime],
        identity_audience: str,
        ordinary_audience: str,
    ) -> None:
        """`ordinary_audience` and `identity_audience` are the environment's
        `LUMESOF_ORDINARY_AUDIENCE` and `LUMESOF_IDENTITY_AUDIENCE` (unified
        design §4.4, §4.5): the two audiences the exchange mints for."""
        if not isinstance(cluster_id, uuid.UUID):
            raise ValueError("cluster_id must be a uuid.UUID")
        if not control_namespace:
            raise ValueError("control_namespace must be provided")
        if not flow_server_service_account_name:
            raise ValueError("flow_server_service_account_name must be provided")
        if not identity_audience:
            raise ValueError("identity_audience must be provided")
        if not ordinary_audience:
            raise ValueError("ordinary_audience must be provided")
        if identity_audience == ordinary_audience:
            raise ValueError("identity_audience and ordinary_audience must differ")
        self._api = api
        self._store = store
        self._securityStore = security_store
        self._wrapper = wrapper
        self._minter = minter
        self._clusterId = cluster_id
        self._controlNamespace = control_namespace
        self._flowServerServiceAccountName = flow_server_service_account_name
        self._clock = clock
        self._identityAudience = identity_audience
        self._ordinaryAudience = ordinary_audience

    @property
    def ordinaryAudience(self) -> str:
        """The environment's ordinary audience this exchange mints by default."""
        return self._ordinaryAudience

    async def async_mintForProjectedToken(
        self, projected_token: str, *, audience: str = ""
    ) -> MintedAccessToken:
        """Review a pod's projected token and mint for the identity it proves.

        The projected token is a positional argument and is never stored,
        logged, or copied into an error; the only thing this method does with it
        is hand it to the TokenReview.

        `audience` is the request's: empty is the ordinary audience, which may
        also be named, and the only other value accepted is this Security
        Controller's identity audience.
        It is resolved before the review, so a refused audience reaches neither
        the Kubernetes API server nor a wrapped key. The identity audience is
        further refused, after the mapping and before the unwrap, to Flow
        Server's principal: only a workload identity federates.
        """
        resolvedAudience = self._resolveAudience(audience)
        review = await self._async_review(projected_token)
        identity = await self._async_map(
            namespace=review.namespace,
            service_account_name=review.service_account_name,
        )
        if resolvedAudience == self._identityAudience and not identity.is_workload:
            # Flow Server's principal is a cluster principal and never
            # federates (OIDC design I2), so it has no use for the identity
            # audience. Refused before its key is unwrapped.
            structuredLogger.info(
                "a token exchange asked for the identity audience for a cluster "
                "principal",
                event=TOKEN_EXCHANGE_REFUSED_EVENT,
                attrs={
                    "reason": "identity_audience_for_cluster_principal",
                    "principal": identity.principal,
                },
            )
            raise UnsupportedAudience(
                "the identity audience is minted for WORKLOAD identities only"
            )
        minted = self._minter.mintAccessToken(
            private_key=unwrapRecord(
                self._wrapper,
                wrapped_private_key=identity.wrapped_private_key,
                wrap_scheme=identity.wrap_scheme,
            ),
            certificate_der=identity.certificate_der,
            subject=identity.principal,
            audience=resolvedAudience,
            lifetime=WORKLOAD_TOKEN_LIFETIME,
        )
        structuredLogger.info(
            "the Security Controller exchanged a projected token for an access token",
            event=TOKEN_EXCHANGED_EVENT,
            attrs={
                "principal": identity.principal,
                "jti": str(minted.token_id),
                "pod_name": review.pod_name,
                "pod_uid": review.pod_uid,
                "audience": resolvedAudience,
            },
        )
        return minted

    # ----------------------------------------------------------------- private

    def _resolveAudience(self, audience: str) -> str:
        """The audience to mint, or `UnsupportedAudience` for any third value."""
        if not audience:
            return self._ordinaryAudience
        if audience in (self._ordinaryAudience, self._identityAudience):
            return audience
        structuredLogger.info(
            "a token exchange asked for an audience the exchange does not mint",
            event=TOKEN_EXCHANGE_REFUSED_EVENT,
            # The value itself is the caller's and unauthenticated at this
            # point, so it is neither logged nor echoed; its length is enough
            # to tell a typo from garbage.
            attrs={
                "reason": "unsupported_audience",
                "audience_length": len(audience),
            },
        )
        raise UnsupportedAudience(
            f"the requested audience is not minted here; leave it empty for "
            f"{self._ordinaryAudience!r} or ask for {self._identityAudience!r}"
        )

    async def _async_review(self, projected_token: str) -> ReviewedServiceAccount:
        """The API server's verdict on the bearer, or a refusal."""
        try:
            return await async_reviewProjectedToken(self._api, projected_token)
        except TokenReviewUnavailable as error:
            structuredLogger.info(
                "a token exchange could not be reviewed with the Kubernetes API",
                event=TOKEN_EXCHANGE_REFUSED_EVENT,
                attrs={
                    "reason": "token_review_unavailable",
                    "failure": error.failure,
                    "status": error.kubernetes_status,
                },
            )
            raise

    async def _async_map(
        self, *, namespace: str, service_account_name: str
    ) -> MappedIdentity:
        """The two branches of §8.3's mapping, and nothing else.

        Branch order matters only in that the control namespace is never an
        identity namespace: identity namespaces are named
        `<control-namespace>-id-<hash>` and are rows in the identity table,
        which the control namespace is not.
        """
        record = await self._store.async_loadIdentityByServiceAccount(
            namespace_name=namespace, service_account_name=service_account_name
        )
        if record is not None:
            return self._workloadIdentity(record)
        if (
            namespace == self._controlNamespace
            and service_account_name == self._flowServerServiceAccountName
        ):
            return await self._async_flowServerIdentity()
        # Every other ServiceAccount on the cluster, the Security Controller's
        # own included. Refused without naming which branch it missed.
        structuredLogger.info(
            "a token exchange presented a ServiceAccount that maps to no identity",
            event=TOKEN_EXCHANGE_REFUSED_EVENT,
            attrs={
                "reason": "unmapped_service_account",
                "namespace": namespace,
                "service_account_name": service_account_name,
            },
        )
        raise NotAKnownServiceAccount(
            f"ServiceAccount {service_account_name!r} in namespace {namespace!r} is "
            f"not a Lumesof workload identity on this cluster"
        )

    def _workloadIdentity(self, record: WorkloadIdentityRecord) -> MappedIdentity:
        self._requireUsableCertificate(
            principal=record.principal,
            certificate_der=record.certificate_der,
            certificate_expires_at=record.certificate_expires_at,
        )
        assert record.certificate_der is not None  # checked above
        return MappedIdentity(
            principal=record.principal,
            wrapped_private_key=record.wrapped_private_key,
            wrap_scheme=record.wrap_scheme,
            certificate_der=record.certificate_der,
            is_workload=True,
        )

    async def _async_flowServerIdentity(self) -> MappedIdentity:
        """Flow Server's key and certificate, read fresh on every exchange.

        Read rather than cached for the same reason
        `FlowServerIdentityManager.async_mintFlowServerAccessToken` reads it:
        certification replaces the certificate every ~36 hours, and a cached
        one would keep minting under a certificate that no longer exists.
        """
        principal = flowServerPrincipal(self._clusterId)
        record = await self._securityStore.async_loadInfrastructureIdentity(
            principal=principal
        )
        if record is None:
            raise self._noUsableCertificate(principal=principal, reason="no_key")
        self._requireUsableCertificate(
            principal=principal,
            certificate_der=record.certificate_der,
            certificate_expires_at=record.certificate_expires_at,
        )
        assert record.certificate_der is not None  # checked above
        return MappedIdentity(
            principal=principal,
            wrapped_private_key=record.wrapped_private_key,
            wrap_scheme=record.wrap_scheme,
            certificate_der=record.certificate_der,
            is_workload=False,
        )

    def _requireUsableCertificate(
        self,
        *,
        principal: str,
        certificate_der: Optional[bytes],
        certificate_expires_at: Optional[datetime],
    ) -> None:
        """Refuse, retryably, unless a live certificate can be minted under."""
        if certificate_der is None or certificate_expires_at is None:
            raise self._noUsableCertificate(
                principal=principal, reason="no_certificate"
            )
        if certificate_expires_at <= self._clock():
            raise self._noUsableCertificate(
                principal=principal, reason="certificate_expired"
            )
        # Every persist site now refuses a certificate that is not a delegation
        # leaf, so this can only be a row written before that gate existed. It
        # is checked anyway, and here rather than left to the minter, because
        # the minter's answer is a bare `ValueError` -- which leaves this RPC as
        # gRPC `UNKNOWN`, a status the client library of design §8.3 has no rule
        # for, over a row the next certification pass replaces. Refused with the
        # same retryable `FAILED_PRECONDITION` an unissued certificate gets, for
        # the same reason: the pod should back off and ask again.
        try:
            parseDelegationCertificate(certificate_der)
        except InvalidServiceTokenError:
            raise self._noUsableCertificate(
                principal=principal, reason="certificate_profile"
            ) from None

    def _noUsableCertificate(
        self, *, principal: str, reason: str
    ) -> NoUsableCertificate:
        """Log the refusal and return it, so the raise stays at the call site."""
        structuredLogger.info(
            "a token exchange arrived before its identity held a usable certificate",
            event=TOKEN_EXCHANGE_REFUSED_EVENT,
            attrs={"reason": reason, "principal": principal},
        )
        return NoUsableCertificate(
            f"{principal} holds no usable delegation certificate yet; retry"
        )


def _parseServiceAccountUsername(username: str) -> tuple[str, str]:
    """`system:serviceaccount:<namespace>:<name>` split into its two halves.

    A TokenReview that authenticated a *ServiceAccount* token always answers in
    this shape. Anything else is a user or a node the API server authenticated
    some other way, and it maps to nothing here -- so it is refused with the
    same status an unmapped ServiceAccount gets, rather than being coerced.
    """
    if not username.startswith(_SERVICE_ACCOUNT_USERNAME_PREFIX):
        raise NotAKnownServiceAccount(
            "the reviewed token does not belong to a Kubernetes ServiceAccount"
        )
    remainder = username[len(_SERVICE_ACCOUNT_USERNAME_PREFIX) :]
    namespace, separator, name = remainder.partition(":")
    if not separator or not namespace or not name:
        raise NotAKnownServiceAccount(
            "the reviewed token does not belong to a Kubernetes ServiceAccount"
        )
    return namespace, name
