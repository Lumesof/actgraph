"""Resolve the live incarnation of the workload principals a job names.

Admission's half of Security Controller design §8.3 *Incarnation pinning*
(*Pin*) and identity design §8 step 3: a requested principal whose row carries
neither a pin nor a certificate -- or that has no row at all -- takes the
incarnation the Service Identity Manager's `ResolveWorkloadIncarnations`
answers (SIM design §8). Admission then requires the token to name that
incarnation's identity UUID and pins it in the admission transaction.

One call per admission, for every principal that needs resolving at once, and
authenticated exactly as `WorkloadCertifier` authenticates `CertifyWorkloadKey`:
the Security Controller's own operational token for the `services` audience,
minted by the shared `mintOperationalSimToken`. The certifier also resolves
here, for a row an older Security Controller admitted without a pin and that
holds no certificate yet, before its first certification.

`certifiedIdentityUuid` is the other half of the rule both callers share: a row
with a certificate and no pin -- certified by a Security Controller that
predates pinning -- takes the identity UUID its certificate certifies, never
the live incarnation.

`mintOperationalSimToken` lives here rather than in `certification.py`, which
imports this module; `certification.py` re-exports it.

The answers map onto three errors, and the split is what admission's outcome
rests on:

- `IncarnationNotGranted`: the name is not an identity this job may run as --
  SIM's `NOT_FOUND` or `NOT_ACTIVE`, or a `403` refusing the request by
  policy. Admission answers `REJECTED_IDENTITY_NOT_GRANTED`.
- `IncarnationResolutionUnavailable`: SIM could not be reached or answered with
  a transient fault; SIM answered `401`, refusing this Security Controller's
  own operational token (SIM design §12) rather than anything about the
  principals; or this Security Controller holds no usable operational
  certificate yet (enrollment and renewal recover these). Retryable; the gRPC
  adapter answers `UNAVAILABLE`.
- `IncarnationResolutionFailed`: any other refusal (a `400`, a `409`, an
  answer the client could not parse) or a credential no retry can fix.
  Non-retryable; the gRPC adapter answers `INTERNAL`.

All three are raised before admission writes anything, so none of them admits,
pins or burns the capability token's `jti`.

Nothing here logs a token or key material.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Callable, Sequence
import logging
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import httpx

from lumecode.iam.service_identity_manager.api.contract import (
    ResolveWorkloadIncarnationsRequest,
    SimApi,
    SimApiError,
    TransientSimApiError,
    Unauthorized,
    WorkloadIncarnationState,
)
from lumecode.iam.service_identity_tokens.contract import InvalidServiceTokenError
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.actgraph.security_controller.custody.keys import (
    KeyWrapper,
    WrapSchemeMismatchError,
    securityControllerPrincipal,
    unwrapRecord,
)
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.health_report import (
    MintedAccessToken,
    TokenMinter,
)

logger = logging.getLogger(__name__)

__all__ = [
    "OPERATIONAL_TOKEN_LIFETIME",
    "IncarnationNotGranted",
    "IncarnationResolutionError",
    "IncarnationResolutionFailed",
    "IncarnationResolutionUnavailable",
    "IncarnationResolver",
    "certifiedIdentityUuid",
    "mintOperationalSimToken",
]

#: Identity design §4: an access token is short-lived and re-minted on demand.
#: One per certification attempt, as in `flow_server_identity.py`, because a
#: pass over many identities behind a backing-off frontend can outlive a token.
OPERATIONAL_TOKEN_LIFETIME = timedelta(hours=1)


def mintOperationalSimToken(
    *,
    minter: TokenMinter,
    controller_key: Ed25519PrivateKey,
    controller_certificate_der: bytes,
    cluster_id: uuid.UUID,
    services_audience: str,
) -> MintedAccessToken:
    """The Security Controller's own token for a SIM cluster route.

    Minted under the Security Controller's operational key and certificate,
    with `securityControllerPrincipal(cluster_id)` as the subject, for the
    `services` audience: `CertifyWorkloadKey` and `ResolveWorkloadIncarnations`
    are cluster routes (SIM design §5, §8; unified design §4.4), authorized on
    the caller being `security-controller@C` (identity design §10.6). One
    function for both callers -- `WorkloadCertifier` and `IncarnationResolver`
    -- so the two cannot drift apart on the subject, the audience or the
    lifetime.
    """
    return minter.mintAccessToken(
        private_key=controller_key,
        certificate_der=controller_certificate_der,
        subject=securityControllerPrincipal(cluster_id),
        audience=services_audience,
        lifetime=OPERATIONAL_TOKEN_LIFETIME,
    )


class IncarnationResolutionError(Exception):
    """Base for every failure `IncarnationResolver.async_resolve` reports."""


class IncarnationNotGranted(IncarnationResolutionError):
    """SIM will not name a live incarnation this job may run as.

    `principals` are the ones the refusal is about: the one SIM answered
    `NOT_FOUND` or `NOT_ACTIVE` for, or, for a `403` -- which refuses the whole
    request by policy without saying which principal it objected to -- every
    principal the request named. A `401` is never this: it refuses the
    Security Controller's own token, not the principals, and is
    `IncarnationResolutionUnavailable`.
    """

    def __init__(self, *, principals: Sequence[str], reason: str) -> None:
        super().__init__(reason)
        self.principals = tuple(principals)
        self.reason = reason


class IncarnationResolutionUnavailable(IncarnationResolutionError):
    """The incarnations could not be resolved now; the admission may be retried."""


class IncarnationResolutionFailed(IncarnationResolutionError):
    """The incarnations cannot be resolved, and retrying will not change that."""


class IncarnationResolver:
    """Asks SIM for the live incarnation of a batch of workload principals."""

    def __init__(
        self,
        *,
        sim_api: SimApi,
        security_store: SecurityStore,
        wrapper: KeyWrapper,
        minter: TokenMinter,
        cluster_id: uuid.UUID,
        clock: Callable[[], datetime],
        services_audience: str,
    ) -> None:
        if not services_audience:
            raise ValueError("services_audience must be provided")
        self._simApi = sim_api
        # The Security Controller's own identity: the credential the resolve
        # request is authenticated with, as for `CertifyWorkloadKey`.
        self._securityStore = security_store
        self._wrapper = wrapper
        self._minter = minter
        self._clusterId = cluster_id
        self._clock = clock
        self._servicesAudience = services_audience

    async def async_resolve(self, principals: Sequence[str]) -> dict[str, uuid.UUID]:
        """The live incarnation's identity UUID of each principal, in one call.

        Raises `IncarnationNotGranted`, `IncarnationResolutionUnavailable` or
        `IncarnationResolutionFailed` (module docstring). An empty batch asks
        nothing and answers nothing.
        """
        wanted = list(dict.fromkeys(principals))
        if not wanted:
            return {}
        bearerToken = await self._async_operationalToken()
        try:
            answers = await self._simApi.async_resolveWorkloadIncarnations(
                bearer_token=bearerToken,
                request=ResolveWorkloadIncarnationsRequest(
                    workload_principals=tuple(wanted)
                ),
            )
        except Unauthorized as error:
            if error.status == 403:
                # A valid bearer refused by policy: a principal this cluster
                # may not run workloads as (SIM design §12).
                raise IncarnationNotGranted(
                    principals=wanted,
                    reason=(
                        f"the identity authority refused to resolve "
                        f"{', '.join(wanted)}: {error}"
                    ),
                ) from error
            # A `401` (or a refusal that does not say which): SIM refused the
            # bearer, which is this Security Controller's own operational
            # token, not the submitter's. Clock skew at expiry, a superseded
            # certificate or a mis-rendered services audience; renewal or a
            # fix to this deployment ends it, and the admission may be retried.
            logger.warning(
                "the identity authority refused this Security Controller's "
                "operational token (HTTP status %s) resolving workload "
                "incarnations: %s",
                error.status,
                error,
            )
            raise IncarnationResolutionUnavailable(
                f"the identity authority refused this Security Controller's "
                f"operational token (HTTP status {error.status}): {error}"
            ) from error
        except TransientSimApiError as error:
            raise IncarnationResolutionUnavailable(
                f"the identity authority could not resolve the workload "
                f"incarnations now: {error}"
            ) from error
        except httpx.TransportError as error:
            # The client maps the transport failures it knows to
            # `TransientSimApiError`; any other one is no less a network fault.
            raise IncarnationResolutionUnavailable(
                f"the identity authority could not be reached: "
                f"{type(error).__name__}: {error}"
            ) from error
        except SimApiError as error:
            raise IncarnationResolutionFailed(
                f"the identity authority answered the workload incarnation "
                f"request with a refusal no retry changes: "
                f"{type(error).__name__}: {error}"
            ) from error

        resolved: dict[str, uuid.UUID] = {}
        for answer in answers:
            principal = answer.workload_principal
            if principal not in wanted:
                raise IncarnationResolutionFailed(
                    f"the identity authority answered for {principal}, which was "
                    f"not requested"
                )
            if answer.state is WorkloadIncarnationState.LIVE:
                if answer.identity_uuid is None:
                    raise IncarnationResolutionFailed(
                        f"the identity authority answered LIVE for {principal} "
                        f"with no identity UUID"
                    )
                resolved[principal] = answer.identity_uuid
                continue
            raise IncarnationNotGranted(
                principals=[principal],
                reason=(
                    f"{principal} has no live incarnation: the identity authority "
                    f"answered {answer.state.value}"
                ),
            )
        missing = [principal for principal in wanted if principal not in resolved]
        if missing:
            raise IncarnationResolutionFailed(
                f"the identity authority did not answer for {', '.join(missing)}"
            )
        logger.info(
            "resolved the live incarnations of %s",
            ", ".join(f"{principal} as {resolved[principal]}" for principal in wanted),
        )
        return resolved

    async def _async_operationalToken(self) -> str:
        """The Security Controller's operational token, or why there is none.

        The same three "nothing to present" states as the certifier's own
        identity check -- no row, no certificate, an expired one -- are
        `IncarnationResolutionUnavailable`: enrollment or renewal ends each of
        them, and the admission can be asked again then. A key wrapped under a
        scheme this binary does not implement is `IncarnationResolutionFailed`:
        only a re-wrap migration or another binary fixes it.
        """
        identity = await self._securityStore.async_loadIdentity(
            cluster_id=self._clusterId
        )
        if identity is None or identity.certificate_der is None:
            raise IncarnationResolutionUnavailable(
                "the Security Controller holds no operational certificate yet, so "
                "it cannot ask the identity authority for workload incarnations"
            )
        expiresAt = identity.certificate_expires_at
        if expiresAt is None or self._clock() >= expiresAt:
            raise IncarnationResolutionUnavailable(
                "the Security Controller's operational certificate has expired, "
                "so it cannot ask the identity authority for workload incarnations"
            )
        try:
            controllerKey = unwrapRecord(
                self._wrapper,
                wrapped_private_key=identity.wrapped_private_key,
                wrap_scheme=identity.wrap_scheme,
            )
        except WrapSchemeMismatchError as error:
            raise IncarnationResolutionFailed(
                f"the Security Controller's operational key is wrapped under "
                f"{error.found!r}, which this binary does not implement"
            ) from error
        return mintOperationalSimToken(
            minter=self._minter,
            controller_key=controllerKey,
            controller_certificate_der=identity.certificate_der,
            cluster_id=self._clusterId,
            services_audience=self._servicesAudience,
        ).token


def certifiedIdentityUuid(*, principal: str, certificate_der: bytes) -> uuid.UUID:
    """The identity UUID the row's certificate certifies, for a pre-pinning row.

    Read from the certificate's URI SAN (OIDC design §16.4), with the parser
    the minter itself uses. A certificate that does not parse, certifies
    another principal or carries no identity UUID cannot say which
    incarnation the row served, and resolving the live one instead is exactly
    what *Rows that predate pinning* forbids, so it is
    `IncarnationResolutionFailed`. Admission pins from it, and so does the
    certifier before a pre-pinning row's next renewal.
    """
    try:
        certificate = parseDelegationCertificate(certificate_der)
    except InvalidServiceTokenError as error:
        raise IncarnationResolutionFailed(
            f"the certificate held for {principal} does not parse: {error}"
        ) from error
    if str(certificate.principal) != principal:
        raise IncarnationResolutionFailed(
            f"the certificate held for {principal} certifies "
            f"{certificate.principal}"
        )
    if certificate.certifiedIdentity is None:
        raise IncarnationResolutionFailed(
            f"the certificate held for {principal} certifies no identity UUID, "
            f"so the incarnation its row serves is unknown"
        )
    return certificate.certifiedIdentity.identityUuid
