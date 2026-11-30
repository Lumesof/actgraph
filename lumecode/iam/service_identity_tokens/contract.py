"""Constants and value types for Lumesof service access tokens.

The service access token is the single internal credential a non-human caller
presents (identity design §4). It is a JWT compact serialization signed with
Ed25519 by a *delegated* key: the key is not one the issuer owns, so the
delegation certificate authorizing it travels with the token in the `x5c`
header and the verifier pins Service Identity Manager trust anchors.

This module deliberately mirrors `//lumecode/iam/user_tokens/contract.py` in
structure and naming, and takes its `VerificationFailureReason`, size, and
lifetime limits from `//lumecode/iam/common` rather than redefining them, so
the token libraries cannot drift apart. The differences are the token type, the header set (`x5c` instead of
`key_version`), the `scope` claim, and the service principal form with its namespace kind and id.
"""

from __future__ import annotations

from dataclasses import dataclass
import enum
import re
import uuid

# Issuer and audience have no constant here: each is the environment's, read
# through `readTokenEnv` and passed to every mint and verify (unified design §4.5).
from lumecode.iam.common.token_contract import (
    MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_BYTES,
    MAX_TOKEN_LIFETIME_SECONDS,
    AudienceHolder,
    AudiencePolicy,
    InvalidTokenError,
    VerificationFailureReason,
    isGsaActor,
)

__all__ = [
    "AudienceHolder",
    "AudiencePolicy",
    "AudiencePolicyViolationError",
    "BOOTSTRAP_SCOPE",
    "BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS",
    "CERTIFIED_CLAIM_NAMES",
    "CERTIFIED_IDENTITY_EXTENSION_OID",
    "CERTIFIED_TOKEN_CLAIM_NAMES",
    "CONNECTION_PRINCIPAL_NAME",
    "CertifiedIdentity",
    "DEFAULT_SCOPE",
    "MAX_CLOCK_SKEW_SECONDS",
    "MAX_TOKEN_BYTES",
    "MAX_TOKEN_LIFETIME_SECONDS",
    "REQUIRED_CLAIM_NAMES",
    "REQUIRED_HEADER_NAMES",
    "SCOPE_PREFIX",
    "SCOPE_RE",
    "SCOPE_VOCABULARY",
    "IMAGE_PULLER_PRINCIPAL_TEMPLATE",
    "SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE",
    "SERVICE_ACCESS_TOKEN_TYPE",
    "InvalidServiceTokenError",
    "maxLifetimeSecondsForScopes",
    "NamespaceKind",
    "PERMIT_CLAIM_NAMES",
    "ServicePrincipal",
    "ServiceTokenVerifierConfig",
    "TokenBinding",
    "VerificationFailureReason",
    "VerifiedServicePrincipal",
    "audienceHolderOf",
    "parseServicePrincipal",
    "scopeImplies",
]

SERVICE_ACCESS_TOKEN_TYPE = "lumesof-service-access+jwt"

# Scopes are hierarchical URLs under one Lumesof-owned prefix, the shape GCP
# uses for OAuth scopes. Two properties come out of that choice and neither is
# available from the flat `lumesof:<word>` strings this vocabulary used before.
# First, a scope is globally unambiguous: it is a URL in a namespace we own, so
# a scope minted by Lumesof can never collide with one a federation partner or
# an external authorization server issues, which matters the moment a token
# crosses an organization boundary (identity design §14).
# Second, the dot segments give containment a syntax, so a coarse grant can
# imply a finer one -- see `scopeImplies` -- and a policy can be tightened by
# handing out `.../auth/flow.jobs.submit` where it used to hand out
# `.../auth/flow`, with no verifier change and no new vocabulary entry.
SCOPE_PREFIX = "https://lumesof.dev/auth/"
# The root scope: every authority the fleet has. Everything implies from here.
DEFAULT_SCOPE = f"{SCOPE_PREFIX}all"
# The second and last value of the identity design §4 scope vocabulary. It
# marks the two-hour bootstrap token of §6.2; `EnrollSecurityController` is the
# only route that accepts it, which is how a bootstrap token is told from an
# operational one without a second token type. A Security Controller presents
# it before it has any identity of its own, so it conveys enrolment authority
# and nothing else, and is never combined with another scope on one token.
BOOTSTRAP_SCOPE = f"{SCOPE_PREFIX}security-controller.bootstrap"
# Closed, not open: a scope outside this set is a programming error at mint and
# an invalid claim at verify, so a typo can never widen or silently narrow what
# a token asserts. `SCOPE_RE` is the syntax and this is the vocabulary; a scope
# must pass both. Adding an area means adding it here and to identity design
# §4, which is the point of keeping the set closed while the hierarchy is open.
SCOPE_VOCABULARY = frozenset((DEFAULT_SCOPE, BOOTSTRAP_SCOPE))
# The one exception to `MAX_TOKEN_LIFETIME_SECONDS`, and it is a per-class cap
# rather than a raised ceiling: the bootstrap token of identity design §6.2 is
# two hours because a cluster gets exactly one shot at enrolling within it, and
# nothing else may be issued for longer. A bootstrap token carries
# `BOOTSTRAP_SCOPE` and nothing else, so "exactly that one scope" is the
# whole test for which cap applies -- mixing it with `DEFAULT_SCOPE` would
# otherwise buy an operational token a second hour of authority.
BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS = 7200

REQUIRED_HEADER_NAMES = frozenset(("alg", "typ", "kid", "x5c"))
REQUIRED_CLAIM_NAMES = frozenset(
    (
        "iss",
        "aud",
        "sub",
        "iat",
        "exp",
        "jti",
        "scope",
    )
)
# The certified claims of OIDC design §16.4. Every one is a copy of a value the
# delegation certificate certifies, never the minter's choice, so the minter
# writes them only from a certificate carrying the profile and the verifier
# requires each to equal the certificate's. They travel as a block: the minter
# writes all four or none, and the verifier requires all four, because there
# is one token format (SCP design §6.5 SIM-side gate S12).
CERTIFIED_CLAIM_NAMES = frozenset(
    (
        "email",
        "organization_id",
        "binding",
        "grant_id",
    )
)
CERTIFIED_TOKEN_CLAIM_NAMES = REQUIRED_CLAIM_NAMES | CERTIFIED_CLAIM_NAMES
# The two further certified claims of a token SIM redeemed from a workload work
# permit (unified design §4.1, §4.3): present exactly when the certificate
# certifies `binding = permit`, absent otherwise, each equal to the
# certificate's. Kept apart from `CERTIFIED_CLAIM_NAMES` so the four-claim
# block every other token carries is unchanged and tokens minted before these
# claims existed keep verifying.
PERMIT_CLAIM_NAMES = frozenset(("actor", "chain_length"))

# The extension of the OIDC design §16.4 certificate profile that carries
# `organization_id`, `binding` and `grant_id`. A `2.25` OID is the UUID-derived
# arc of ITU-T X.667: the decimal integer of a UUID generated once for this
# extension (20ff1477-9734-4065-a32d-ced43e7a08c4), so it needs no registration
# and cannot collide. The value is a DER SEQUENCE of three members --
# `organization_id` UTF8String (canonical UUID), `binding` UTF8String, and
# `grant_id` as a canonical-UUID UTF8String or a DER NULL -- written and read
# by `delegation.py` alone. A PERMIT certificate appends two optional trailing
# members, `actor` UTF8String and `chain_length` INTEGER (unified design §4.1);
# every other binding omits them, so a certificate written before they existed
# parses unchanged.
CERTIFIED_IDENTITY_EXTENSION_OID = (
    "2.25.43859746687182505941039157879273818308"
)

# Anchored on the literal prefix, so a scope outside the Lumesof namespace is a
# syntax error rather than an unknown-vocabulary error: a verifier rejects
# `https://accounts.example.com/auth/all` without having to enumerate what it
# would have accepted. Each dot-separated segment is a lowercase word, and the
# `scope` claim stays the space-delimited set of these strings (RFC 9068).
SCOPE_RE = re.compile(r"^https://lumesof\.dev/auth/[a-z0-9-]+(\.[a-z0-9-]+)*$")


def scopeImplies(held: str, required: str) -> bool:
    """Whether a token holding `held` is authorized for `required`.

    `DEFAULT_SCOPE` implies every scope. Otherwise a scope implies itself and
    its dot-separated descendants, so `.../auth/flow.jobs` implies
    `.../auth/flow.jobs.submit` but not the reverse, and not the unrelated
    sibling `.../auth/flow.jobsx` -- the separator is part of the comparison
    precisely so a prefix match cannot leak across a segment boundary.
    `BOOTSTRAP_SCOPE` therefore implies nothing but itself.

    Both arguments must be syntactically valid scopes; anything else is a
    `ValueError`, the same way the minter treats a bad scope, rather than a
    `False` that would silently read as "denied". A malformed `required` in
    particular must never reach the `DEFAULT_SCOPE` shortcut and be allowed.
    """
    for name, value in (("held", held), ("required", required)):
        if not isinstance(value, str) or SCOPE_RE.fullmatch(value) is None:
            raise ValueError(f"{name} {value!r} is not a valid scope")
    if held == DEFAULT_SCOPE:
        return True
    return held == required or required.startswith(f"{held}.")

# The principal every cluster's Security Controller authenticates as. It lives
# here, at the bottom of the token stack, because three things above have to
# agree on it and none of them may own it: `bootstrap.py` mints a token whose
# subject is this, `//lumecode/iam/job_capability_tokens` derives a capability
# token's audience from it, and the Security Controller's own custody module
# builds its CSR subject from it. `job_capability_tokens/tests/test_contract.py`
# pins the spelling against a literal for a fixed UUID.
SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE = (
    "service:security-controller@{cluster_id}-cluster.lumesof.dev"
)

# The principal a cluster's Security Controller certifies for its image pulls
# and presents to Cluster Manager's image-pull route. It lives here for the same
# reason: the Security Controller's custody module builds the CSR subject from
# it, and Cluster Manager's caller authentication compares the verified
# principal against it, and neither owns the other.
IMAGE_PULLER_PRINCIPAL_TEMPLATE = (
    "service:image-puller@{cluster_id}-cluster.lumesof.dev"
)

_SERVICE_NAME_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
_SERVICE_DOMAIN_RE = re.compile(
    r"^(?P<ns>[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
    r"-(?P<kind>workloads|cluster|connection)\.lumesof\.dev$"
)
_SERVICE_PRINCIPAL_PREFIX = "service:"


def maxLifetimeSecondsForScopes(scopes: frozenset[str] | tuple[str, ...]) -> int:
    """The lifetime cap that applies to a token carrying exactly `scopes`.

    One function so the minter and the verifier cannot disagree about which
    class a token belongs to: a bootstrap token is one carrying
    `BOOTSTRAP_SCOPE` **alone**, and everything else is capped at the
    standard hour.
    """
    return (
        BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS
        if tuple(scopes) == (BOOTSTRAP_SCOPE,)
        else MAX_TOKEN_LIFETIME_SECONDS
    )


class NamespaceKind(enum.Enum):
    """Which namespace a service principal's domain names (identity design §3)."""

    WORKLOAD = "WORKLOAD"
    CLUSTER = "CLUSTER"
    CONNECTION = "CONNECTION"


# The one name a CONNECTION principal may carry: a connection namespace holds
# exactly the impersonator, and the SIM design §4 relies on nothing else
# parsing there.
CONNECTION_PRINCIPAL_NAME = "impersonator"

_NAMESPACE_KIND_BY_SUFFIX = {
    "workloads": NamespaceKind.WORKLOAD,
    "cluster": NamespaceKind.CLUSTER,
    "connection": NamespaceKind.CONNECTION,
}


class TokenBinding(enum.Enum):
    """How the token's delegated key came to hold its authority (OIDC §16.4).

    `DELEGATED` is every ordinary delegation; `FEDERATED` marks a token SIM
    issued through inbound exchange (OIDC design §25), the only one with a
    `grant_id`; `PERMIT` a token SIM redeemed from a workload work permit, the
    only one with `actor` and `chain_length` (unified design §4.3); `KEY` a
    token a customer minted with a workload identity key (unified design
    §7.1). Bootstrap tokens are told apart by scope, not by a binding.
    """

    DELEGATED = "delegated"
    FEDERATED = "federated"
    PERMIT = "permit"
    KEY = "key"


@dataclass(frozen=True)
class CertifiedIdentity:
    """What a delegation certificate certifies beyond the readable principal.

    The values of the OIDC design §16.4 certificate profile that are not the
    readable principal itself: the identity UUID the authority assigned (never
    supplied by the caller and never derived from the name, I18), the owning
    organization, the binding, the Grant behind a `FEDERATED` binding, and the
    actor and chain length behind a `PERMIT` one. Only `FEDERATED` has a
    `grantId`; only `PERMIT` has `actor` and `chainLength`, and has both.
    """

    identityUuid: uuid.UUID
    organizationId: uuid.UUID
    binding: TokenBinding = TokenBinding.DELEGATED
    grantId: uuid.UUID | None = None
    actor: str | None = None
    chainLength: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.identityUuid, uuid.UUID):
            raise ValueError("identityUuid must be a uuid.UUID")
        if not isinstance(self.organizationId, uuid.UUID):
            raise ValueError("organizationId must be a uuid.UUID")
        if not isinstance(self.binding, TokenBinding):
            raise ValueError("binding must be a TokenBinding")
        if self.grantId is not None and not isinstance(self.grantId, uuid.UUID):
            raise ValueError("grantId must be a uuid.UUID or None")
        if (self.binding is TokenBinding.FEDERATED) != (self.grantId is not None):
            raise ValueError(
                "a FEDERATED binding requires a grantId, and only a FEDERATED "
                "binding carries a grantId"
            )
        if self.binding is TokenBinding.PERMIT:
            if not isGsaActor(self.actor):
                raise ValueError("a PERMIT binding requires an actor gsa:<email>")
            if (
                isinstance(self.chainLength, bool)
                or not isinstance(self.chainLength, int)
                or self.chainLength < 1
            ):
                raise ValueError("a PERMIT binding requires a chainLength >= 1")
        elif self.actor is not None or self.chainLength is not None:
            raise ValueError(
                "only a PERMIT binding carries actor and chainLength"
            )


class InvalidServiceTokenError(InvalidTokenError):
    """A service access token could not be verified.

    Subclasses the shared `InvalidTokenError` so a caller that accepts several
    credential kinds catches one type and reads one `.reason`.
    """

    def __init__(self, reason: VerificationFailureReason) -> None:
        super().__init__(reason, "service token is not valid")


class AudiencePolicyViolationError(InvalidServiceTokenError):
    """The token verified in every respect but the audience table (unified
    design §4.4, D14): its principal may not hold its `aud`.

    Its `reason` is `INVALID_CLAIMS`, as before, so every caller that maps
    refusals keeps its answer. It is a type of its own only so that the
    verification path can tell this refusal from every other one and report
    the token to SIM (unified design §10.8, `ReportPolicyViolation`): only
    a token that is otherwise genuine is evidence that a key was misused.
    """

    def __init__(self) -> None:
        super().__init__(VerificationFailureReason.INVALID_CLAIMS)


@dataclass(frozen=True)
class ServicePrincipal:
    """A parsed `service:<name>@<domain>` principal (identity design §3)."""

    name: str
    domain: str
    namespaceKind: NamespaceKind
    namespaceId: uuid.UUID

    def __str__(self) -> str:
        return f"{_SERVICE_PRINCIPAL_PREFIX}{self.name}@{self.domain}"

    @property
    def email(self) -> str:
        """The readable principal without `service:` (the OIDC §16.4 `email`)."""
        return f"{self.name}@{self.domain}"


def parseServicePrincipal(raw: str) -> ServicePrincipal:
    """Parse a canonical service principal string.

    Raises `InvalidServiceTokenError(INVALID_CLAIMS)` on anything that is not
    exactly `service:<name>@<uuid>-<suffix>.lumesof.dev`, where `<uuid>` is a
    lowercase canonical UUID and `<suffix>` is one of `workloads` (WORKLOAD),
    `cluster` (CLUSTER; the Security Controller and Flow Server use it),
    or `connection` (CONNECTION, whose name must be exactly `impersonator`).
    The returned principal carries the namespace kind and the namespace UUID.
    """
    if not isinstance(raw, str) or not raw.startswith(_SERVICE_PRINCIPAL_PREFIX):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    body = raw[len(_SERVICE_PRINCIPAL_PREFIX) :]
    name, separator, domain = body.partition("@")
    domainMatch = _SERVICE_DOMAIN_RE.fullmatch(domain) if separator else None
    if (
        not separator
        or _SERVICE_NAME_RE.fullmatch(name) is None
        or domainMatch is None
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    namespaceKind = _NAMESPACE_KIND_BY_SUFFIX[domainMatch.group("kind")]
    if (
        namespaceKind is NamespaceKind.CONNECTION
        and name != CONNECTION_PRINCIPAL_NAME
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return ServicePrincipal(
        name=name,
        domain=domain,
        namespaceKind=namespaceKind,
        namespaceId=uuid.UUID(domainMatch.group("ns")),
    )


def audienceHolderOf(principal: ServicePrincipal) -> AudienceHolder:
    """Which audience-table holder a verified service principal is (§4.4).

    WORKLOAD by namespace kind; among CLUSTER principals exactly the one
    `SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE` names for its own cluster is the
    Security Controller, and every other one (Flow Server, `image-puller`) is
    `OTHER_CLUSTER`. A CONNECTION principal never verifies, so it is a
    `ValueError` here.
    """
    if principal.namespaceKind is NamespaceKind.WORKLOAD:
        return AudienceHolder.WORKLOAD
    if principal.namespaceKind is NamespaceKind.CLUSTER:
        securityController = SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE.format(
            cluster_id=principal.namespaceId
        )
        if str(principal) == securityController:
            return AudienceHolder.SECURITY_CONTROLLER
        return AudienceHolder.OTHER_CLUSTER
    raise ValueError("a CONNECTION principal holds no audience")


@dataclass(frozen=True)
class ServiceTokenVerifierConfig:
    # Required, with no default (unified design §4.5): the one issuer of
    # service access tokens this verifier accepts and the audience it verifies.
    issuer: str
    audience: str
    # The audience table (unified design §4.4). `audience` must be one of its
    # rows, so a verifier of the identity or `services` audience passes a
    # policy naming it; a token whose principal may not hold its `aud` is
    # `INVALID_CLAIMS`.
    audience_policy: AudiencePolicy

    def __post_init__(self) -> None:
        if not self.issuer:
            raise ValueError("issuer must be provided")
        if not self.audience:
            raise ValueError("audience must be provided")
        if not isinstance(self.audience_policy, AudiencePolicy):
            raise ValueError("audience_policy must be an AudiencePolicy")
        if not self.audience_policy.names(self.audience):
            raise ValueError(
                f"audience {self.audience!r} is not named by the audience policy "
                f"{self.audience_policy}"
            )


@dataclass(frozen=True)
class VerifiedServicePrincipal:
    principal: ServicePrincipal
    issuer: str
    audience: frozenset[str]
    scopes: frozenset[str]
    issuedAtUnix: int
    expiresAtUnix: int
    tokenId: uuid.UUID
    keyId: str
    certificateSerial: int
    certificateExpiresAtUnix: int
    # Set only when the token carried the certified claims of OIDC design
    # §16.4, each verified equal to its certificate's value; `None` for a token
    # without them.
    certifiedIdentity: CertifiedIdentity | None = None

    @property
    def binding(self) -> TokenBinding | None:
        """The certified binding; `None` without certified claims."""
        return None if self.certifiedIdentity is None else self.certifiedIdentity.binding

    @property
    def grantId(self) -> uuid.UUID | None:
        """The Grant behind a `FEDERATED` token; `None` otherwise."""
        return None if self.certifiedIdentity is None else self.certifiedIdentity.grantId

    @property
    def actor(self) -> str | None:
        """The permit's `gsa:<email>` actor on a `PERMIT` token; `None` otherwise."""
        return None if self.certifiedIdentity is None else self.certifiedIdentity.actor

    @property
    def chainLength(self) -> int | None:
        """The permit's chain length on a `PERMIT` token; `None` otherwise."""
        return (
            None if self.certifiedIdentity is None else self.certifiedIdentity.chainLength
        )
