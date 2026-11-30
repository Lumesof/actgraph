"""Verify Lumesof service access tokens.

The check order mirrors `//lumecode/iam/user_tokens/verifier.py`: cheap
structural checks first, then key resolution, then the signature, and only then
the claims, so no claim value is ever parsed out of an unauthenticated payload.

The one structural difference is where trust comes from. A user token's key is
one the issuer owns and the verifier already holds, so `x5c` is forbidden
there. A service access token is signed by a *delegated* key that no verifier
can be told about in advance, so the delegation certificate authorizing that
key travels inline in `x5c` and trust is pinned to the Service Identity Manager
anchors the verifier is configured with. `kid` is the thumbprint of the leaf
certificate's key and must equal it, so `x5c` cannot smuggle in a certificate
for some other key.

There is one subject form (OIDC design §16.4, unified §4.1): `sub` is
`service:<identity UUID>`, the certificate must carry the certified-identity
profile, the token all four certified claims (six on a `permit` token), and
the returned `principal` is
the readable principal parsed from the certified `email`. A readable
`service:<name>@<domain>` subject is refused, whatever the certificate and
whatever claims accompany it (SCP design §6.5 SIM-side gate S12).

Last, the audience table of unified design §4.4 (D14): a token whose principal
may not hold its `aud` under `config.audience_policy` is `INVALID_CLAIMS`,
whatever the route. The principal is the verified one: WORKLOAD by namespace
kind, and among CLUSTER principals exactly the Security Controller. That one
refusal is raised as `AudiencePolicyViolationError`, an
`InvalidServiceTokenError` with the same reason, because it alone says a
genuine token was misused: the verification path reports it to SIM (unified
design §10.8). `verifyServiceAccessTokenForViolationReport` is SIM's reading of
such a report: every check but the audience ones.
"""

from __future__ import annotations

import base64
import binascii
from typing import Any, Callable, Sequence
import uuid

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.common.jose_codec import decodeBase64url, decodeJsonObject
from lumecode.iam.common.token_contract import (
    InvalidTokenError,
    parseUntrustedTokenType,
)
from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    CERTIFIED_TOKEN_CLAIM_NAMES,
    MAX_CLOCK_SKEW_SECONDS,
    PERMIT_CLAIM_NAMES,
    REQUIRED_HEADER_NAMES,
    SCOPE_RE,
    SCOPE_VOCABULARY,
    SERVICE_ACCESS_TOKEN_TYPE,
    AudiencePolicy,
    AudiencePolicyViolationError,
    CertifiedIdentity,
    InvalidServiceTokenError,
    NamespaceKind,
    ServiceTokenVerifierConfig,
    TokenBinding,
    VerificationFailureReason,
    VerifiedServicePrincipal,
    audienceHolderOf,
    maxLifetimeSecondsForScopes,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.delegation import (
    DelegationCertificate,
    certifiedClaimsOf,
    loadDelegationCertificate,
)

__all__ = [
    "readServiceTokenCertificate",
    "readServiceTokenKeyReference",
    "verifyServiceAccessToken",
    "verifyServiceAccessTokenForViolationReport",
]

_SERVICE_SUBJECT_PREFIX = "service:"

# The audience of the violation-report verifier's config, which never checks
# one: a reported token's `aud` is SIM's to judge (unified design §10.8).
_UNCHECKED_AUDIENCE = "unchecked.invalid"


def verifyServiceAccessToken(
    token: str,
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
    config: ServiceTokenVerifierConfig,
    is_revoked_serial: Callable[[int], bool] | None = None,
) -> VerifiedServicePrincipal:
    """Verify a service access token and return the principal it proves.

    `is_revoked_serial` receives the leaf certificate's serial number and
    returns whether it is revoked; a revoked certificate fails with
    `UNKNOWN_KEY`. A service fed by the certificate-validity cache (unified
    design §10.8) does not call this function directly: it calls
    `caller_authenticator.async_verifyServiceAccessToken`, which asks the
    cache about the serial first and then calls this function with a hook
    answering from that verdict.

    **It must answer from memory and must return in microseconds.** This
    function is synchronous, so the callable runs on the caller's thread inside
    the verification path: a hook that opened a socket or took a lock would
    stall every request behind it, and a synchronous callee cannot be given a
    timeout without a thread to cancel it, so no timeout is offered here. Any
    lookup that needs I/O runs before this call, never inside the hook. The
    name says `is_revoked_serial`
    rather than `revocation_check` for that reason: it answers a question, it
    does not perform a check.

    A token refused by the audience table alone raises
    `AudiencePolicyViolationError` (see the module docstring).
    """
    return _verify(
        token,
        trust_anchors=trust_anchors,
        nowUnix=nowUnix,
        config=config,
        is_revoked_serial=is_revoked_serial,
        checkAudience=True,
    )


def verifyServiceAccessTokenForViolationReport(
    token: str,
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
    issuer: str,
) -> VerifiedServicePrincipal:
    """Verify a token reported as an audience-rule violation, its audience aside.

    SIM's `ReportPolicyViolation` (unified design §10.8) receives a token some
    verifier refused under the audience table, so the token's `aud` is by
    definition one its principal may not hold. Every other check of
    `verifyServiceAccessToken` runs -- header, the certificate against
    `trust_anchors` and its validity, the `kid` binding, the signature, the
    claims, `iss` against `issuer`, the times -- and the returned principal's
    `audience` is the token's `aud`, for SIM to judge against its own table.

    **Never use it to admit a caller.** It accepts a token meant for any
    audience; it exists only so that SIM can decide whether a reported token is
    genuine before it revokes the key that signed it.
    """
    return _verify(
        token,
        trust_anchors=trust_anchors,
        nowUnix=nowUnix,
        # `checkAudience=False` reads neither the audience nor the policy; the
        # config still needs a consistent pair, so it carries a placeholder no
        # token is minted for (`.invalid` is reserved, RFC 2606).
        config=ServiceTokenVerifierConfig(
            issuer=issuer,
            audience=_UNCHECKED_AUDIENCE,
            audience_policy=AudiencePolicy(ordinary=_UNCHECKED_AUDIENCE),
        ),
        is_revoked_serial=None,
        checkAudience=False,
    )


def _verify(
    token: str,
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
    config: ServiceTokenVerifierConfig,
    is_revoked_serial: Callable[[int], bool] | None,
    checkAudience: bool,
) -> VerifiedServicePrincipal:
    if isinstance(nowUnix, bool) or not isinstance(nowUnix, int):
        raise ValueError("nowUnix must be an integer")

    headerSegment, payloadSegment, signatureSegment, header = _readHeader(token)
    certificate = _loadLeafCertificate(
        header,
        trust_anchors=trust_anchors,
        nowUnix=nowUnix,
    )
    if header["kid"] != certificate.keyId:
        raise InvalidServiceTokenError(VerificationFailureReason.UNKNOWN_KEY)
    if is_revoked_serial is not None and is_revoked_serial(
        certificate.serialNumber
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.UNKNOWN_KEY)

    signature = decodeBase64url(
        signatureSegment,
        VerificationFailureReason.INVALID_SIGNATURE,
        InvalidServiceTokenError,
    )
    if len(signature) != 64:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_SIGNATURE)
    try:
        certificate.publicKey.verify(
            signature,
            f"{headerSegment}.{payloadSegment}".encode("ascii"),
        )
    except (InvalidSignature, ValueError):
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_SIGNATURE
        ) from None

    claims = decodeJsonObject(
        payloadSegment,
        VerificationFailureReason.INVALID_CLAIMS,
        InvalidServiceTokenError,
    )
    return _validateClaims(
        claims,
        certificate=certificate,
        nowUnix=nowUnix,
        config=config,
        checkAudience=checkAudience,
    )


def readServiceTokenKeyReference(token: str) -> str:
    """The untrusted `kid` of a service access token, for key lookup only."""
    return _readHeader(token)[3]["kid"]


def readServiceTokenCertificate(
    token: str,
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
) -> DelegationCertificate:
    """The leaf certificate a token carries, before the token is verified.

    Steps 1 and 2 of `verifyServiceAccessToken` up to the certificate load:
    the header, then `loadDelegationCertificate` against `trust_anchors` at
    `nowUnix`. The certificate is one an anchor signed and that is inside its
    validity; the token itself -- `kid`, signature, claims -- is not examined.
    It exists so the certificate-validity check (unified design §10.8) can
    ask about the serial before the synchronous verification, and only about
    a certificate SIM's anchors signed: a forged or expired one is never
    looked up. Raises `InvalidServiceTokenError` as the verifier would.
    """
    _, _, _, header = _readHeader(token)
    return _loadLeafCertificate(header, trust_anchors=trust_anchors, nowUnix=nowUnix)


def _readHeader(token: str) -> tuple[str, str, str, dict[str, Any]]:
    tokenType = _parseTokenType(token)
    if tokenType != SERVICE_ACCESS_TOKEN_TYPE:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    headerSegment, payloadSegment, signatureSegment = token.split(".")
    header = decodeJsonObject(
        headerSegment,
        VerificationFailureReason.INVALID_HEADER,
        InvalidServiceTokenError,
    )
    # An exact set, not a superset: this is what rejects `crit`, `b64`, `jwk`,
    # `jku`, `x5u`, `x5t`, and `key_version` without naming any of them.
    if set(header) != REQUIRED_HEADER_NAMES:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    if header.get("alg") != "EdDSA":
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    keyId = header.get("kid")
    if not isinstance(keyId, str) or len(keyId) != 43:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    return headerSegment, payloadSegment, signatureSegment, header


def _parseTokenType(token: str) -> str:
    """Size, segment, and `typ` checks, shared with the user token library."""
    try:
        return parseUntrustedTokenType(token)
    except InvalidTokenError as error:
        raise InvalidServiceTokenError(error.reason) from None


def _loadLeafCertificate(
    header: dict[str, Any],
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
) -> DelegationCertificate:
    chain = header.get("x5c")
    if (
        not isinstance(chain, list)
        or len(chain) != 1
        or not isinstance(chain[0], str)
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    try:
        # RFC 7515 §4.1.6: `x5c` entries are standard base64 DER, not base64url.
        leafDer = base64.b64decode(chain[0], validate=True)
    except (ValueError, binascii.Error):
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from None
    return loadDelegationCertificate(
        leafDer,
        trust_anchors=trust_anchors,
        nowUnix=nowUnix,
    )


def _validateClaims(
    claims: dict[str, Any],
    *,
    certificate: DelegationCertificate,
    nowUnix: int,
    config: ServiceTokenVerifierConfig,
    checkAudience: bool,
) -> VerifiedServicePrincipal:
    # Exactly the base claims and the four certified claims of OIDC design
    # §16.4: there is one token format. A certificate certifying
    # `binding = permit` adds exactly `actor` and `chain_length` (unified
    # design §4.1); no other token may carry them.
    certifiesPermit = (
        certificate.certifiedIdentity is not None
        and certificate.certifiedIdentity.binding is TokenBinding.PERMIT
    )
    expectedClaimNames = (
        CERTIFIED_TOKEN_CLAIM_NAMES | PERMIT_CLAIM_NAMES
        if certifiesPermit
        else CERTIFIED_TOKEN_CLAIM_NAMES
    )
    if set(claims) != expectedClaimNames:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)

    stringClaims = ("iss", "aud", "sub", "jti", "scope")
    if any(not isinstance(claims.get(name), str) for name in stringClaims):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    if claims["iss"] != config.issuer:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    if checkAudience and claims["aud"] != config.audience:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)

    # `sub` is `service:<identity UUID>` (OIDC §16.4), which names no
    # principal, so the token is only meaningful with the profile and all four
    # certified claims, and the readable principal is the certified `email`.
    # A readable subject is refused, with or without the certified claims and
    # over any certificate (SCP design §6.5 SIM-side gate S12). This is the one
    # in-repo reader of `sub`; every consumer reads the principal returned here.
    if not _isIdentityUuidSubject(claims["sub"]):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    certifiedIdentity = _requireCertifiedClaims(claims, certificate)
    if claims["sub"] != f"{_SERVICE_SUBJECT_PREFIX}{certifiedIdentity.identityUuid}":
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    principal = parseServicePrincipal(f"{_SERVICE_SUBJECT_PREFIX}{claims['email']}")
    # No service access token may have a CONNECTION subject (unified §3,
    # §4.1); like every claims check this runs after the signature verifies.
    if principal.namespaceKind is NamespaceKind.CONNECTION:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    if str(principal) != str(certificate.principal):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)

    issuedAtUnix = claims.get("iat")
    expiresAtUnix = claims.get("exp")
    if (
        isinstance(issuedAtUnix, bool)
        or not isinstance(issuedAtUnix, int)
        or isinstance(expiresAtUnix, bool)
        or not isinstance(expiresAtUnix, int)
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    # The scope set decides the lifetime class, so it is parsed before the
    # times are checked: a bootstrap token may run two hours, every other token
    # one, and the minter applies the identical rule.
    scopes = _parseScopes(claims["scope"])
    maxLifetimeSeconds = maxLifetimeSecondsForScopes(scopes)
    if (
        expiresAtUnix <= issuedAtUnix
        or expiresAtUnix - issuedAtUnix > maxLifetimeSeconds
        or issuedAtUnix > nowUnix + MAX_CLOCK_SKEW_SECONDS
        or nowUnix > expiresAtUnix + MAX_CLOCK_SKEW_SECONDS
        # A delegated token may never outlive the delegation that authorizes
        # it: without this, a minter could hand out an hour of authority a
        # minute before its certificate expires.
        or expiresAtUnix > certificate.notAfterUnix
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_TIME)

    tokenId = _parseCanonicalUuid(claims["jti"])

    # Unified design §4.4 (D14): the audience table, decided from the verified
    # principal. `aud` already equals `config.audience`, which the policy names.
    # Last of all, so that this refusal means "genuine, but misused".
    if checkAudience and not config.audience_policy.mayHold(
        claims["aud"], audienceHolderOf(principal)
    ):
        raise AudiencePolicyViolationError()

    return VerifiedServicePrincipal(
        principal=principal,
        issuer=claims["iss"],
        audience=frozenset((claims["aud"],)),
        scopes=scopes,
        issuedAtUnix=issuedAtUnix,
        expiresAtUnix=expiresAtUnix,
        tokenId=tokenId,
        keyId=certificate.keyId,
        certificateSerial=certificate.serialNumber,
        certificateExpiresAtUnix=certificate.notAfterUnix,
        certifiedIdentity=certifiedIdentity,
    )


def _requireCertifiedClaims(
    claims: dict[str, Any], certificate: DelegationCertificate
) -> CertifiedIdentity:
    """Each certified claim must equal its certificate's value (OIDC §16.4).

    The token is signed by the delegated key holder, not by the authority, so
    a certified claim is only as good as its equality with the certificate the
    authority signed. A token carrying the claims over a certificate without
    the profile has nothing to be equal to and is refused; any claim that
    differs is `INVALID_CLAIMS`. The JSON type must match too: every expected
    value is a string, `None`, or (`chain_length`) an int, and Python equality
    would otherwise accept `true` or `1.0` for `1`.
    """
    expected = certifiedClaimsOf(certificate)
    if expected is None:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    for name, value in expected.items():
        if type(claims[name]) is not type(value) or claims[name] != value:
            raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return certificate.certifiedIdentity


def _isIdentityUuidSubject(subject: str) -> bool:
    """Whether `subject` is `service:<canonical lowercase UUID>`.

    A readable principal always contains `@`, so it is never mistaken for
    one; a readable subject and a non-canonical UUID spelling are both refused.
    """
    if not subject.startswith(_SERVICE_SUBJECT_PREFIX):
        return False
    rawUuid = subject[len(_SERVICE_SUBJECT_PREFIX) :]
    try:
        return str(uuid.UUID(rawUuid)) == rawUuid
    except ValueError:
        return False


def _parseScopes(rawValue: str) -> frozenset[str]:
    scopes = rawValue.split(" ")
    if not rawValue or len(set(scopes)) != len(scopes):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    for scope in scopes:
        # The vocabulary of identity design §4 is closed, so a scope outside it
        # is an invalid claim rather than an unknown authority to pass through:
        # a caller must never have to decide what an unrecognized scope means.
        if SCOPE_RE.fullmatch(scope) is None or scope not in SCOPE_VOCABULARY:
            raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    # Identity design §4: the two scopes never combine. Rejecting the mixture
    # here is what stops a token from claiming operational authority and the
    # bootstrap token's two-hour lifetime at the same time.
    if BOOTSTRAP_SCOPE in scopes and len(scopes) != 1:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return frozenset(scopes)


def _parseCanonicalUuid(rawValue: str) -> uuid.UUID:
    try:
        parsedValue = uuid.UUID(rawValue)
    except (ValueError, AttributeError):
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_CLAIMS
        ) from None
    if str(parsedValue) != rawValue:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return parsedValue
