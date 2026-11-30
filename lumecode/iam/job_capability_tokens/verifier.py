"""Verify Lumesof job capability tokens.

The check order mirrors `//lumecode/iam/service_identity_tokens/verifier.py` and
`//lumecode/iam/service_identity_tokens/verifier.py`: cheap structural checks
first, then key resolution, then the signature, and only then the claims, so no
claim value is ever parsed out of an unauthenticated payload.

The differences from the service access token are where trust comes from and
what the audience means. The Capability Token Service signs with a key it owns
and publishes as a JWKS (identity design §10.7), so the verifier already holds
the acceptable public keys, `x5c` is forbidden, and `kid` is only a lookup into
the pinned set. And `aud` is not the Lumesof-wide audience: it is the
verifier's own principal, derived from the verifier's own cluster id, and the
three-way equality between that cluster id, the `cluster_id` claim and `aud` is
what makes a token minted for one cluster useless on another.

Only the code that actually checks a signature lives here. The unverified
reads -- `readJobCapabilityKeyReference`, `readUnverifiedSubmissionBinding`, and
the structural header parse both of them share with the verification below --
live in `contract.py`, which declares no PyPI requirements, and are re-exported
from this module for the callers that already import it.

One ordering inside the claim validation is load-bearing and not an accident:
the lifetime window is checked **last**, after every other claim including
`jti`. A token that verified and is merely expired therefore comes back as an
`InvalidCapabilityTokenError` carrying its `token_id`, which is what lets the
Security Controller answer `ALREADY_ADMITTED` for a `jti` it has already burnt
rather than `REJECTED_TOKEN`. Without that, a submitter whose SubmitJob
response was lost could never learn the id of the job their token produced once
the token aged out, even though the job exists.

`verifyClusterCapabilityToken` verifies the reusable cluster capability of
identity design §4.2 through the same structural, key and signature steps, then
its own exact claim set. It differs in one ordering: a token that verifies in
every respect but does not carry the action the caller serves fails *last*,
with its own reason, `ACTION_NOT_GRANTED`, because that is the one refusal a
`cluster-api` route answers `403` rather than `401` (managed cluster API
boundary design §10.2); a token that is unverifiable *and* lacks the action is
unverifiable.
"""

from __future__ import annotations

from typing import Any, Mapping
import uuid

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.common.jose_codec import decodeBase64url, decodeJsonObject
from lumecode.iam.job_capability_tokens.contract import (
    LAUNCH_ACTIONS,
    MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_LIFETIME_SECONDS,
    REQUIRED_CLAIM_NAMES,
    REUSABLE_ACTIONS,
    REUSABLE_CLAIM_NAMES,
    SUBMISSION_HASH_RE,
    parseCapabilitySubject,
    CapabilityTokenVerifierConfig,
    InvalidCapabilityTokenError,
    ServicePrincipal,
    VerificationFailureReason,
    VerifiedClusterCapability,
    VerifiedJobCapability,
    _readUnverifiedHeader,
    parseServiceIdentityEntry,
    parseServicePrincipal,
    securityControllerPrincipal,
)
# Re-exported, not reimplemented: both read a token without checking its
# signature, so they carry no `cryptography` and live in `contract.py`, which a
# caller that only refuses tokens can depend on without acquiring a crypto
# wheel. They stay importable from here because every caller that *does* verify
# already imports this module.
from lumecode.iam.job_capability_tokens.contract import (  # noqa: F401
    readJobCapabilityKeyReference,
    readUnverifiedSubmissionBinding,
)
from lumecode.iam.service_identity_tokens.contract import InvalidServiceTokenError

__all__ = [
    "readJobCapabilityKeyReference",
    "readUnverifiedSubmissionBinding",
    "verifyClusterCapabilityToken",
    "verifyJobCapabilityToken",
]


def verifyJobCapabilityToken(
    token: str,
    *,
    verification_keys: Mapping[str, Ed25519PublicKey],
    nowUnix: int,
    config: CapabilityTokenVerifierConfig,
) -> VerifiedJobCapability:
    """Verify a job capability token and return the capability it proves.

    `verification_keys` maps `kid` to the Capability Token Service public keys
    the caller has been provisioned with; a `kid` outside that set is
    `UNKNOWN_KEY`. `config.expected_cluster_id` is the verifier's own cluster,
    and `config.expected_audience` is that cluster's Security Controller
    principal; both are checked, because the token carries the cluster twice
    and a token whose two spellings disagree is not one this verifier may
    accept under either.
    """
    if isinstance(nowUnix, bool) or not isinstance(nowUnix, int):
        raise ValueError("nowUnix must be an integer")
    claims, keyId = _verifySignatureAndReadClaims(token, verification_keys)
    return _validateClaims(
        claims,
        keyId=keyId,
        nowUnix=nowUnix,
        config=config,
    )


def verifyClusterCapabilityToken(
    token: str,
    *,
    verification_keys: Mapping[str, Ed25519PublicKey],
    expected_cluster_id: uuid.UUID,
    required_action: str,
    now_unix: int,
    issuer: str,
) -> VerifiedClusterCapability:
    """Verify a reusable cluster capability for one cluster and one action.

    `verification_keys` is the launch verifier's: `kid` to the CTS public keys
    the caller holds. `expected_cluster_id` is the verifier's own cluster; the
    token's `cluster_id` and its `aud` must both name it, exactly as the launch
    verifier requires. `required_action` is the action the caller serves, one
    of `REUSABLE_ACTIONS`. Every failure is `InvalidCapabilityTokenError`; its
    reason is `ACTION_NOT_GRANTED` only for a token that verified in every
    other respect and does not carry `required_action`.
    """
    if isinstance(now_unix, bool) or not isinstance(now_unix, int):
        raise ValueError("now_unix must be an integer")
    if required_action not in REUSABLE_ACTIONS:
        raise ValueError(
            f"required_action must be one of {', '.join(sorted(REUSABLE_ACTIONS))}"
        )
    # Validates the issuer and derives the audience exactly as the launch
    # verifier does, so the two forms cannot disagree about either.
    config = CapabilityTokenVerifierConfig(
        expected_cluster_id=expected_cluster_id, issuer=issuer
    )
    claims, keyId = _verifySignatureAndReadClaims(token, verification_keys)
    return _validateReusableClaims(
        claims,
        keyId=keyId,
        nowUnix=now_unix,
        config=config,
        requiredAction=required_action,
    )


def _verifySignatureAndReadClaims(
    token: str, verification_keys: Mapping[str, Ed25519PublicKey]
) -> tuple[dict[str, Any], str]:
    """Header, key, signature, then the payload: shared by both forms."""
    headerSegment, payloadSegment, signatureSegment, header = _readUnverifiedHeader(
        token
    )
    publicKey = verification_keys.get(header["kid"])
    if publicKey is None or not isinstance(publicKey, Ed25519PublicKey):
        raise InvalidCapabilityTokenError(VerificationFailureReason.UNKNOWN_KEY)

    signature = decodeBase64url(
        signatureSegment,
        VerificationFailureReason.INVALID_SIGNATURE,
        InvalidCapabilityTokenError,
    )
    if len(signature) != 64:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_SIGNATURE)
    try:
        publicKey.verify(
            signature,
            f"{headerSegment}.{payloadSegment}".encode("ascii"),
        )
    except (InvalidSignature, ValueError):
        raise InvalidCapabilityTokenError(
            VerificationFailureReason.INVALID_SIGNATURE
        ) from None

    claims = decodeJsonObject(
        payloadSegment,
        VerificationFailureReason.INVALID_CLAIMS,
        InvalidCapabilityTokenError,
    )
    return claims, header["kid"]


def _validateCommonClaims(
    claims: dict[str, Any], *, config: CapabilityTokenVerifierConfig
) -> tuple[uuid.UUID | None, uuid.UUID | None, uuid.UUID, int, int]:
    """`iss`, `aud`, `sub`, `cluster_id`, `iat` and `exp`, as both forms check
    them; `(user id, service identity UUID, cluster id, iat, exp)`, exactly one
    of the first two set. The time window is not checked
    here: each form checks it at its own point."""
    stringClaims = ("iss", "aud", "sub", "cluster_id", "jti")
    if any(not isinstance(claims.get(name), str) for name in stringClaims):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    if claims["iss"] != config.issuer or claims["aud"] != config.expected_audience:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    issuedAtUnix = claims.get("iat")
    expiresAtUnix = claims.get("exp")
    if (
        isinstance(issuedAtUnix, bool)
        or not isinstance(issuedAtUnix, int)
        or isinstance(expiresAtUnix, bool)
        or not isinstance(expiresAtUnix, int)
    ):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    # A user or a WORKLOAD (unified design §4.2): exactly one is set.
    userId, serviceIdentityUuid = parseCapabilitySubject(claims["sub"])
    clusterId = _parseCanonicalUuid(claims["cluster_id"])
    # The token names its cluster twice -- once as `cluster_id`, once inside
    # `aud` -- and both must be this verifier's cluster. Checking `aud` alone
    # accepted a token whose `cluster_id` claim named a different cluster, and
    # every consumer of the result reads `cluster_id`, not `aud`.
    if (
        clusterId != config.expected_cluster_id
        or securityControllerPrincipal(clusterId) != claims["aud"]
    ):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return userId, serviceIdentityUuid, clusterId, issuedAtUnix, expiresAtUnix


def _checkTimeWindow(
    issuedAtUnix: int,
    expiresAtUnix: int,
    nowUnix: int,
    tokenId: uuid.UUID,
) -> None:
    if (
        expiresAtUnix <= issuedAtUnix
        or expiresAtUnix - issuedAtUnix > MAX_TOKEN_LIFETIME_SECONDS
        or issuedAtUnix > nowUnix + MAX_CLOCK_SKEW_SECONDS
        or nowUnix > expiresAtUnix + MAX_CLOCK_SKEW_SECONDS
    ):
        raise InvalidCapabilityTokenError(
            VerificationFailureReason.INVALID_TIME, token_id=tokenId
        )


def _validateReusableClaims(
    claims: dict[str, Any],
    *,
    keyId: str,
    nowUnix: int,
    config: CapabilityTokenVerifierConfig,
    requiredAction: str,
) -> VerifiedClusterCapability:
    # The exact reusable set: a launch token (by its two submission claims)
    # and anything carrying an extra member are refused here.
    if set(claims) != REUSABLE_CLAIM_NAMES:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    userId, serviceIdentityUuid, clusterId, issuedAtUnix, expiresAtUnix = (
        _validateCommonClaims(claims, config=config)
    )
    tokenId = _parseCanonicalUuid(claims["jti"])
    actions = _parseReusableActions(claims["actions"])
    _checkTimeWindow(issuedAtUnix, expiresAtUnix, nowUnix, tokenId)
    # Last: only a token that verified in every other respect may be told it
    # lacks the action, which is the caller's 403 rather than its 401.
    if requiredAction not in actions:
        raise InvalidCapabilityTokenError(VerificationFailureReason.ACTION_NOT_GRANTED)
    return VerifiedClusterCapability(
        user_id=userId,
        service_identity_uuid=serviceIdentityUuid,
        cluster_id=clusterId,
        actions=actions,
        token_id=tokenId,
        issued_at_unix=issuedAtUnix,
        expires_at_unix=expiresAtUnix,
        key_id=keyId,
    )


def _parseReusableActions(rawValue: Any) -> frozenset[str]:
    if (
        not isinstance(rawValue, list)
        or not rawValue
        or any(not isinstance(entry, str) for entry in rawValue)
        # A duplicate is a malformed claim, as in `service_principals`.
        or len(set(rawValue)) != len(rawValue)
        # `jobs.submit` or any unknown name: a reusable token never carries
        # the launch action, and no action implies another.
        or any(entry not in REUSABLE_ACTIONS for entry in rawValue)
    ):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return frozenset(rawValue)


def _validateClaims(
    claims: dict[str, Any],
    *,
    keyId: str,
    nowUnix: int,
    config: CapabilityTokenVerifierConfig,
) -> VerifiedJobCapability:
    if set(claims) != REQUIRED_CLAIM_NAMES:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    userId, serviceIdentityUuid, clusterId, issuedAtUnix, expiresAtUnix = (
        _validateCommonClaims(claims, config=config)
    )
    # Shape-checked, not compared: this verifier does not hold the submission.
    # The comparison against the submitted DAG and overrides is Flow
    # Server's, before it asks for admission at all, because Flow Server is the
    # only party that has both the request and the token.
    submissionHash = claims["submission_hash"]
    if (
        not isinstance(submissionHash, str)
        or SUBMISSION_HASH_RE.fullmatch(submissionHash) is None
    ):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    tokenId = _parseCanonicalUuid(claims["jti"])
    principals, identityUuids = _parseServicePrincipals(claims["service_principals"])
    # Exactly `["jobs.submit"]` (identity design §4.2): a launch token permits
    # submission and nothing else, and no other action implies it.
    if claims["actions"] != list(LAUNCH_ACTIONS):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)

    # Last, and after `jti` has been parsed out of the signature-verified
    # payload, so an expired token can still name itself. See the module
    # docstring: `ALREADY_ADMITTED` for a burnt `jti` depends on this.
    _checkTimeWindow(issuedAtUnix, expiresAtUnix, nowUnix, tokenId)

    return VerifiedJobCapability(
        user_id=userId,
        service_identity_uuid=serviceIdentityUuid,
        cluster_id=clusterId,
        submission_hash=submissionHash,
        service_principals=principals,
        service_identity_uuids=identityUuids,
        issuer=claims["iss"],
        audience=frozenset((claims["aud"],)),
        issuedAtUnix=issuedAtUnix,
        expiresAtUnix=expiresAtUnix,
        tokenId=tokenId,
        keyId=keyId,
    )


def _parseServicePrincipals(
    rawValue: Any,
) -> tuple[frozenset[ServicePrincipal], frozenset[uuid.UUID]]:
    """`(readable principals, identity UUIDs)`: exactly one is non-empty.

    Unified design §4.2: every entry is a readable principal or every entry is
    `service:<identity UUID>`, the form a WORKLOAD's `sub` uses. A token that
    mixes them is malformed: the Security Controller correlates one form or
    the other, and a mixed list would let a readable entry stand beside the
    incarnation-pinned ones it is meant to replace.
    """
    if (
        not isinstance(rawValue, list)
        or not rawValue
        or any(not isinstance(entry, str) for entry in rawValue)
        # A duplicate is a malformed claim rather than a set to collapse: the
        # signed list is the record of what was authorized, and silently
        # de-duplicating it would hide a minter that did not agree with itself.
        or len(set(rawValue)) != len(rawValue)
    ):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    principals = []
    identityUuids = []
    for entry in rawValue:
        identityUuid = parseServiceIdentityEntry(entry)
        if identityUuid is not None:
            identityUuids.append(identityUuid)
            continue
        try:
            principal = parseServicePrincipal(entry)
        except InvalidServiceTokenError:
            raise InvalidCapabilityTokenError(
                VerificationFailureReason.INVALID_CLAIMS
            ) from None
        principals.append(principal)
    if principals and identityUuids:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return frozenset(principals), frozenset(identityUuids)


def _parseCanonicalUuid(rawValue: str) -> uuid.UUID:
    try:
        parsedValue = uuid.UUID(rawValue)
    except (ValueError, AttributeError):
        raise InvalidCapabilityTokenError(
            VerificationFailureReason.INVALID_CLAIMS
        ) from None
    if str(parsedValue) != rawValue:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    return parsedValue
