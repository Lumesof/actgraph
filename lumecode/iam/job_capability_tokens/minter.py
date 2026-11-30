"""Mint Lumesof job capability tokens with the Capability Token Service key.

Minting is the trusted side of the contract: the caller holds the signing key
and has already run the authorization checks of identity design §10.7, so every
rule violated here is a programming error rather than an attack. Failures are
therefore `ValueError` and carry no `VerificationFailureReason`, exactly as the
other two Lumesof token libraries separate issuance from verification.

Everything the verifier pins is pinned here: the algorithm is `EdDSA`, the
header carries exactly `alg`, `typ`, and `kid`, the audience is the named
cluster's Security Controller principal, and the payload carries exactly the
claims of its form in `//lumecode/iam/job_capability_tokens/contract.py`: the
ten of the launch form (`mintJobCapabilityToken`, whose `actions` is always
`["jobs.submit"]`), or the eight of the
reusable cluster capability (`mintClusterCapabilityToken`, identity design
§4.2), which share the header, the issuer, the key and the audience.
"""

from __future__ import annotations

from datetime import timedelta
import json
from typing import Sequence
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.iam.common.jose_codec import encodeBase64url
from lumecode.iam.common.token_contract import deriveEd25519KeyId
from lumecode.iam.job_capability_tokens.contract import (
    capabilitySubject,
    DEFAULT_LIFETIME,
    JOB_CAPABILITY_TOKEN_TYPE,
    LAUNCH_ACTIONS,
    MAX_TOKEN_LIFETIME_SECONDS,
    REUSABLE_ACTIONS,
    REUSABLE_LIFETIME,
    SUBMISSION_HASH_RE,
    MintedCapabilityToken,
    parseServiceIdentityEntry,
    securityControllerPrincipal,
)
from lumecode.iam.service_identity_tokens.contract import (
    InvalidServiceTokenError,
    parseServicePrincipal,
)

__all__ = ["mintClusterCapabilityToken", "mintJobCapabilityToken"]


def mintJobCapabilityToken(
    *,
    signing_key: Ed25519PrivateKey,
    user_id: uuid.UUID | None = None,
    cluster_id: uuid.UUID,
    submission_hash: str,
    service_principals: Sequence[str],
    now_unix: int,
    lifetime: timedelta = DEFAULT_LIFETIME,
    issuer: str,
    token_id: uuid.UUID | None = None,
    service_identity_uuid: uuid.UUID | None = None,
) -> MintedCapabilityToken:
    """A job capability token for one accessor (unified design §4.2): a user,
    `user_id`, or a WORKLOAD, `service_identity_uuid` -- exactly one.

    `service_principals` are all readable principals,
    `service:<name>@<domain>`, or all identity UUIDs, `service:<identity
    UUID>` in canonical lowercase; a mix is refused."""
    if not isinstance(signing_key, Ed25519PrivateKey):
        raise ValueError("signing_key must be an Ed25519 private key")
    if isinstance(now_unix, bool) or not isinstance(now_unix, int):
        raise ValueError("now_unix must be an integer")
    if not issuer:
        raise ValueError("issuer must be provided")
    if (user_id is None) == (service_identity_uuid is None):
        raise ValueError("exactly one of user_id and service_identity_uuid must be given")
    for name, value in (
        ("user_id" if user_id is not None else "service_identity_uuid", user_id or service_identity_uuid),
        ("cluster_id", cluster_id),
    ):
        if not isinstance(value, uuid.UUID):
            raise ValueError(f"{name} must be a uuid.UUID")
    # The caller computes it with `jobSubmissionHashHex` over the DAG bytes and
    # the init-args overrides it is about to submit. It is
    # validated rather than computed here because the minter never sees the
    # submission: the Capability Token Service mints from a request, and the
    # bytes stay with the submitter.
    if (
        not isinstance(submission_hash, str)
        or SUBMISSION_HASH_RE.fullmatch(submission_hash) is None
    ):
        raise ValueError(
            "submission_hash must be the lowercase hex of a SHA-256 job-submission "
            "digest"
        )

    lifetimeSeconds = int(lifetime.total_seconds())
    if lifetimeSeconds != lifetime.total_seconds():
        raise ValueError("lifetime must be a whole number of seconds")
    if lifetimeSeconds <= 0 or lifetimeSeconds > MAX_TOKEN_LIFETIME_SECONDS:
        raise ValueError(
            f"lifetime must be in (0, {MAX_TOKEN_LIFETIME_SECONDS}] seconds"
        )

    principals = _buildServicePrincipalsClaim(service_principals)
    tokenId = uuid.uuid4() if token_id is None else token_id
    if not isinstance(tokenId, uuid.UUID):
        raise ValueError("token_id must be a uuid.UUID")

    expiresAtUnix = now_unix + lifetimeSeconds
    claims = {
        "iss": issuer,
        # The audience names the verifier, and it is derived rather than passed
        # so a token can never be minted for a cluster other than the one its
        # `cluster_id` claim names.
        "aud": securityControllerPrincipal(cluster_id),
        "sub": capabilitySubject(user_id, service_identity_uuid),
        "cluster_id": str(cluster_id),
        "submission_hash": submission_hash,
        "service_principals": principals,
        # The launch form permits exactly one action (identity design §4.2).
        "actions": list(LAUNCH_ACTIONS),
        "iat": now_unix,
        "exp": expiresAtUnix,
        "jti": str(tokenId),
    }
    return _sign(signing_key, claims, tokenId, now_unix, expiresAtUnix)


def mintClusterCapabilityToken(
    *,
    signing_key: Ed25519PrivateKey,
    user_id: uuid.UUID | None = None,
    cluster_id: uuid.UUID,
    actions: Sequence[str],
    now_unix: int,
    not_after_unix: int,
    issuer: str,
    token_id: uuid.UUID | None = None,
    service_identity_uuid: uuid.UUID | None = None,
) -> MintedCapabilityToken:
    """Mint the reusable cluster capability of identity design §4.2 for one
    accessor: a user, `user_id`, or a WORKLOAD, `service_identity_uuid` --
    exactly one, as for the launch form.

    `actions` is a non-empty subset of `REUSABLE_ACTIONS` with no duplicates;
    the claim carries it sorted. `not_after_unix` is the expiry of the caller
    token the caller authenticated: `exp` is the lesser of it and
    `REUSABLE_LIFETIME` from `now_unix`, and a token that would already be
    expired is refused rather than minted.
    """
    if not isinstance(signing_key, Ed25519PrivateKey):
        raise ValueError("signing_key must be an Ed25519 private key")
    for name, value in (("now_unix", now_unix), ("not_after_unix", not_after_unix)):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{name} must be an integer")
    if not issuer:
        raise ValueError("issuer must be provided")
    if (user_id is None) == (service_identity_uuid is None):
        raise ValueError("exactly one of user_id and service_identity_uuid must be given")
    for name, value in (
        ("user_id" if user_id is not None else "service_identity_uuid", user_id or service_identity_uuid),
        ("cluster_id", cluster_id),
    ):
        if not isinstance(value, uuid.UUID):
            raise ValueError(f"{name} must be a uuid.UUID")
    actionsClaim = _buildReusableActionsClaim(actions)
    tokenId = uuid.uuid4() if token_id is None else token_id
    if not isinstance(tokenId, uuid.UUID):
        raise ValueError("token_id must be a uuid.UUID")

    expiresAtUnix = min(
        now_unix + int(REUSABLE_LIFETIME.total_seconds()), not_after_unix
    )
    if expiresAtUnix <= now_unix:
        raise ValueError(
            "not_after_unix must be later than now_unix: the presented caller token "
            "has no lifetime left to bound this token by"
        )
    claims = {
        "iss": issuer,
        "aud": securityControllerPrincipal(cluster_id),
        "sub": capabilitySubject(user_id, service_identity_uuid),
        "cluster_id": str(cluster_id),
        "actions": actionsClaim,
        "iat": now_unix,
        "exp": expiresAtUnix,
        "jti": str(tokenId),
    }
    return _sign(signing_key, claims, tokenId, now_unix, expiresAtUnix)


def _sign(
    signing_key: Ed25519PrivateKey,
    claims: dict[str, object],
    tokenId: uuid.UUID,
    issuedAtUnix: int,
    expiresAtUnix: int,
) -> MintedCapabilityToken:
    """The one header and signature both forms share."""
    header = {
        "alg": "EdDSA",
        "typ": JOB_CAPABILITY_TOKEN_TYPE,
        "kid": deriveEd25519KeyId(
            encodeBase64url(signing_key.public_key().public_bytes_raw())
        ),
    }
    headerSegment = encodeBase64url(_canonicalJson(header))
    payloadSegment = encodeBase64url(_canonicalJson(claims))
    signature = signing_key.sign(f"{headerSegment}.{payloadSegment}".encode("ascii"))
    return MintedCapabilityToken(
        token=f"{headerSegment}.{payloadSegment}.{encodeBase64url(signature)}",
        token_id=tokenId,
        issued_at_unix=issuedAtUnix,
        expires_at_unix=expiresAtUnix,
    )


def _buildReusableActionsClaim(actions: Sequence[str]) -> list[str]:
    if isinstance(actions, str):
        raise ValueError("actions must be a sequence of action names, not a string")
    names = list(actions)
    if not names:
        raise ValueError("at least one action is required")
    if any(not isinstance(name, str) for name in names):
        raise ValueError("every action must be a string")
    if len(set(names)) != len(names):
        raise ValueError("actions must not contain duplicates")
    for name in names:
        if name not in REUSABLE_ACTIONS:
            raise ValueError(
                f"{name!r} is not a reusable action; allowed: "
                f"{', '.join(sorted(REUSABLE_ACTIONS))}"
            )
    return sorted(names)


def _buildServicePrincipalsClaim(service_principals: Sequence[str]) -> list[str]:
    if isinstance(service_principals, str):
        raise ValueError(
            "service_principals must be a sequence of principal strings, not a string"
        )
    principals = list(service_principals)
    if not principals:
        raise ValueError("at least one service principal is required")
    if len(set(principals)) != len(principals):
        raise ValueError("service_principals must not contain duplicates")
    identityEntryCount = 0
    for principal in principals:
        # Unified design §4.2: an identity-UUID entry, the form a WORKLOAD's
        # `sub` uses, or a readable principal.
        if parseServiceIdentityEntry(principal) is not None:
            identityEntryCount += 1
            continue
        try:
            parsed = parseServicePrincipal(principal)
        except InvalidServiceTokenError:
            raise ValueError(
                f"{principal!r} is neither a canonical service principal nor "
                "service:<identity UUID>"
            ) from None
        if str(parsed) != principal:
            raise ValueError(f"{principal!r} is not a canonical service principal")
    # All one form: the verifier refuses a token that mixes them.
    if 0 < identityEntryCount < len(principals):
        raise ValueError(
            "service_principals must be all readable principals or all identity "
            "UUIDs, not a mix"
        )
    return principals


def _canonicalJson(value: dict[str, object]) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
