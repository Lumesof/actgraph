"""Mint Lumesof service access tokens with a delegated Ed25519 key.

Minting is the trusted side of the contract: the caller holds the private key
and the certificate that authorizes it, so every rule violated here is a
programming error rather than an attack. Failures are therefore `ValueError`
and carry no `VerificationFailureReason`, exactly as the user token library
separates issuance from verification.

Everything the verifier pins is pinned here: the algorithm is `EdDSA`, the
header carries exactly `alg`, `typ`, `kid`, and `x5c`, and the payload carries
exactly the seven claims of
`//lumecode/iam/service_identity_tokens/contract.py` -- plus, when the
certificate carries the OIDC design §16.4 profile, the four certified claims
(and `actor` and `chain_length` when it certifies `binding = permit`),
copied from the certificate and never chosen here, with `sub` the certified
`service:<identity UUID>`. `subject` is always the readable principal the
certificate names; it is checked, never written, under a profiled certificate.
"""

from __future__ import annotations

import base64
from datetime import timedelta
import json
from typing import Sequence
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.iam.common.jose_codec import encodeBase64url
from lumecode.iam.common.token_contract import deriveEd25519KeyId
from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    DEFAULT_SCOPE,
    SCOPE_RE,
    SCOPE_VOCABULARY,
    SERVICE_ACCESS_TOKEN_TYPE,
    InvalidServiceTokenError,
    NamespaceKind,
    maxLifetimeSecondsForScopes,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.delegation import (
    certifiedClaimsOf,
    parseDelegationCertificate,
)

__all__ = ["mintServiceAccessToken"]


def mintServiceAccessToken(
    *,
    private_key: Ed25519PrivateKey,
    certificate_der: bytes,
    subject: str,
    audience: str,
    issuer: str,
    lifetime: timedelta = timedelta(hours=1),
    now_unix: int,
    scopes: Sequence[str] = (DEFAULT_SCOPE,),
    token_id: uuid.UUID | None = None,
) -> str:
    if not isinstance(private_key, Ed25519PrivateKey):
        raise ValueError("private_key must be an Ed25519 private key")
    if isinstance(now_unix, bool) or not isinstance(now_unix, int):
        raise ValueError("now_unix must be an integer")
    if not issuer:
        raise ValueError("issuer must be provided")
    if not audience:
        raise ValueError("audience must be provided")

    # The scope claim is built first because it decides which lifetime cap
    # applies: a bootstrap token gets two hours, everything else one.
    scopeValue = _buildScopeClaim(scopes)
    maxLifetimeSeconds = maxLifetimeSecondsForScopes(tuple(scopes))

    lifetimeSeconds = int(lifetime.total_seconds())
    if lifetimeSeconds != lifetime.total_seconds():
        raise ValueError("lifetime must be a whole number of seconds")
    if lifetimeSeconds <= 0 or lifetimeSeconds > maxLifetimeSeconds:
        raise ValueError(
            f"lifetime must be in (0, {maxLifetimeSeconds}] seconds"
        )

    try:
        principal = parseServicePrincipal(subject)
    except InvalidServiceTokenError:
        raise ValueError(f"{subject!r} is not a canonical service principal") from None
    if principal.namespaceKind is NamespaceKind.CONNECTION:
        raise ValueError(
            "a CONNECTION principal is never a token subject (identity design §3)"
        )
    # The minter holds its own certificate and has no anchor to check it
    # against, so it parses rather than loads: the check that matters here is
    # that the certified key is the key doing the signing, which is asserted
    # below. `parseDelegationCertificate` is shared with the verifier so the
    # parsed shape cannot drift.
    try:
        certificate = parseDelegationCertificate(certificate_der)
    except InvalidServiceTokenError as error:
        raise ValueError(
            f"certificate_der is not a usable delegation certificate: {error.reason.value}"
        ) from None
    if not (
        certificate.notBeforeUnix <= now_unix <= certificate.notAfterUnix
    ):
        raise ValueError(
            f"now_unix {now_unix} is outside the delegation certificate validity "
            f"[{certificate.notBeforeUnix}, {certificate.notAfterUnix}]"
        )
    if str(certificate.principal) != str(principal):
        raise ValueError(
            f"subject {subject!r} is not the certificate principal "
            f"{str(certificate.principal)!r}"
        )
    if (
        certificate.publicKey.public_bytes_raw()
        != private_key.public_key().public_bytes_raw()
    ):
        raise ValueError("private_key is not the key the certificate certifies")

    expiresAtUnix = now_unix + lifetimeSeconds
    if expiresAtUnix > certificate.notAfterUnix:
        raise ValueError(
            "token would outlive the delegation certificate: "
            f"exp {expiresAtUnix} > certificate notAfter {certificate.notAfterUnix}"
        )

    tokenId = uuid.uuid4() if token_id is None else token_id
    if not isinstance(tokenId, uuid.UUID):
        raise ValueError("token_id must be a uuid.UUID")

    header = {
        "alg": "EdDSA",
        "typ": SERVICE_ACCESS_TOKEN_TYPE,
        "kid": deriveEd25519KeyId(
            encodeBase64url(private_key.public_key().public_bytes_raw())
        ),
        "x5c": [base64.b64encode(certificate.der).decode("ascii")],
    }
    claims = {
        "iss": issuer,
        "aud": audience,
        "sub": str(principal),
        "iat": now_unix,
        "exp": expiresAtUnix,
        "jti": str(tokenId),
        "scope": scopeValue,
    }
    # The certified claims are copies of the certificate, never the caller's
    # choice: a token cannot assert a value its certificate does not. Under a
    # profiled certificate the subject is the certified identity UUID (OIDC
    # §16.4) and the readable principal travels only in `email`; a certificate
    # without the profile keeps the readable subject, a token no verifier
    # accepts (SCP design §6.5 SIM-side gate S12). No in-repo issuer produces
    # such a certificate.
    certifiedClaims = certifiedClaimsOf(certificate)
    if certifiedClaims is not None:
        claims.update(certifiedClaims)
        claims["sub"] = f"service:{certificate.certifiedIdentity.identityUuid}"
    headerSegment = encodeBase64url(_canonicalJson(header))
    payloadSegment = encodeBase64url(_canonicalJson(claims))
    signature = private_key.sign(f"{headerSegment}.{payloadSegment}".encode("ascii"))
    return f"{headerSegment}.{payloadSegment}.{encodeBase64url(signature)}"


def _buildScopeClaim(scopes: Sequence[str]) -> str:
    if isinstance(scopes, str):
        raise ValueError("scopes must be a sequence of scope strings, not a string")
    scopeList = list(scopes)
    if not scopeList:
        raise ValueError("at least one scope is required")
    if len(set(scopeList)) != len(scopeList):
        raise ValueError("scopes must not contain duplicates")
    for scope in scopeList:
        if not isinstance(scope, str) or SCOPE_RE.fullmatch(scope) is None:
            raise ValueError(f"{scope!r} is not a valid scope")
        # Syntax is not enough: the vocabulary of identity design §4 is closed,
        # so a well-formed scope nobody defined is still a caller bug.
        if scope not in SCOPE_VOCABULARY:
            raise ValueError(
                f"{scope!r} is not in the scope vocabulary "
                f"{sorted(SCOPE_VOCABULARY)}"
            )
    # A bootstrap token is the one credential allowed two hours, so it must not
    # be possible to buy that lifetime for an operational token by asking for
    # both scopes at once. Identity design §4: the two never combine.
    if BOOTSTRAP_SCOPE in scopeList and len(scopeList) != 1:
        raise ValueError(
            f"{BOOTSTRAP_SCOPE!r} must be the only scope on a token, got "
            f"{scopeList}"
        )
    return " ".join(scopeList)


def _canonicalJson(value: dict[str, object]) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
