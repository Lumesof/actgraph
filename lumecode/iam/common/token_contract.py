"""The vocabulary every Lumesof token library shares.

Each token library -- user identity, service access, job capability -- verifies
a different credential, but they all report failure with the same reason enum,
enforce the same size, lifetime, and clock-skew limits, derive a `kid` the same
way, and must read an untrusted `typ` before they can decide anything. Those
pieces live here, in a package that depends on no token library, so that no
token library has to depend on another to reach them. Before this package the
service and job libraries imported them from `//lumecode/iam/user_tokens`,
which made the user token library a de facto base layer it was never designed
to be.

`InvalidTokenError` is the base of every library's error class, so a caller
that only wants to know "this credential is not usable" catches one type and
reads one `.reason`, while a caller that cares which credential failed still
catches the concrete subclass.

No issuer or audience lives here: each signer is its own issuer, and every
issuer and audience is the environment's, read through `readTokenEnv` in
`token_env.py` and passed explicitly (unified design §4.5). A verifier still
tells token kinds apart by `typ` and by the key set that signed them; the
issuer it checks is the one its token kind's signer is configured with.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Protocol, runtime_checkable
import hashlib
import json
import re
import uuid

from lumecode.iam.common.jose_codec import (
    decodeBase64url,
    decodeJsonObject,
    encodeBase64url,
)

__all__ = [
    "AudienceHolder",
    "AudiencePolicy",
    "GSA_PRINCIPAL_PREFIX",
    "MAX_CLOCK_SKEW_SECONDS",
    "MAX_DERIVED_CREDENTIAL_LIFETIME_SECONDS",
    "MAX_TOKEN_BYTES",
    "MAX_TOKEN_LIFETIME_SECONDS",
    "InvalidTokenError",
    "VerificationFailureReason",
    "VerifiedToken",
    "deriveEd25519KeyId",
    "isGsaActor",
    "parseUntrustedTokenType",
]

# The prefix of a Google service account principal: a work permit's `actor`
# (unified design §4.3), carried by permit-bound user and service tokens alike.
GSA_PRINCIPAL_PREFIX = "gsa:"
_GSA_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_GSA_EMAIL_MAX_LENGTH = 320


def isGsaActor(raw: object) -> bool:
    """Whether `raw` is a permit actor: `gsa:<email>`, the one definition.

    The email is non-empty, at most 320 characters, and has a dotted domain.
    `user_tokens` and `service_identity_tokens` both call this, so a user
    token's and a service token's `actor` cannot be held to different rules.
    """
    if not isinstance(raw, str) or not raw.startswith(GSA_PRINCIPAL_PREFIX):
        return False
    remainder = raw[len(GSA_PRINCIPAL_PREFIX) :]
    return (
        bool(remainder)
        and len(remainder) <= _GSA_EMAIL_MAX_LENGTH
        and _GSA_EMAIL_RE.fullmatch(remainder) is not None
    )


MAX_TOKEN_BYTES = 8192
MAX_TOKEN_LIFETIME_SECONDS = 3600
MAX_CLOCK_SKEW_SECONDS = 60
# The longest credential any service may derive from a User Token without a
# liveness or organization check. Account deletion's credential drain
# (ACCOUNT_LIFECYCLE_DESIGN.md section 6) adds it to the User Token lifetime,
# so every such service keeps its lifetimes at or below this; Scope Credential
# Provider is the one known today, and its `capabilities_test` enforces it.
MAX_DERIVED_CREDENTIAL_LIFETIME_SECONDS = MAX_TOKEN_LIFETIME_SECONDS


class VerificationFailureReason(str, Enum):
    TOKEN_TOO_LARGE = "TOKEN_TOO_LARGE"
    MALFORMED_TOKEN = "MALFORMED_TOKEN"
    INVALID_HEADER = "INVALID_HEADER"
    UNKNOWN_KEY = "UNKNOWN_KEY"
    INVALID_SIGNATURE = "INVALID_SIGNATURE"
    INVALID_CLAIMS = "INVALID_CLAIMS"
    INVALID_TIME = "INVALID_TIME"
    INVALID_BEARER = "INVALID_BEARER"
    # The token verified, but its `actions` claim does not grant what the
    # verifier serves. The one reason that is not "unverifiable": a reusable
    # cluster capability's verifier answers it as 403, every other reason as
    # 401 (managed cluster API boundary design §10.2). Only that verifier
    # raises it; the user-token verification metrics, which enumerate every
    # reason, carry it as a bucket that stays at zero.
    ACTION_NOT_GRANTED = "ACTION_NOT_GRANTED"


class AudienceHolder(str, Enum):
    """Who presents a token, for the audience table of unified design §4.4.

    A verifier derives it from the verified token alone: `USER` for a user
    token; for a service access token, `WORKLOAD` for a WORKLOAD principal,
    `SECURITY_CONTROLLER` for exactly the principal
    `SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE` names, and `OTHER_CLUSTER` for
    every other CLUSTER principal (Flow Server, `image-puller`).
    """

    USER = "USER"
    WORKLOAD = "WORKLOAD"
    SECURITY_CONTROLLER = "SECURITY_CONTROLLER"
    OTHER_CLUSTER = "OTHER_CLUSTER"


_ORDINARY_HOLDERS = frozenset(AudienceHolder)
# The identity audience is for federation only (unified design §4.4, D13):
# a workload presents it to oidc-grpc for the outbound exchange. CLUSTER
# principals reach SIM's key-certification routes on `services` instead.
_IDENTITY_HOLDERS = frozenset((AudienceHolder.WORKLOAD,))
# A workload can never hold `services`, so it can never get keys certified
# for itself; nor can any CLUSTER principal but the Security Controller.
_SERVICES_HOLDERS = frozenset(
    (AudienceHolder.USER, AudienceHolder.SECURITY_CONTROLLER)
)


@dataclass(frozen=True)
class AudiencePolicy:
    """The audience table of unified design §4.4, as one verifier sees it.

    `ordinary` is the verifier's configured ordinary audience, required: no
    audience has a code default (unified design §4.5).
    `identity` and `services` are the environment's values of those rows, or
    `None` where the verifier is not configured for them. An audience the
    policy does not name may be held by nobody.
    """

    ordinary: str
    identity: str | None = None
    services: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.ordinary, str) or not self.ordinary:
            raise ValueError("ordinary audience must be a non-empty string")
        for name in ("identity", "services"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value):
                raise ValueError(f"{name} audience must be a non-empty string or None")
        named = [
            value
            for value in (self.ordinary, self.identity, self.services)
            if value is not None
        ]
        if len(set(named)) != len(named):
            raise ValueError(
                f"audience policy values must be distinct, got {named}"
            )

    def names(self, audience: str) -> bool:
        """Whether `audience` is one of this policy's rows."""
        return audience in (self.ordinary, self.identity, self.services)

    def mayHold(self, audience: str, holder: AudienceHolder) -> bool:
        """Whether `holder` may present a token whose `aud` is `audience`."""
        if not isinstance(holder, AudienceHolder):
            raise ValueError("holder must be an AudienceHolder")
        if audience == self.ordinary:
            return holder in _ORDINARY_HOLDERS
        if self.identity is not None and audience == self.identity:
            return holder in _IDENTITY_HOLDERS
        if self.services is not None and audience == self.services:
            return holder in _SERVICES_HOLDERS
        return False


class InvalidTokenError(Exception):
    """A token could not be verified, for the reason in `.reason`.

    Every token library raises a subclass of this, so shared code -- the `typ`
    dispatcher, request middleware, the two parsers below -- can raise and
    catch without naming a particular credential. Subclasses pass their own
    `message`
    so the text still says which credential was rejected; `.reason` is the
    machine-readable part and is identical across libraries.
    """

    def __init__(
        self,
        reason: VerificationFailureReason,
        message: str = "token is not valid",
    ) -> None:
        super().__init__(message)
        self.reason = reason


@runtime_checkable
class VerifiedToken(Protocol):
    """What every verified Lumesof token proves, whatever its kind.

    The dispatcher in `dispatch.py` returns one of these. Before this protocol
    existed it returned bare `object`, which erased the type of a successful
    verification and forced every caller to cast. Callers that need the
    concrete kind -- the user's email, the service principal, the job's
    capabilities -- narrow with `isinstance` against the concrete dataclass.
    """

    @property
    def issuer(self) -> str: ...

    @property
    def audience(self) -> frozenset[str]: ...

    @property
    def issuedAtUnix(self) -> int: ...

    @property
    def expiresAtUnix(self) -> int: ...

    @property
    def tokenId(self) -> uuid.UUID: ...

    @property
    def keyId(self) -> str: ...


def deriveEd25519KeyId(publicX: str) -> str:
    """Return the RFC 7638 JWK thumbprint of an Ed25519 public key.

    `publicX` is the unpadded base64url `x` parameter. Raises
    `InvalidTokenError(INVALID_HEADER)` if it is not exactly 32 decoded bytes
    of canonical base64url.
    """
    publicBytes = decodeBase64url(
        publicX,
        VerificationFailureReason.INVALID_HEADER,
        InvalidTokenError,
    )
    if len(publicBytes) != 32:
        raise InvalidTokenError(VerificationFailureReason.INVALID_HEADER)
    canonicalJwk = json.dumps(
        {
            "crv": "Ed25519",
            "kty": "OKP",
            "x": publicX,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")
    return encodeBase64url(hashlib.sha256(canonicalJwk).digest())


def parseUntrustedTokenType(token: str) -> str:
    """Read the `typ` header of a token that has not been verified yet.

    This is the one thing a dispatcher may read before any signature check, so
    it applies the cheap limits first: ASCII, `MAX_TOKEN_BYTES`, three
    non-empty segments, then a strict JOSE header decode.
    """
    if not isinstance(token, str):
        raise InvalidTokenError(VerificationFailureReason.MALFORMED_TOKEN)
    try:
        tokenBytes = token.encode("ascii")
    except UnicodeEncodeError:
        raise InvalidTokenError(VerificationFailureReason.MALFORMED_TOKEN) from None
    if len(tokenBytes) > MAX_TOKEN_BYTES:
        raise InvalidTokenError(VerificationFailureReason.TOKEN_TOO_LARGE)
    segments = token.split(".")
    if len(segments) != 3 or any(not segment for segment in segments):
        raise InvalidTokenError(VerificationFailureReason.MALFORMED_TOKEN)
    header = decodeJsonObject(
        segments[0],
        VerificationFailureReason.INVALID_HEADER,
        InvalidTokenError,
    )
    tokenType = header.get("typ")
    if not isinstance(tokenType, str):
        raise InvalidTokenError(VerificationFailureReason.INVALID_HEADER)
    return tokenType
