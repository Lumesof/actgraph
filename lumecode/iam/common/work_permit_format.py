"""The work permit format both issuers share (identity design §4.3).

User Manager issues a user's work permit and Service Identity Manager a
WORKLOAD's. Each signs with its own key and each owns its claim set, but the
format is one: compact JWS, `EdDSA` only, the `typ` `lumesof-work-permit+jwt`,
an exact protected-header set, the strict JOSE codec of `jose_codec.py`, a
lifetime of at most 86,400 seconds and 60-second skew. This module is that
format and nothing more: it encodes a claim set it is handed with a key it is
handed, and decodes and signature-checks a permit against the key its caller
selects from the header. Which header members carry the key's identity, which
claims a permit holds and what they mean are the issuer's.

Only the issuing service verifies a permit. No service verifier registers this
`typ`, so `verifyAnyAcceptedToken` and every token-library verifier refuse a
permit with `INVALID_HEADER` by construction.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any
import uuid

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
import jwt

from lumecode.iam.common.jose_codec import decodeBase64url, decodeJsonObject
from lumecode.iam.common.token_contract import (
    MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_BYTES,
    InvalidTokenError,
    VerificationFailureReason,
)

__all__ = [
    "WORK_PERMIT_MAX_LIFETIME_SECONDS",
    "WORK_PERMIT_TOKEN_TYPE",
    "DecodedWorkPermit",
    "InvalidWorkPermitError",
    "WorkPermitSigningError",
    "decodeWorkPermit",
    "encodeWorkPermit",
    "isStrictInt",
    "parseCanonicalUuid",
    "validatePermitTimes",
]

WORK_PERMIT_TOKEN_TYPE = "lumesof-work-permit+jwt"
WORK_PERMIT_MAX_LIFETIME_SECONDS = 86_400


class InvalidWorkPermitError(InvalidTokenError):
    """A work permit could not be verified, for the reason in `.reason`."""

    def __init__(self, reason: VerificationFailureReason) -> None:
        super().__init__(reason, "work permit is not valid")


class WorkPermitSigningError(Exception):
    """Issuance refused its inputs, or signing failed.

    No cause is chained, so nothing about the key or the inputs leaks through
    the traceback.
    """

    def __init__(self) -> None:
        super().__init__("work permit signing failed")


def isStrictInt(value: object) -> bool:
    """An `int` and not a `bool`: JSON `true` is not a time or a count."""
    return isinstance(value, int) and not isinstance(value, bool)


def parseCanonicalUuid(rawValue: str) -> uuid.UUID:
    """A UUID claim in its canonical lowercase form, else `INVALID_CLAIMS`."""
    try:
        parsedValue = uuid.UUID(rawValue)
    except (ValueError, AttributeError, TypeError):
        raise InvalidWorkPermitError(
            VerificationFailureReason.INVALID_CLAIMS
        ) from None
    if str(parsedValue) != rawValue:
        raise InvalidWorkPermitError(VerificationFailureReason.INVALID_CLAIMS)
    return parsedValue


def encodeWorkPermit(
    claims: Mapping[str, Any],
    privateKey: Ed25519PrivateKey,
    *,
    keyHeaders: Mapping[str, str],
) -> str:
    """Sign `claims` as a work permit with `privateKey`.

    The protected header is `alg` `EdDSA`, `typ` `WORK_PERMIT_TOKEN_TYPE`, and
    `keyHeaders`: the members that name the signing key, `kid` (and User
    Manager's `key_version`). `keyHeaders` may not set `alg` or `typ`.
    """
    if not isinstance(privateKey, Ed25519PrivateKey):
        raise WorkPermitSigningError()
    if "alg" in keyHeaders or "typ" in keyHeaders:
        raise WorkPermitSigningError()
    try:
        token = jwt.encode(
            dict(claims),
            privateKey,
            algorithm="EdDSA",
            headers={
                "alg": "EdDSA",
                "typ": WORK_PERMIT_TOKEN_TYPE,
                **keyHeaders,
            },
        )
    except Exception:
        raise WorkPermitSigningError() from None
    if not isinstance(token, str):
        raise WorkPermitSigningError()
    return token


@dataclass(frozen=True)
class DecodedWorkPermit:
    """A permit whose header and signature checked; its claims are unjudged."""

    header: dict[str, Any]
    claims: dict[str, Any]


def decodeWorkPermit(
    token: str,
    *,
    requiredHeaderNames: frozenset[str],
    selectKey: Callable[[dict[str, Any]], Ed25519PublicKey | None],
) -> DecodedWorkPermit:
    """Decode `token` and check its signature; the claims are the caller's.

    In order: the size limit and three non-empty segments
    (`MALFORMED_TOKEN`, `TOKEN_TOO_LARGE`); the header, whose member set must
    equal `requiredHeaderNames` and whose `alg` and `typ` must be this format's
    (`INVALID_HEADER`); `selectKey(header)`, which validates the key-naming
    members -- raising `InvalidWorkPermitError(INVALID_HEADER)` for a
    malformed one -- and returns the public key they name, or `None` for no
    such key (`UNKNOWN_KEY`); the signature (`INVALID_SIGNATURE`); the claims
    segment as a strict JSON object (`INVALID_CLAIMS`).
    """
    headerSegment, payloadSegment, signatureSegment = _splitToken(token)
    header = decodeJsonObject(
        headerSegment,
        VerificationFailureReason.INVALID_HEADER,
        InvalidWorkPermitError,
    )
    if set(header) != requiredHeaderNames:
        raise InvalidWorkPermitError(VerificationFailureReason.INVALID_HEADER)
    if (
        header.get("alg") != "EdDSA"
        or header.get("typ") != WORK_PERMIT_TOKEN_TYPE
    ):
        raise InvalidWorkPermitError(VerificationFailureReason.INVALID_HEADER)

    publicKey = selectKey(header)
    if not isinstance(publicKey, Ed25519PublicKey):
        raise InvalidWorkPermitError(VerificationFailureReason.UNKNOWN_KEY)

    signature = decodeBase64url(
        signatureSegment,
        VerificationFailureReason.INVALID_SIGNATURE,
        InvalidWorkPermitError,
    )
    if len(signature) != 64:
        raise InvalidWorkPermitError(VerificationFailureReason.INVALID_SIGNATURE)
    try:
        publicKey.verify(
            signature,
            f"{headerSegment}.{payloadSegment}".encode("ascii"),
        )
    except (InvalidSignature, ValueError):
        raise InvalidWorkPermitError(
            VerificationFailureReason.INVALID_SIGNATURE
        ) from None

    claims = decodeJsonObject(
        payloadSegment,
        VerificationFailureReason.INVALID_CLAIMS,
        InvalidWorkPermitError,
    )
    return DecodedWorkPermit(header=header, claims=claims)


def validatePermitTimes(claims: Mapping[str, Any], *, nowUnix: int) -> tuple[int, int]:
    """`(iat, exp)`, judged against `nowUnix` with the 60-second skew.

    A non-integer time is a malformed claim (`INVALID_CLAIMS`), as in the
    token verifiers; `INVALID_TIME` is reserved for an integer outside the
    window or a lifetime above `WORK_PERMIT_MAX_LIFETIME_SECONDS`.
    """
    issuedAtUnix = claims["iat"]
    expiresAtUnix = claims["exp"]
    if not isStrictInt(issuedAtUnix) or not isStrictInt(expiresAtUnix):
        raise InvalidWorkPermitError(VerificationFailureReason.INVALID_CLAIMS)
    if (
        expiresAtUnix <= issuedAtUnix
        or expiresAtUnix - issuedAtUnix > WORK_PERMIT_MAX_LIFETIME_SECONDS
        or issuedAtUnix > nowUnix + MAX_CLOCK_SKEW_SECONDS
        or nowUnix > expiresAtUnix + MAX_CLOCK_SKEW_SECONDS
    ):
        raise InvalidWorkPermitError(VerificationFailureReason.INVALID_TIME)
    return issuedAtUnix, expiresAtUnix


def _splitToken(token: str) -> tuple[str, str, str]:
    if not isinstance(token, str):
        raise InvalidWorkPermitError(VerificationFailureReason.MALFORMED_TOKEN)
    try:
        tokenBytes = token.encode("ascii")
    except UnicodeEncodeError:
        raise InvalidWorkPermitError(
            VerificationFailureReason.MALFORMED_TOKEN
        ) from None
    if len(tokenBytes) > MAX_TOKEN_BYTES:
        raise InvalidWorkPermitError(VerificationFailureReason.TOKEN_TOO_LARGE)
    segments = token.split(".")
    if len(segments) != 3 or any(not segment for segment in segments):
        raise InvalidWorkPermitError(VerificationFailureReason.MALFORMED_TOKEN)
    return segments[0], segments[1], segments[2]
