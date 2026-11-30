"""The Capability Token Service HTTPS API surface, as its callers see it.

The one code location for the routes and JSON bodies of CTS design §8: the
client in `client.py` speaks them, and `auth-ctsapi` serves them. There is
deliberately no network code here and no `httpx`.

Encoding rules, so both sides can be written from this file alone:

- the mint request is `{"cluster_id": <canonical UUID>, "submission_hash":
  <64 lowercase hex>, "service_principals": [<principal>, ...]}`, sent with
  the user token as `Authorization: Basic <base64("_token:" + token)>` (HTTP
  token transport design §2; `auth-ctsapi` also still reads `Bearer`);
- the reusable mint request is `{"cluster_id": <canonical UUID>, "actions":
  [<action>, ...]}` to `POST /v1/cluster-capability-tokens`, with the same
  credential; its `200` is the launch mint's;
- a mint `200` is exactly `{"token", "token_id", "expires_at"}`, `token_id`
  a canonical UUID and `expires_at` an ISO 8601 timestamp with an offset (a
  naive timestamp is refused rather than guessed);
- `GET /v1/jwks` answers the JWKS of CTS design §7, parsed here with the same
  strict reader `keys/jwks.py` renders for: every `kid` the RFC 7638
  thumbprint of its `x`, no `kid` repeated;
- every non-2xx body is `{"code": "<CODE>", "message": "<detail>"}` (§10);
- every JSON body is read by `parseJsonObject`: a repeated member or a
  `NaN`/`Infinity` constant is refused, as the JWKS reader refuses them.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any
import json
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.capability_token_service.keys.jwks import parseCapabilityJwks
from lumecode.iam.common.jose_codec import (
    decodeBase64url,
    rejectDuplicateMembers,
    rejectJsonConstant,
)

__all__ = [
    "CLUSTER_MINT_PATH",
    "HEALTH_PATH",
    "JWKS_PATH",
    "MINT_PATH",
    "CtsApiError",
    "CtsApiRefusal",
    "MintClusterCapabilityTokenRequest",
    "MintJobCapabilityTokenRequest",
    "MintedJobCapabilityToken",
    "TransientCtsApiError",
    "parseJsonObject",
    "parseMintedJobCapabilityToken",
    "parseVerificationKeys",
]

MINT_PATH = "/v1/job-capability-tokens"
CLUSTER_MINT_PATH = "/v1/cluster-capability-tokens"
JWKS_PATH = "/v1/jwks"
HEALTH_PATH = "/health"

_MINTED_TOKEN_KEYS = frozenset({"token", "token_id", "expires_at"})


@dataclass(frozen=True)
class MintJobCapabilityTokenRequest:
    """The body of `POST /v1/job-capability-tokens` (CTS design §8)."""

    cluster_id: uuid.UUID
    submission_hash: str
    service_principals: tuple[str, ...]

    def toJson(self) -> dict[str, Any]:
        return {
            "cluster_id": str(self.cluster_id),
            "submission_hash": self.submission_hash,
            "service_principals": list(self.service_principals),
        }


@dataclass(frozen=True)
class MintClusterCapabilityTokenRequest:
    """The body of `POST /v1/cluster-capability-tokens` (CTS design §8)."""

    cluster_id: uuid.UUID
    actions: tuple[str, ...]

    def toJson(self) -> dict[str, Any]:
        return {"cluster_id": str(self.cluster_id), "actions": list(self.actions)}


@dataclass(frozen=True)
class MintedJobCapabilityToken:
    """A mint `200`: the compact JWS, its `jti`, and when it expires."""

    token: str
    token_id: uuid.UUID
    expires_at: datetime

    def __repr__(self) -> str:
        # The token is a bearer credential; keep it out of any log line that
        # formats this value.
        return (
            f"MintedJobCapabilityToken(token=<redacted>, token_id={self.token_id}, "
            f"expires_at={self.expires_at.isoformat()})"
        )


class CtsApiError(Exception):
    """A CTS API call failed.

    `status_code` is the HTTP status, or `0` when no response arrived (a
    timeout, a refused connection, a broken connection). `code` is the body's
    `code` (CTS design §10) where there was one.
    """

    def __init__(self, *, status_code: int, code: str, message: str) -> None:
        super().__init__(f"{code} (HTTP {status_code}): {message}")
        self.status_code = status_code
        self.code = code
        self.message = message


class TransientCtsApiError(CtsApiError):
    """Any `5xx`, `408` or `429`, a timeout, or a connect or protocol error.

    Retrying is safe: both routes are idempotent (a mint retried yields a
    second token for the same submission, never a different capability).
    """


class CtsApiRefusal(CtsApiError):
    """Any other non-2xx, or a `200` whose body is not the §8 shape."""


def parseJsonObject(text: str) -> dict[str, Any]:
    """A JSON object, strictly: a `ValueError` on a repeated member, a
    `NaN`/`Infinity` constant, non-JSON, or a value that is not an object.

    The same hooks the JWKS reader uses, so every CTS body is read alike.
    """
    value = json.loads(
        text,
        object_pairs_hook=rejectDuplicateMembers,
        parse_constant=rejectJsonConstant,
    )
    if not isinstance(value, dict):
        raise ValueError("the body is not a JSON object")
    return value


def parseMintedJobCapabilityToken(body: Mapping[str, Any]) -> MintedJobCapabilityToken:
    """Accept exactly the §8 mint body; a `ValueError` otherwise."""
    if not isinstance(body, Mapping) or set(body) != _MINTED_TOKEN_KEYS:
        raise ValueError(
            "mint response is not exactly {token, token_id, expires_at}"
        )
    token = body["token"]
    if not isinstance(token, str) or not token:
        raise ValueError("mint response token is not a non-empty string")
    rawTokenId = body["token_id"]
    if not isinstance(rawTokenId, str):
        raise ValueError("mint response token_id is not a string")
    try:
        tokenId = uuid.UUID(rawTokenId)
    except ValueError:
        raise ValueError("mint response token_id is not a UUID") from None
    if str(tokenId) != rawTokenId:
        raise ValueError("mint response token_id is not a canonical UUID")
    rawExpiresAt = body["expires_at"]
    if not isinstance(rawExpiresAt, str):
        raise ValueError("mint response expires_at is not a string")
    try:
        expiresAt = datetime.fromisoformat(rawExpiresAt)
    except ValueError:
        raise ValueError("mint response expires_at is not ISO 8601") from None
    if expiresAt.tzinfo is None or expiresAt.tzinfo.utcoffset(expiresAt) is None:
        raise ValueError(
            f"mint response expires_at carries no offset: {rawExpiresAt!r}"
        )
    return MintedJobCapabilityToken(
        token=token, token_id=tokenId, expires_at=expiresAt
    )


def _invalidKey(_reason: object) -> ValueError:
    return ValueError("Capability Token JWKS key is not valid base64url")


def parseVerificationKeys(jwks_json: str) -> Mapping[str, Ed25519PublicKey]:
    """`kid` to public key, from the JWKS text; a `ValueError` if refused.

    `parseCapabilityJwks` refuses a `kid` that is not the thumbprint of its
    `x` and a repeated `kid`; an empty set is refused here, because a reader
    that installed it would refuse every token.
    """
    jwks = parseCapabilityJwks(jwks_json)
    if not jwks:
        raise ValueError("Capability Token JWKS has no keys")
    return {
        jwk.keyId: Ed25519PublicKey.from_public_bytes(
            decodeBase64url(jwk.publicX, None, _invalidKey)
        )
        for jwk in jwks
    }
