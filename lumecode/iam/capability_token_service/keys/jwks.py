"""The Capability Token Service JWK shape (CTS design §7).

One entry per signing key, exactly `{alg, crv, kid, kty, use, x}`, with `kid`
the RFC 7638 thumbprint of `x`. There is no `key_version`: the capability token
header carries none, so it would prove nothing to a verifier, and a staged key
has no Secret Manager version until it is promoted. This is why the module
follows `user_manager/tokens/jwks.py` without depending on it -- that module,
and the user-token verifier it builds on, require `key_version`.

The JWKS rendered here is read by the Security Controller, through the CTS
client (CTS design §9), whose `parseVerificationKeys` is built on the parser
here; the parser accepts nothing this module's own renderer would not produce.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.common.jose_codec import (
    decodeBase64url,
    encodeBase64url,
    rejectDuplicateMembers,
    rejectJsonConstant,
)
from lumecode.iam.common.token_contract import deriveEd25519KeyId

__all__ = [
    "CapabilityPublicJwk",
    "createCapabilityPublicJwk",
    "parseCapabilityJwks",
    "parseCapabilityPublicJwk",
    "renderCapabilityJwks",
]

_FIXED_MEMBERS = {
    "alg": "EdDSA",
    "crv": "Ed25519",
    "kty": "OKP",
    "use": "sig",
}
_MEMBER_NAMES = frozenset({*_FIXED_MEMBERS, "kid", "x"})
_ED25519_PUBLIC_KEY_BYTES = 32


@dataclass(frozen=True)
class CapabilityPublicJwk:
    """One published key: its thumbprint and its raw public bytes, base64url."""

    keyId: str
    publicX: str

    def toDictionary(self) -> dict[str, str]:
        return {
            "alg": "EdDSA",
            "crv": "Ed25519",
            "kid": self.keyId,
            "kty": "OKP",
            "use": "sig",
            "x": self.publicX,
        }


def createCapabilityPublicJwk(publicKey: Ed25519PublicKey) -> CapabilityPublicJwk:
    publicX = encodeBase64url(publicKey.public_bytes_raw())
    return CapabilityPublicJwk(keyId=deriveEd25519KeyId(publicX), publicX=publicX)


def _invalidJwk(_reason: object) -> ValueError:
    return ValueError("Capability Token public JWK is not valid")


def parseCapabilityPublicJwk(raw: Mapping[str, object]) -> CapabilityPublicJwk:
    """Accept exactly the entry `toDictionary` renders, and nothing else."""
    if not isinstance(raw, Mapping) or set(raw) != _MEMBER_NAMES:
        raise _invalidJwk(None)
    for name, value in _FIXED_MEMBERS.items():
        if not isinstance(raw[name], str) or raw[name] != value:
            raise _invalidJwk(None)
    publicX = raw["x"]
    keyId = raw["kid"]
    if not isinstance(publicX, str) or not isinstance(keyId, str):
        raise _invalidJwk(None)
    publicBytes = decodeBase64url(publicX, None, _invalidJwk)
    if len(publicBytes) != _ED25519_PUBLIC_KEY_BYTES:
        raise _invalidJwk(None)
    if deriveEd25519KeyId(publicX) != keyId:
        raise _invalidJwk(None)
    return CapabilityPublicJwk(keyId=keyId, publicX=publicX)


def parseCapabilityJwks(raw: str) -> list[CapabilityPublicJwk]:
    """Parse `{"keys": [...]}`, strictly; a repeated `kid` is refused.

    The entries are returned in document order.
    """
    if not isinstance(raw, str):
        raise ValueError("Capability Token JWKS is not text")
    try:
        document = json.loads(
            raw,
            object_pairs_hook=rejectDuplicateMembers,
            parse_constant=rejectJsonConstant,
        )
    except ValueError:
        # `DuplicateJsonMemberError` and `JSONDecodeError` are both
        # `ValueError`s; the message is this module's.
        raise ValueError("Capability Token JWKS is not valid JSON") from None
    if (
        not isinstance(document, dict)
        or set(document) != {"keys"}
        or not isinstance(document["keys"], list)
    ):
        raise ValueError('Capability Token JWKS is not exactly {"keys": [...]}')
    result: list[CapabilityPublicJwk] = []
    seenKeyIds: set[str] = set()
    for entry in document["keys"]:
        jwk = parseCapabilityPublicJwk(entry)
        if jwk.keyId in seenKeyIds:
            raise ValueError(
                f"Capability Token JWKS repeats kid {jwk.keyId}; a kid selects "
                f"exactly one key"
            )
        seenKeyIds.add(jwk.keyId)
        result.append(jwk)
    return result


def renderCapabilityJwks(jwks: Sequence[CapabilityPublicJwk]) -> str:
    return json.dumps(
        {
            "keys": [
                jwk.toDictionary()
                for jwk in sorted(jwks, key=lambda jwk: jwk.keyId)
            ]
        },
        sort_keys=True,
        separators=(",", ":"),
    )
