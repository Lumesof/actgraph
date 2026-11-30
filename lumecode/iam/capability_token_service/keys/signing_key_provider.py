"""Load the Capability Token Service signing key (CTS design §7).

Follows `user_manager/tokens/signing_key_provider.py` without depending on it,
with CTS's two differences:

- **No `key_version`.** Startup and promotion match the installed overlap on
  `(kid, x)` -- `CapabilityPublicJwk` equality -- never on a Secret Manager
  version. The version `getLatestWithStableVersion` resolves is kept on
  `SigningKeyMaterial.secretVersion` for the load log line only and never
  enters a JWK.
- **The additional-keys secret is required**, because rotation depends on it:
  a new key reaches `latest` only after `cts_secrets rotate` has published
  its JWK there a rotation earlier.

**The refusal rule.** With no snapshot installed (startup), the signing key is
accepted only when its `kid` is the pinned `expectedKeyId` or its `(kid, x)` is
already among the additional keys read in the same reload. With a fresh
snapshot installed (a poll), a changed signing key is accepted only when its
`(kid, x)` is in the installed snapshot's published set. With a stale snapshot
installed (the caller says so; staleness is `keys/runtime.py`'s), the startup
rule applies again: a stale snapshot is no longer a trusted reference, and an
instance that got no CPU across a publication would otherwise refuse the
promoted key until it is retired. Secret Manager's `latest` alone therefore
never introduces a key. A refused or unreadable candidate leaves the installed
snapshot in place.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Protocol

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from google.api_core import exceptions as google_exceptions

from lumecode.iam.capability_token_service.keys.jwks import (
    CapabilityPublicJwk,
    createCapabilityPublicJwk,
    parseCapabilityJwks,
)

__all__ = [
    "CapabilitySigningKeyError",
    "CapabilitySigningKeyProvider",
    "CapabilitySigningKeyProviderConfig",
    "CapabilitySigningKeyStaleError",
    "SecretReader",
    "SigningKeyMaterial",
    "SigningKeySnapshot",
    "readSigningKey",
]

_SECRET_VERSION_RE = re.compile(r"^[1-9][0-9]*$")
_KEY_ID_RE = re.compile(r"^[A-Za-z0-9_-]{43}$")
_PRIVATE_KEY_PEM_PREFIX = "-----BEGIN PRIVATE KEY-----\n"


class SecretReader(Protocol):
    """The part of `SecretKeeper` this provider reads through."""

    def getLatestWithStableVersion(self, secretName: str) -> tuple[str, str]: ...

    def get(self, secret_name: str) -> str: ...


class CapabilitySigningKeyError(Exception):
    """The signing key could not be loaded, or was refused.

    `retriable` is true only for a Secret Manager failure a later attempt may
    not see. The message never carries key material.
    """

    def __init__(self, *, retriable: bool = False) -> None:
        super().__init__("Capability Token signing key is not valid")
        self.retriable = retriable


class CapabilitySigningKeyStaleError(CapabilitySigningKeyError):
    """The installed snapshot is at least `signingKeyMaxAgeSeconds` old.

    Raised by `keys/runtime.py`, not by the provider: staleness is the
    runtime's. Retriable, because the next successful load clears it.
    """

    def __init__(self) -> None:
        # The base fixes its own message; this one names staleness instead.
        Exception.__init__(self, "Capability Token signing-key snapshot is stale")
        self.retriable = True


@dataclass(frozen=True)
class CapabilitySigningKeyProviderConfig:
    signingKeySecretName: str
    expectedKeyId: str
    additionalPublicKeysSecretName: str

    def __post_init__(self) -> None:
        if not self.signingKeySecretName:
            raise ValueError("signingKeySecretName must be provided")
        if not self.expectedKeyId:
            raise ValueError("expectedKeyId must be provided")
        if _KEY_ID_RE.fullmatch(self.expectedKeyId) is None:
            raise ValueError("expectedKeyId must be 43 base64url characters")
        if not self.additionalPublicKeysSecretName:
            raise ValueError("additionalPublicKeysSecretName must be provided")


@dataclass(frozen=True)
class SigningKeyMaterial:
    privateKey: Ed25519PrivateKey
    publicJwk: CapabilityPublicJwk
    # The Secret Manager version read, for the load log line only.
    secretVersion: str


@dataclass(frozen=True)
class SigningKeySnapshot:
    currentKey: SigningKeyMaterial
    # The current key and the additional keys, one per `kid`, sorted by `kid`.
    publicJwks: tuple[CapabilityPublicJwk, ...]


def readSigningKey(keeper: SecretReader, secretName: str) -> SigningKeyMaterial:
    """Read and parse a signing-key secret's latest version, without the rule.

    The provider applies the refusal rule to what this returns;
    `tools/cts_secrets.py` reads the live and staged keys with it. Secret
    Manager errors propagate unchanged; every format failure is a terminal
    `CapabilitySigningKeyError`.
    """
    privatePem, secretVersion = keeper.getLatestWithStableVersion(secretName)
    if _SECRET_VERSION_RE.fullmatch(secretVersion) is None:
        raise CapabilitySigningKeyError()
    if not privatePem.startswith(_PRIVATE_KEY_PEM_PREFIX):
        raise CapabilitySigningKeyError()
    try:
        privateKey = serialization.load_pem_private_key(
            privatePem.encode("utf-8"),
            password=None,
        )
    except (TypeError, ValueError):
        raise CapabilitySigningKeyError() from None
    if not isinstance(privateKey, Ed25519PrivateKey):
        raise CapabilitySigningKeyError()
    return SigningKeyMaterial(
        privateKey=privateKey,
        publicJwk=createCapabilityPublicJwk(privateKey.public_key()),
        secretVersion=secretVersion,
    )


class CapabilitySigningKeyProvider:
    def __init__(
        self,
        *,
        secretKeeper: SecretReader,
        config: CapabilitySigningKeyProviderConfig,
    ) -> None:
        self._secretKeeper = secretKeeper
        self._config = config
        self._snapshot: SigningKeySnapshot | None = None

    def reload(self, *, installedIsStale: bool = False) -> SigningKeySnapshot:
        """Read both secrets, apply the refusal rule, and install the result.

        With no snapshot installed, or with `installedIsStale`, the candidate is
        validated as at startup: its `kid` is the pinned `expectedKeyId`, or its
        `(kid, x)` is among the additional keys read in this reload. Otherwise
        a changed key must already be in the installed snapshot's published
        set. The re-bootstrap is no weaker than startup, because it is exactly
        the rule a freshly started instance applies to the same secrets, so
        `latest` alone still cannot introduce a key.

        An unchanged candidate returns the installed snapshot itself, so a
        caller can tell "unchanged" by identity.
        """
        currentSnapshot = self._snapshot
        bootstrap = currentSnapshot is None or installedIsStale
        try:
            candidate = self._loadCandidate(bootstrap=bootstrap)
        except CapabilitySigningKeyError:
            raise
        except Exception as exc:
            raise CapabilitySigningKeyError(
                retriable=_isRetriableSecretManagerError(exc)
            ) from None
        if currentSnapshot is not None:
            if not bootstrap:
                self._validatePromotion(
                    currentSnapshot=currentSnapshot,
                    candidate=candidate,
                )
            if _snapshotsMatch(currentSnapshot, candidate):
                return currentSnapshot
        self._snapshot = candidate
        return candidate

    def getSnapshot(self) -> SigningKeySnapshot:
        if self._snapshot is None:
            raise CapabilitySigningKeyError()
        return self._snapshot

    def _loadCandidate(self, *, bootstrap: bool) -> SigningKeySnapshot:
        currentKey = readSigningKey(
            self._secretKeeper, self._config.signingKeySecretName
        )
        currentJwk = currentKey.publicJwk
        additionalPublicJwks = parseCapabilityJwks(
            self._secretKeeper.get(self._config.additionalPublicKeysSecretName)
        )
        publicJwks = [currentJwk]
        publicJwks.extend(
            jwk for jwk in additionalPublicJwks if jwk != currentJwk
        )
        if (
            bootstrap
            and currentJwk.keyId != self._config.expectedKeyId
            and currentJwk not in additionalPublicJwks
        ):
            raise CapabilitySigningKeyError()
        self._validateJwkSet(publicJwks)
        return SigningKeySnapshot(
            currentKey=currentKey,
            publicJwks=tuple(sorted(publicJwks, key=lambda jwk: jwk.keyId)),
        )

    def _validatePromotion(
        self,
        *,
        currentSnapshot: SigningKeySnapshot,
        candidate: SigningKeySnapshot,
    ) -> None:
        currentJwk = currentSnapshot.currentKey.publicJwk
        candidateJwk = candidate.currentKey.publicJwk
        if candidateJwk == currentJwk:
            return
        if candidateJwk not in currentSnapshot.publicJwks:
            raise CapabilitySigningKeyError()

    def _validateJwkSet(self, publicJwks: list[CapabilityPublicJwk]) -> None:
        seenKeyIds: set[str] = set()
        for publicJwk in publicJwks:
            if publicJwk.keyId in seenKeyIds:
                raise CapabilitySigningKeyError()
            seenKeyIds.add(publicJwk.keyId)


def _snapshotsMatch(
    left: SigningKeySnapshot,
    right: SigningKeySnapshot,
) -> bool:
    return (
        left.currentKey.publicJwk == right.currentKey.publicJwk
        and left.publicJwks == right.publicJwks
    )


def _isRetriableSecretManagerError(error: Exception) -> bool:
    return isinstance(
        error,
        (
            google_exceptions.TooManyRequests,
            google_exceptions.ResourceExhausted,
            google_exceptions.InternalServerError,
            google_exceptions.BadGateway,
            google_exceptions.ServiceUnavailable,
            google_exceptions.GatewayTimeout,
            google_exceptions.DeadlineExceeded,
            google_exceptions.RetryError,
            TimeoutError,
            ConnectionError,
        ),
    )
