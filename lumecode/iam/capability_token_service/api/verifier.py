"""Verify job capability tokens against the cached CTS keys (CTS design §9).

Two verifiers share one key path: `CachedCapabilityTokenVerifier` verifies the
launch form for the Security Controller, and `CachedClusterCapabilityVerifier`
the reusable cluster capability (identity design §4.2) for `cluster-api`, one
cluster and one required action per call. Each reads the token's `kid`, then
the cache's keys as below, then calls the library's verifier for its form.

`CachedCapabilityTokenVerifier.async_verify` reads the token's `kid`, forces
one refresh of the `CapabilityKeyCache` when the `kid` is not held (rate
limited by the cache to one per `UNKNOWN_KID_REFRESH_COOLDOWN_SECONDS`), then
calls `verifyJobCapabilityToken` with the cache's mapping. A forced refresh
whose fetch failed raises `CapabilityKeysUnavailableError` (retryable); a
`kid` still unknown after a refresh that ran, or inside the cooldown, fails
inside the library, as `UNKNOWN_KEY`.

`self._cache.keys()` itself raises `CapabilityKeysUnavailableError` before the
cache's first successful fetch and once its held set is at least
`CAPABILITY_KEYS_MAX_AGE_SECONDS` old (fail closed). That is the same error the
Security Controller answers as a retryable `UNAVAILABLE`, never
`REJECTED_TOKEN`, and no forced refresh runs for it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.capability_token_service.api.key_cache import (
    CapabilityKeyCache,
    CapabilityKeysUnavailableError,
    ForcedRefresh,
)
from lumecode.iam.job_capability_tokens.contract import (
    CapabilityTokenVerifierConfig,
    VerifiedClusterCapability,
    VerifiedJobCapability,
)
from lumecode.iam.job_capability_tokens.verifier import (
    readJobCapabilityKeyReference,
    verifyClusterCapabilityToken,
    verifyJobCapabilityToken,
)

__all__ = ["CachedCapabilityTokenVerifier", "CachedClusterCapabilityVerifier"]


async def _async_keysForToken(
    cache: CapabilityKeyCache, token: str
) -> Mapping[str, Ed25519PublicKey]:
    """The key set to verify `token` against, refreshed once for an unknown `kid`."""
    # Structural read first: a malformed token never touches the cache.
    kid = readJobCapabilityKeyReference(token)
    keys = cache.keys()
    if kid not in keys:
        outcome = await cache.async_refreshForUnknownKeyId(kid)
        if outcome is ForcedRefresh.RAN_FAILED:
            # CTS was unreachable: the key may well be published, so this
            # is retryable, not the token's fault.
            raise CapabilityKeysUnavailableError(
                "the forced refresh of the capability verification keys failed"
            )
        keys = cache.keys()
    return keys


class CachedCapabilityTokenVerifier:
    def __init__(
        self, *, cache: CapabilityKeyCache, clock: Callable[[], int]
    ) -> None:
        """`clock` returns the current Unix time in whole seconds."""
        self._cache = cache
        self._clock = clock

    async def async_verify(
        self, token: str, *, config: CapabilityTokenVerifierConfig
    ) -> VerifiedJobCapability:
        keys = await _async_keysForToken(self._cache, token)
        return verifyJobCapabilityToken(
            token, verification_keys=keys, nowUnix=self._clock(), config=config
        )


class CachedClusterCapabilityVerifier:
    """The reusable cluster capability, verified for one cluster.

    `async_verify` raises what `verifyClusterCapabilityToken` raises -- an
    `InvalidCapabilityTokenError` whose reason is `ACTION_NOT_GRANTED` only for
    a token that verified in every other respect -- and
    `CapabilityKeysUnavailableError` exactly as the launch verifier does.
    """

    def __init__(
        self,
        *,
        cache: CapabilityKeyCache,
        clock: Callable[[], int],
        cluster_id: uuid.UUID,
        issuer: str,
    ) -> None:
        """`clock` returns the current Unix time in whole seconds; `cluster_id`
        is the verifier's own cluster, which the token's `cluster_id` and `aud`
        must both name."""
        if not isinstance(cluster_id, uuid.UUID):
            raise ValueError("cluster_id must be a uuid.UUID")
        self._cache = cache
        self._clock = clock
        self._clusterId = cluster_id
        self._issuer = issuer

    async def async_verify(
        self, token: str, *, required_action: str
    ) -> VerifiedClusterCapability:
        keys = await _async_keysForToken(self._cache, token)
        return verifyClusterCapabilityToken(
            token,
            verification_keys=keys,
            expected_cluster_id=self._clusterId,
            required_action=required_action,
            now_unix=self._clock(),
            issuer=self._issuer,
        )
