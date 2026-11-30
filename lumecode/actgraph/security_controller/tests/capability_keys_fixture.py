"""A published capability key set behind the real CTS key cache and verifier.

The Security Controller verifies capability tokens through CTS's
`CachedCapabilityTokenVerifier` over a `CapabilityKeyCache` (Security
Controller design §8.6, CTS design §9). Admission tests that are not about key
discovery still go through both, real: only the fetch is in-process, a coroutine
returning whatever the test has published, so an unknown `kid` really forces a
refresh and a key published later really becomes trusted. The HTTP path is
covered by `CapabilityJwksServer`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Optional

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.capability_token_service.api.key_cache import CapabilityKeyCache
from lumecode.iam.capability_token_service.api.verifier import (
    CachedCapabilityTokenVerifier,
)

__all__ = ["InProcessCapabilityKeys"]


class InProcessCapabilityKeys:
    """`published` is the set CTS publishes; mutate it to rotate."""

    def __init__(
        self,
        *,
        clock: Callable[[], datetime],
        published: Optional[Mapping[str, Ed25519PublicKey]] = None,
    ) -> None:
        self.published: dict[str, Ed25519PublicKey] = dict(published or {})
        self.fetchCount = 0
        self.cache = CapabilityKeyCache(fetch_keys=self._async_fetch)
        self.verifier = CachedCapabilityTokenVerifier(
            cache=self.cache, clock=lambda: int(clock().timestamp())
        )

    async def async_start(self) -> None:
        """The process's first fetch; a fixture that fails it is a broken test."""
        if not await self.cache.async_start():
            raise RuntimeError(
                "the first capability key fetch failed; publish a key before "
                "starting"
            )

    async def _async_fetch(self) -> Mapping[str, Ed25519PublicKey]:
        self.fetchCount += 1
        return dict(self.published)
