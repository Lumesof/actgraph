"""Tests for `CachedCapabilityTokenVerifier` and `CachedClusterCapabilityVerifier`,
the full cluster-side path.

Real tokens minted by `mintJobCapabilityToken` and `mintClusterCapabilityToken`
under real keys; the keys the
verifier trusts reach it the way they reach a Security Controller: a FastAPI
frontend renders the JWKS with `keys/jwks.py`, the real `HttpxCtsApiClient`
fetches it (through `httpx.ASGITransport`), and the real `CapabilityKeyCache`
holds it. `monotonic` and `clock` are injected.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional
from unittest import IsolatedAsyncioTestCase
import asyncio
import logging
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response
import httpx

from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.contract import JWKS_PATH
from lumecode.iam.capability_token_service.api.key_cache import (
    CapabilityKeyCache,
    CapabilityKeysUnavailableError,
)
from lumecode.iam.capability_token_service.api.verifier import (
    CachedCapabilityTokenVerifier,
    CachedClusterCapabilityVerifier,
)
from lumecode.iam.capability_token_service.keys.jwks import (
    createCapabilityPublicJwk,
    renderCapabilityJwks,
)
from lumecode.iam.job_capability_tokens.contract import (
    CLUSTER_READ,
    JOBS_CANCEL,
    JOBS_READ,
    CapabilityTokenVerifierConfig,
    InvalidCapabilityTokenError,
    VerificationFailureReason,
    parseServicePrincipal,
)
from lumecode.iam.job_capability_tokens.minter import (
    mintClusterCapabilityToken,
    mintJobCapabilityToken,
)
from lumecode.iam.common.testing.token_env_fixture import TEST_ISSUER

_BASE_URL = "http://localhost"
_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")
_USER_ID = uuid.UUID("e7b43f3e-bb4d-4c9f-8965-72af781334ad")
_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_PRINCIPALS = (
    f"service:trainer@{_ORGANIZATION_ID}-workloads.lumesof.dev",
    f"service:reporter@{_ORGANIZATION_ID}-workloads.lumesof.dev",
)
_SUBMISSION_HASH = "0123456789abcdef" * 4
_NOW_UNIX = int(datetime(2026, 10, 8, 12, 0, tzinfo=timezone.utc).timestamp())
_CONFIG = CapabilityTokenVerifierConfig(expected_cluster_id=_CLUSTER_ID, issuer=TEST_ISSUER)


class _JwksFrontend:
    def __init__(self) -> None:
        self.publishedKeys: list[Ed25519PublicKey] = []
        self.failing = False
        self.requestCount = 0
        # When set, each request signals `entered` and waits on `gate`.
        self.gate: Optional[asyncio.Event] = None
        self.entered = asyncio.Event()
        self.app = FastAPI()
        self.app.add_api_route(JWKS_PATH, self._jwks, methods=["GET"])

    async def _jwks(self) -> Response:
        self.requestCount += 1
        self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.failing:
            return JSONResponse({"code": "UNAVAILABLE", "message": "down"}, 503)
        return Response(
            content=renderCapabilityJwks(
                [createCapabilityPublicJwk(key) for key in self.publishedKeys]
            ),
            media_type="application/json",
        )


class _Clock:
    def __init__(self) -> None:
        self.now = 5000.0

    def __call__(self) -> float:
        return self.now


def _mint(signingKey: Ed25519PrivateKey) -> str:
    return mintJobCapabilityToken(
        signing_key=signingKey,
        user_id=_USER_ID,
        cluster_id=_CLUSTER_ID,
        submission_hash=_SUBMISSION_HASH,
        service_principals=_PRINCIPALS,
        now_unix=_NOW_UNIX,
        issuer=TEST_ISSUER,
    ).token


class CachedCapabilityTokenVerifierTest(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.liveKey = Ed25519PrivateKey.generate()
        self.frontend = _JwksFrontend()
        self.frontend.publishedKeys.append(self.liveKey.public_key())
        self.client = HttpxCtsApiClient(
            base_url=_BASE_URL,
            client=httpx.AsyncClient(
                transport=httpx.ASGITransport(app=self.frontend.app),
                base_url=_BASE_URL,
            ),
        )
        self.monotonic = _Clock()
        self.cache = CapabilityKeyCache(
            fetch_keys=self.client.async_getVerificationKeys,
            monotonic=self.monotonic,
        )
        self.verifier = CachedCapabilityTokenVerifier(
            cache=self.cache, clock=lambda: _NOW_UNIX
        )

    async def asyncTearDown(self) -> None:
        # The owner's order: the cache first, then the client it fetches through.
        await self.cache.async_close()
        await self.client.async_close()

    async def test_tokenUnderACachedKeyVerifiesWithTheMintedClaims(self) -> None:
        self.assertTrue(await self.cache.async_start())
        verified = await self.verifier.async_verify(
            _mint(self.liveKey), config=_CONFIG
        )
        self.assertEqual(verified.user_id, _USER_ID)
        self.assertEqual(verified.cluster_id, _CLUSTER_ID)
        self.assertEqual(verified.submission_hash, _SUBMISSION_HASH)
        self.assertEqual(
            verified.service_principals,
            frozenset(parseServicePrincipal(entry) for entry in _PRINCIPALS),
        )
        self.assertEqual(
            verified.keyId, createCapabilityPublicJwk(self.liveKey.public_key()).keyId
        )
        # The start only: no forced refresh.
        self.assertEqual(self.cache.refreshCount, 1)

    async def test_keyAddedAfterTheLastRefreshVerifiesAfterOneForcedRefresh(
        self,
    ) -> None:
        self.assertTrue(await self.cache.async_start())
        # Rotation publishes a key the cache has not seen yet, and a token is
        # minted under it before the next periodic refresh.
        newKey = Ed25519PrivateKey.generate()
        self.frontend.publishedKeys.append(newKey.public_key())
        verified = await self.verifier.async_verify(_mint(newKey), config=_CONFIG)
        self.assertEqual(verified.user_id, _USER_ID)
        self.assertEqual(self.cache.refreshCount, 2)
        self.assertEqual(self.frontend.requestCount, 2)

    async def test_neverPublishedKeyFailsUnknownKeyAfterOneForcedRefresh(
        self,
    ) -> None:
        self.assertTrue(await self.cache.async_start())
        with self.assertRaises(InvalidCapabilityTokenError) as caught:
            await self.verifier.async_verify(
                _mint(Ed25519PrivateKey.generate()), config=_CONFIG
            )
        self.assertIs(caught.exception.reason, VerificationFailureReason.UNKNOWN_KEY)
        self.assertEqual(self.cache.refreshCount, 2)
        self.assertEqual(self.frontend.requestCount, 2)

        # A second unknown kid within the cooldown fails without a fetch.
        self.monotonic.now += 30
        with self.assertRaises(InvalidCapabilityTokenError) as caught:
            await self.verifier.async_verify(
                _mint(Ed25519PrivateKey.generate()), config=_CONFIG
            )
        self.assertIs(caught.exception.reason, VerificationFailureReason.UNKNOWN_KEY)
        self.assertEqual(self.frontend.requestCount, 2)
        self.assertEqual(self.cache.refreshCount, 2)

    async def test_concurrentVerifiesOfANewKidShareOneForcedFetch(self) -> None:
        self.assertTrue(await self.cache.async_start())
        startCount = self.cache.refreshCount
        newKey = Ed25519PrivateKey.generate()
        self.frontend.publishedKeys.append(newKey.public_key())
        # Hold the forced fetch open until both verifies are waiting.
        self.frontend.gate = asyncio.Event()
        self.frontend.entered.clear()
        first = asyncio.create_task(
            self.verifier.async_verify(_mint(newKey), config=_CONFIG)
        )
        await self.frontend.entered.wait()
        second = asyncio.create_task(
            self.verifier.async_verify(_mint(newKey), config=_CONFIG)
        )
        await asyncio.sleep(0)
        self.assertFalse(second.done())
        self.frontend.gate.set()
        verified = await asyncio.gather(first, second)
        self.assertEqual([entry.user_id for entry in verified], [_USER_ID, _USER_ID])
        # One forced fetch for both: the start plus one.
        self.assertEqual(self.frontend.requestCount, 2)
        self.assertEqual(self.cache.refreshCount - startCount, 1)

    async def test_failedForcedRefreshRaisesKeysUnavailable(self) -> None:
        self.assertTrue(await self.cache.async_start())
        newKey = Ed25519PrivateKey.generate()
        self.frontend.publishedKeys.append(newKey.public_key())
        self.frontend.failing = True
        with self.assertRaises(CapabilityKeysUnavailableError):
            await self.verifier.async_verify(_mint(newKey), config=_CONFIG)
        self.assertEqual(self.frontend.requestCount, 2)
        # A token under a held key still verifies from the last good set.
        verified = await self.verifier.async_verify(
            _mint(self.liveKey), config=_CONFIG
        )
        self.assertEqual(verified.user_id, _USER_ID)

    async def test_beforeTheFirstFetchKeysAreUnavailable(self) -> None:
        self.frontend.failing = True
        self.assertFalse(await self.cache.async_start())
        with self.assertRaises(CapabilityKeysUnavailableError):
            await self.verifier.async_verify(_mint(self.liveKey), config=_CONFIG)

    async def test_staleCacheRaisesKeysUnavailableWithoutAForcedRefresh(
        self,
    ) -> None:
        self.assertTrue(await self.cache.async_start())
        self.monotonic.now += 10_801
        # Neither a held kid nor an unknown one verifies, and neither fetches.
        for signingKey in (self.liveKey, Ed25519PrivateKey.generate()):
            with self.assertRaises(CapabilityKeysUnavailableError):
                await self.verifier.async_verify(_mint(signingKey), config=_CONFIG)
        self.assertEqual(self.frontend.requestCount, 1)
        self.assertEqual(self.cache.refreshCount, 1)

    async def test_malformedTokenRaisesWithoutTouchingTheCache(self) -> None:
        # No start: a cache touch would raise `CapabilityKeysUnavailableError`.
        for token in ("not-a-token", "a.b.c", ""):
            with self.subTest(token=token):
                with self.assertRaises(InvalidCapabilityTokenError):
                    await self.verifier.async_verify(token, config=_CONFIG)
        self.assertEqual(self.frontend.requestCount, 0)
        self.assertEqual(self.cache.refreshCount, 0)


def _mintCluster(
    signingKey: Ed25519PrivateKey,
    *,
    actions: tuple[str, ...] = (JOBS_READ,),
    clusterId: uuid.UUID = _CLUSTER_ID,
) -> str:
    return mintClusterCapabilityToken(
        signing_key=signingKey,
        user_id=_USER_ID,
        cluster_id=clusterId,
        actions=actions,
        now_unix=_NOW_UNIX,
        not_after_unix=_NOW_UNIX + 7200,
        issuer=TEST_ISSUER,
    ).token


class CachedClusterCapabilityVerifierTest(IsolatedAsyncioTestCase):
    """The reusable form through the same frontend, client and cache."""

    async def asyncSetUp(self) -> None:
        self.liveKey = Ed25519PrivateKey.generate()
        self.frontend = _JwksFrontend()
        self.frontend.publishedKeys.append(self.liveKey.public_key())
        self.client = HttpxCtsApiClient(
            base_url=_BASE_URL,
            client=httpx.AsyncClient(
                transport=httpx.ASGITransport(app=self.frontend.app),
                base_url=_BASE_URL,
            ),
        )
        self.cache = CapabilityKeyCache(
            fetch_keys=self.client.async_getVerificationKeys, monotonic=_Clock()
        )
        self.verifier = CachedClusterCapabilityVerifier(
            cache=self.cache, clock=lambda: _NOW_UNIX, cluster_id=_CLUSTER_ID,
            issuer=TEST_ISSUER,
        )

    async def asyncTearDown(self) -> None:
        await self.cache.async_close()
        await self.client.async_close()

    async def test_aGrantedActionVerifiesWithTheMintedClaims(self) -> None:
        self.assertTrue(await self.cache.async_start())
        verified = await self.verifier.async_verify(
            _mintCluster(self.liveKey, actions=(JOBS_READ, CLUSTER_READ)),
            required_action=CLUSTER_READ,
        )
        self.assertEqual(verified.user_id, _USER_ID)
        self.assertEqual(verified.cluster_id, _CLUSTER_ID)
        self.assertEqual(verified.actions, frozenset((JOBS_READ, CLUSTER_READ)))

    async def test_aMissingActionIsActionNotGranted(self) -> None:
        self.assertTrue(await self.cache.async_start())
        with self.assertRaises(InvalidCapabilityTokenError) as caught:
            await self.verifier.async_verify(
                _mintCluster(self.liveKey, actions=(JOBS_READ,)),
                required_action=JOBS_CANCEL,
            )
        self.assertIs(
            caught.exception.reason, VerificationFailureReason.ACTION_NOT_GRANTED
        )

    async def test_anotherClustersTokenAndALaunchTokenAreUnverifiable(self) -> None:
        self.assertTrue(await self.cache.async_start())
        for label, token in (
            ("another cluster", _mintCluster(self.liveKey, clusterId=uuid.uuid4())),
            ("a launch token", _mint(self.liveKey)),
        ):
            with self.subTest(case=label):
                with self.assertRaises(InvalidCapabilityTokenError) as caught:
                    await self.verifier.async_verify(token, required_action=JOBS_READ)
                self.assertIs(
                    caught.exception.reason, VerificationFailureReason.INVALID_CLAIMS
                )

    async def test_aNewKeyVerifiesAfterOneForcedRefresh(self) -> None:
        self.assertTrue(await self.cache.async_start())
        newKey = Ed25519PrivateKey.generate()
        self.frontend.publishedKeys.append(newKey.public_key())
        verified = await self.verifier.async_verify(
            _mintCluster(newKey), required_action=JOBS_READ
        )
        self.assertEqual(verified.user_id, _USER_ID)
        self.assertEqual(self.frontend.requestCount, 2)

    def test_theVerifierHasNoIssuerDefault(self) -> None:
        # Unified design §4.5: the capability issuer is configured, never defaulted.
        with self.assertRaises(TypeError):
            CachedClusterCapabilityVerifier(
                cache=self.cache, clock=lambda: _NOW_UNIX, cluster_id=_CLUSTER_ID
            )

    async def test_aVerifierOfAnotherIssuerRefusesTheToken(self) -> None:
        # `async_verify` checks the token's `iss` against this verifier's own
        # issuer, not the token library's default.
        self.assertTrue(await self.cache.async_start())
        foreign = CachedClusterCapabilityVerifier(
            cache=self.cache, clock=lambda: _NOW_UNIX, cluster_id=_CLUSTER_ID,
            issuer="https://cts.example.com",
        )
        with self.assertRaises(InvalidCapabilityTokenError) as caught:
            await foreign.async_verify(_mintCluster(self.liveKey), required_action=JOBS_READ)
        self.assertIs(caught.exception.reason, VerificationFailureReason.INVALID_CLAIMS)

    async def test_beforeTheFirstFetchKeysAreUnavailable(self) -> None:
        self.frontend.failing = True
        self.assertFalse(await self.cache.async_start())
        with self.assertRaises(CapabilityKeysUnavailableError):
            await self.verifier.async_verify(
                _mintCluster(self.liveKey), required_action=JOBS_READ
            )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
