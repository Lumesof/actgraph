"""Tests for `CapabilityKeyCache` fed by the real client and a real frontend.

The cache's `fetch_keys` is `HttpxCtsApiClient.async_getVerificationKeys`
against an in-process FastAPI frontend serving a JWKS rendered by
`keys/jwks.py` from real keys, through `httpx.ASGITransport`. Time is
injected: `sleep` records each wait, `monotonic` is a settable clock.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Optional
from unittest import IsolatedAsyncioTestCase
import asyncio
import logging
import unittest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response
import httpx

from lumecode.iam.capability_token_service.api import key_cache as key_cache_module
from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.contract import JWKS_PATH
from lumecode.iam.capability_token_service.api.key_cache import (
    CAPABILITY_KEYS_MAX_AGE_SECONDS,
    CAPABILITY_KEYS_REFRESH_INTERVAL_SECONDS,
    STARTUP_RETRY_INTERVAL_SECONDS,
    UNKNOWN_KID_REFRESH_COOLDOWN_SECONDS,
    CapabilityKeyCache,
    CapabilityKeysUnavailableError,
    ForcedRefresh,
)
from lumecode.iam.capability_token_service.keys.jwks import (
    createCapabilityPublicJwk,
    renderCapabilityJwks,
)

_BASE_URL = "http://localhost"


class _JwksFrontend:
    def __init__(self) -> None:
        self.publishedKeys: list[Ed25519PublicKey] = [
            Ed25519PrivateKey.generate().public_key()
        ]
        self.failing = False
        self.requestCount = 0
        # When set, each request signals `entered` and then waits on `gate`,
        # so a test can hold a fetch in flight.
        self.gate: Optional[asyncio.Event] = None
        self.entered = asyncio.Event()
        # When set, called once after the next response is rendered, so a
        # test can publish a key that response does not carry.
        self.afterRender: Optional[Callable[[], None]] = None
        self.app = FastAPI()
        self.app.add_api_route(JWKS_PATH, self._jwks, methods=["GET"])

    def keyIds(self) -> set[str]:
        return {createCapabilityPublicJwk(key).keyId for key in self.publishedKeys}

    async def _jwks(self) -> Response:
        self.requestCount += 1
        self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.failing:
            return JSONResponse({"code": "UNAVAILABLE", "message": "down"}, 503)
        content = renderCapabilityJwks(
            [createCapabilityPublicJwk(key) for key in self.publishedKeys]
        )
        if self.afterRender is not None:
            action, self.afterRender = self.afterRender, None
            action()
        return Response(content=content, media_type="application/json")


# What an unknown-kid caller passes; it must never reach a log line.
_UNTRUSTED_KID = "attacker-chosen-kid-\nINFO:forged:line"


def _keyId(key: Ed25519PublicKey) -> str:
    return createCapabilityPublicJwk(key).keyId


class _StopLoop(BaseException):
    """Raised by the scripted sleep to end the loop where the test wants."""


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class CapabilityKeyCacheTest(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.frontend = _JwksFrontend()
        self.client = HttpxCtsApiClient(
            base_url=_BASE_URL,
            client=httpx.AsyncClient(
                transport=httpx.ASGITransport(app=self.frontend.app),
                base_url=_BASE_URL,
            ),
        )
        self.sleeps: list[float] = []
        self.onSleep: list[Optional[Callable[[], None]]] = []
        self.clock = _Clock()
        self.cache = CapabilityKeyCache(
            fetch_keys=self.client.async_getVerificationKeys,
            sleep=self._sleep,
            monotonic=self.clock,
        )
        # Other caches a test builds on `self.client`; closed before it.
        self.extraCaches: list[CapabilityKeyCache] = []

    async def asyncTearDown(self) -> None:
        # A test that failed while holding a fetch open must not hang here.
        if self.frontend.gate is not None:
            self.frontend.gate.set()
        # The owner's order: caches first, then the client they fetch through.
        for cache in [self.cache, *self.extraCaches]:
            await cache.async_close()
        await self.client.async_close()

    async def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        action = self.onSleep.pop(0) if self.onSleep else None
        if action is None:
            raise _StopLoop()
        action()

    def test_constantsAreTheDesignValues(self) -> None:
        self.assertEqual(CAPABILITY_KEYS_REFRESH_INTERVAL_SECONDS, 900.0)
        self.assertEqual(STARTUP_RETRY_INTERVAL_SECONDS, 30.0)
        self.assertEqual(UNKNOWN_KID_REFRESH_COOLDOWN_SECONDS, 60.0)
        self.assertEqual(CAPABILITY_KEYS_MAX_AGE_SECONDS, 10_800.0)

    async def test_keysRaisePastTheMaxAgeUntilARefreshSucceeds(self) -> None:
        self.assertTrue(await self.cache.async_start())
        # Just short of the bound the held set is still trusted.
        self.clock.now += 10_799
        self.assertFalse(self.cache.isStale())
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        # At the bound, fail closed; no I/O.
        self.clock.now += 1
        self.assertTrue(self.cache.isStale())
        with self.assertRaises(CapabilityKeysUnavailableError) as caught:
            self.cache.keys()
        self.assertEqual(
            str(caught.exception),
            "the capability verification keys held are at least 10800 s old; no "
            "fetch has succeeded since",
        )
        self.assertEqual(self.frontend.requestCount, 1)
        # A successful refresh installs the new set and clears the staleness.
        self.frontend.publishedKeys = [Ed25519PrivateKey.generate().public_key()]
        self.assertTrue(await self.cache.async_refresh())
        self.assertFalse(self.cache.isStale())
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())

    async def test_staleErrorIsLoggedOncePerEpisode(self) -> None:
        self.assertTrue(await self.cache.async_start())
        name = key_cache_module._LOG.name
        stale = (
            f"ERROR:{name}:capability keys are stale: the held set is at least "
            f"10800 s old; verification fails closed until a refresh succeeds"
        )
        self.clock.now += 10_801
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            for _ in range(3):
                with self.assertRaises(CapabilityKeysUnavailableError):
                    self.cache.keys()
            # A success ends the episode; crossing the bound again starts one.
            self.assertTrue(await self.cache.async_refresh())
            self.cache.keys()
            self.clock.now += 10_801
            for _ in range(2):
                with self.assertRaises(CapabilityKeysUnavailableError):
                    self.cache.keys()
        self.assertEqual(
            logs.output,
            [stale, f"INFO:{name}:capability keys refreshed: 1 keys", stale],
        )

    async def test_loopFallsBackTo30sAtErrorWhileStaleThen900sAfterASuccess(
        self,
    ) -> None:
        self.assertTrue(await self.cache.async_start())

        def failPastTheBound() -> None:
            self.frontend.failing = True
            self.clock.now += 10_801

        def recover() -> None:
            self.frontend.failing = False

        # Steady refresh fails with the clock past the bound; one stale retry
        # fails; the next succeeds; then the steady cadence again.
        self.onSleep = [failPastTheBound, lambda: None, recover]
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            with self.assertRaises(_StopLoop):
                await self.cache.async_runRefreshLoop()
        name = key_cache_module._LOG.name
        failure = (
            "capability keys refresh failed: TransientCtsApiError HTTP 503 "
            "UNAVAILABLE; keeping the 1 keys held"
        )
        self.assertEqual(self.sleeps, [900.0, 30.0, 30.0, 900.0])
        self.assertEqual(
            logs.output,
            [
                # The clock passed the bound before this fetch failed, so its
                # failure logs at ERROR although a steady refresh started it.
                f"ERROR:{name}:{failure}",
                f"ERROR:{name}:capability keys are stale: the held set is at least "
                f"10800 s old; verification fails closed until a refresh succeeds",
                f"ERROR:{name}:{failure}",
                f"INFO:{name}:capability keys refreshed: 1 keys",
            ],
        )
        self.assertFalse(self.cache.isStale())
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())

    async def test_loopWakesAtTheBoundAfterAnOffPhaseInstall(self) -> None:
        sleeps: list[float] = []

        async def advancingSleep(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) == 1:
                # Half way through the first interval a forced refresh installs
                # off-phase; from then on every fetch fails.
                self.clock.now += 450
                self.assertIs(
                    await cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
                    ForcedRefresh.RAN_OK,
                )
                self.frontend.failing = True
                self.clock.now += seconds - 450
                return
            self.clock.now += seconds
            if sleeps[-2:] == [30.0, 30.0]:
                self.frontend.failing = False
            elif len(sleeps) > 2 and sleeps[-2] == 30.0 and seconds == 900.0:
                raise _StopLoop()

        cache = CapabilityKeyCache(
            fetch_keys=self.client.async_getVerificationKeys,
            sleep=advancingSleep,
            monotonic=self.clock,
        )
        self.extraCaches.append(cache)
        self.assertTrue(await cache.async_start())
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            with self.assertRaises(_StopLoop):
                await cache.async_runRefreshLoop()
        # Installed at +450, so the bound is at +11,250: twelve full intervals
        # end at +10,800, the shortened sleep ends on the bound, then 30 s.
        self.assertEqual(sleeps, [900.0] * 12 + [450.0, 30.0, 30.0, 900.0])
        name = key_cache_module._LOG.name
        failure = (
            "capability keys refresh failed: TransientCtsApiError HTTP 503 "
            "UNAVAILABLE; keeping the 1 keys held"
        )
        failures = [line for line in logs.output if "refresh failed" in line]
        self.assertEqual(
            failures,
            [f"WARNING:{name}:{failure}"] * 12 + [f"ERROR:{name}:{failure}"] * 2,
        )
        self.assertEqual(
            logs.output[-3:],
            [
                f"ERROR:{name}:capability keys are stale: the held set is at least "
                f"10800 s old; verification fails closed until a refresh succeeds",
                f"ERROR:{name}:{failure}",
                f"INFO:{name}:capability keys refreshed: 1 keys",
            ],
        )
        self.assertFalse(cache.isStale())

    async def test_refreshStartedBeforeTheBoundFailingAfterItLogsError(
        self,
    ) -> None:
        self.assertTrue(await self.cache.async_start())
        self.clock.now += 10_799
        self.frontend.failing = True
        self.frontend.gate = asyncio.Event()
        self.frontend.entered.clear()
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            # A steady refresh: its starter's level is WARNING.
            refresh = asyncio.create_task(self.cache.async_refresh())
            await self.frontend.entered.wait()
            self.clock.now += 2
            self.frontend.gate.set()
            self.assertFalse(await refresh)
        self.assertEqual(
            logs.output,
            [
                f"ERROR:{key_cache_module._LOG.name}:capability keys refresh "
                f"failed: TransientCtsApiError HTTP 503 UNAVAILABLE; keeping the 1 "
                f"keys held"
            ],
        )

    async def test_fetchInFlightWhenTheBoundPassesServesKeysOnlyOnceItSucceeds(
        self,
    ) -> None:
        self.assertTrue(await self.cache.async_start())
        self.frontend.gate = asyncio.Event()
        self.frontend.entered.clear()
        refresh = asyncio.create_task(self.cache.async_refresh())
        await self.frontend.entered.wait()
        self.clock.now += 10_801
        with self.assertRaises(CapabilityKeysUnavailableError):
            self.cache.keys()
        self.frontend.gate.set()
        self.assertTrue(await refresh)
        self.assertFalse(self.cache.isStale())
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        self.assertEqual(self.frontend.requestCount, 2)

    async def test_keysRaiseBeforeAnyFetch(self) -> None:
        with self.assertRaises(CapabilityKeysUnavailableError):
            self.cache.keys()
        self.assertEqual(self.frontend.requestCount, 0)

    async def test_startSuccessInstallsTheSet(self) -> None:
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            self.assertTrue(await self.cache.async_start())
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        self.assertIn("capability keys loaded: 1 keys", "\n".join(logs.output))

    async def test_startFailureReturnsFalseLogsErrorAndKeysRaise(self) -> None:
        self.frontend.failing = True
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            self.assertFalse(await self.cache.async_start())
        self.assertEqual(
            logs.output,
            [
                f"ERROR:{key_cache_module._LOG.name}:capability keys refresh "
                f"failed: TransientCtsApiError HTTP 503 UNAVAILABLE; keeping the 0 "
                f"keys held"
            ],
        )
        with self.assertRaises(CapabilityKeysUnavailableError):
            self.cache.keys()

    async def test_loopRetriesEvery30sUntilFirstSuccessThenEvery900s(self) -> None:
        self.frontend.failing = True
        self.assertFalse(await self.cache.async_start())

        def recover() -> None:
            self.frontend.failing = False

        # Fail, fail, recover on the third wait, then two periodic refreshes.
        self.onSleep = [lambda: None, lambda: None, recover, lambda: None]
        with self.assertRaises(_StopLoop):
            await self.cache.async_runRefreshLoop()
        self.assertEqual(self.sleeps, [30.0, 30.0, 30.0, 900.0, 900.0])
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        # One startup fetch plus one fetch after each of the first four sleeps.
        self.assertEqual(self.frontend.requestCount, 5)
        self.assertEqual(self.cache.refreshCount, 5)

    async def test_startupLoopFailuresLogErrorAndSteadyLoopFailuresLogWarning(
        self,
    ) -> None:
        self.frontend.failing = True
        self.assertFalse(await self.cache.async_start())

        def recover() -> None:
            self.frontend.failing = False

        def fail() -> None:
            self.frontend.failing = True

        # Startup: fail once, then recover. Steady: fail once.
        self.onSleep = [lambda: None, recover, fail]
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            with self.assertRaises(_StopLoop):
                await self.cache.async_runRefreshLoop()
        name = key_cache_module._LOG.name
        failure = (
            "capability keys refresh failed: TransientCtsApiError HTTP 503 "
            "UNAVAILABLE; keeping the"
        )
        self.assertEqual(self.sleeps, [30.0, 30.0, 900.0, 900.0])
        self.assertEqual(
            logs.output,
            [
                f"ERROR:{name}:{failure} 0 keys held",
                f"INFO:{name}:capability keys loaded: 1 keys",
                f"WARNING:{name}:{failure} 1 keys held",
            ],
        )

    async def test_loopEndsOnCancellation(self) -> None:
        cache = CapabilityKeyCache(
            fetch_keys=self.client.async_getVerificationKeys,
            refresh_interval_seconds=3600.0,
        )
        self.extraCaches.append(cache)
        self.assertTrue(await cache.async_start())
        task = asyncio.create_task(cache.async_runRefreshLoop())
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_failedRefreshKeepsTheLastSetAndLogsWarning(self) -> None:
        self.assertTrue(await self.cache.async_start())
        held = dict(self.cache.keys())
        self.frontend.failing = True
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            self.assertFalse(await self.cache.async_refresh())
        self.assertEqual(
            logs.output,
            [
                f"WARNING:{key_cache_module._LOG.name}:capability keys refresh "
                f"failed: TransientCtsApiError HTTP 503 UNAVAILABLE; keeping the 1 "
                f"keys held"
            ],
        )
        self.assertEqual(dict(self.cache.keys()), held)
        self.assertEqual(self.cache.refreshCount, 2)

    async def test_successfulRefreshInstallsTheNewSet(self) -> None:
        self.assertTrue(await self.cache.async_start())
        before = set(self.cache.keys())
        self.frontend.publishedKeys = [
            Ed25519PrivateKey.generate().public_key() for _ in range(2)
        ]
        self.assertTrue(await self.cache.async_refresh())
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        self.assertTrue(before.isdisjoint(self.cache.keys()))
        self.assertEqual(self.cache.refreshCount, 2)

    async def test_forcedRefreshIsRateLimitedByTheCooldown(self) -> None:
        self.assertTrue(await self.cache.async_start())
        self.assertEqual(self.frontend.requestCount, 1)

        # The first forced refresh is never skipped.
        self.assertIs(
            await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
            ForcedRefresh.RAN_OK,
        )
        self.assertEqual(self.frontend.requestCount, 2)

        # Within the cooldown and nothing in flight: skipped, no I/O.
        self.clock.now += 59
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            self.assertIs(
                await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
                ForcedRefresh.SKIPPED,
            )
        self.assertEqual(self.frontend.requestCount, 2)
        self.assertEqual(
            logs.output,
            [
                f"INFO:{key_cache_module._LOG.name}:capability keys forced refresh "
                f"skipped: within the 60 s cooldown"
            ],
        )

        # At the cooldown: runs again.
        self.clock.now += 1
        self.assertIs(
            await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
            ForcedRefresh.RAN_OK,
        )
        self.assertEqual(self.frontend.requestCount, 3)
        self.assertEqual(self.cache.refreshCount, 3)

    async def test_failedForcedRefreshReturnsRanFailed(self) -> None:
        self.assertTrue(await self.cache.async_start())
        self.frontend.failing = True
        self.assertIs(
            await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
            ForcedRefresh.RAN_FAILED,
        )
        self.assertEqual(self.frontend.requestCount, 2)

    async def test_refreshCountCountsFailuresAndSuccesses(self) -> None:
        self.assertTrue(await self.cache.async_start())
        self.frontend.failing = True
        self.assertIs(
            await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
            ForcedRefresh.RAN_FAILED,
        )
        self.frontend.failing = False
        self.assertTrue(await self.cache.async_refresh())
        self.assertEqual(self.cache.refreshCount, 3)

    async def test_forcedRefreshJoinsThePeriodicFetchInFlight(self) -> None:
        self.assertTrue(await self.cache.async_start())
        # Start the forced refresh's cooldown, so only a join can make the
        # next one return anything but SKIPPED.
        self.assertIs(
            await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
            ForcedRefresh.RAN_OK,
        )
        self.clock.now += 59
        newKey = Ed25519PrivateKey.generate().public_key()
        self.frontend.publishedKeys.append(newKey)
        self.frontend.gate = asyncio.Event()
        self.frontend.entered.clear()
        periodic = asyncio.create_task(self.cache.async_refresh())
        await self.frontend.entered.wait()
        # The joined fetch carries this kid, so the join alone answers it.
        forced = asyncio.create_task(
            self.cache.async_refreshForUnknownKeyId(_keyId(newKey))
        )
        await asyncio.sleep(0)
        self.assertFalse(forced.done())
        self.frontend.gate.set()
        self.assertTrue(await periodic)
        self.assertIs(await forced, ForcedRefresh.RAN_OK)
        # One fetch served both callers: start, the first forced, the shared.
        self.assertEqual(self.frontend.requestCount, 3)
        self.assertEqual(self.cache.refreshCount, 3)
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        # The join left the cooldown stamp alone: 60 s after the first forced
        # refresh, a new one runs.
        self.frontend.gate = None
        self.clock.now += 1
        self.assertIs(
            await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
            ForcedRefresh.RAN_OK,
        )
        self.assertEqual(self.frontend.requestCount, 4)

    async def test_periodicRefreshJoinsTheForcedFetchInFlight(self) -> None:
        self.assertTrue(await self.cache.async_start())
        self.frontend.gate = asyncio.Event()
        self.frontend.entered.clear()
        forced = asyncio.create_task(
            self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID)
        )
        await self.frontend.entered.wait()
        periodic = asyncio.create_task(self.cache.async_refresh())
        await asyncio.sleep(0)
        self.frontend.gate.set()
        self.assertIs(await forced, ForcedRefresh.RAN_OK)
        self.assertTrue(await periodic)
        self.assertEqual(self.frontend.requestCount, 2)
        self.assertEqual(self.cache.refreshCount, 2)

    async def test_cancelledJoinerDoesNotCancelTheSharedFetch(self) -> None:
        self.assertTrue(await self.cache.async_start())
        newKey = Ed25519PrivateKey.generate().public_key()
        self.frontend.publishedKeys.append(newKey)
        self.frontend.gate = asyncio.Event()
        self.frontend.entered.clear()
        first = asyncio.create_task(self.cache.async_refresh())
        await self.frontend.entered.wait()
        second = asyncio.create_task(
            self.cache.async_refreshForUnknownKeyId(_keyId(newKey))
        )
        await asyncio.sleep(0)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.frontend.gate.set()
        self.assertIs(await second, ForcedRefresh.RAN_OK)
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        self.assertEqual(self.frontend.requestCount, 2)

    async def test_staleJoinFallsThroughToOneFreshFetch(self) -> None:
        # A periodic fetch is in flight; the key is published after its
        # response is rendered, so the set it installs lacks the key.
        newKey = Ed25519PrivateKey.generate().public_key()

        def publish() -> None:
            self.frontend.publishedKeys.append(newKey)

        self.frontend.afterRender = publish
        self.frontend.gate = asyncio.Event()
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            periodic = asyncio.create_task(self.cache.async_refresh())
            await self.frontend.entered.wait()
            forced = asyncio.create_task(
                self.cache.async_refreshForUnknownKeyId(_keyId(newKey))
            )
            await asyncio.sleep(0)
            self.assertFalse(forced.done())
            self.frontend.gate.set()
            self.assertTrue(await periodic)
            self.assertIs(await forced, ForcedRefresh.RAN_OK)
        name = key_cache_module._LOG.name
        self.assertEqual(
            logs.output,
            [
                f"INFO:{name}:capability keys loaded: 1 keys",
                f"INFO:{name}:capability keys forced refresh for an unknown kid",
                f"INFO:{name}:capability keys refreshed: 2 keys",
            ],
        )
        # The joined fetch, then exactly one fresh fetch that has the key.
        self.assertEqual(self.frontend.requestCount, 2)
        self.assertEqual(self.cache.refreshCount, 2)
        self.assertIn(_keyId(newKey), self.cache.keys())

    async def test_staleJoinWithinTheCooldownIsSkipped(self) -> None:
        self.assertTrue(await self.cache.async_start())
        # A previous forced refresh starts the cooldown.
        self.assertIs(
            await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
            ForcedRefresh.RAN_OK,
        )
        self.clock.now += 59
        self.frontend.gate = asyncio.Event()
        self.frontend.entered.clear()
        periodic = asyncio.create_task(self.cache.async_refresh())
        await self.frontend.entered.wait()
        forced = asyncio.create_task(
            self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID)
        )
        await asyncio.sleep(0)
        self.assertFalse(forced.done())
        self.frontend.gate.set()
        self.assertTrue(await periodic)
        self.assertIs(await forced, ForcedRefresh.SKIPPED)
        # Start, the first forced refresh, the joined periodic: no fourth.
        self.assertEqual(self.frontend.requestCount, 3)
        self.assertEqual(self.cache.refreshCount, 3)

    async def test_closeWaitsForTheFetchInFlightWithoutCancellingIt(self) -> None:
        self.frontend.gate = asyncio.Event()
        refresh = asyncio.create_task(self.cache.async_refresh())
        await self.frontend.entered.wait()
        close = asyncio.create_task(self.cache.async_close())
        for _ in range(5):
            await asyncio.sleep(0)
        self.assertFalse(close.done())
        self.assertFalse(refresh.done())
        self.frontend.gate.set()
        await close
        # By the time close returns the fetch has completed and installed
        # its set, and the caller that started it gets its own result.
        self.assertEqual(self.cache.refreshCount, 1)
        self.assertEqual(set(self.cache.keys()), self.frontend.keyIds())
        self.assertTrue(await refresh)
        # With nothing in flight it returns at once and fetches nothing.
        await self.cache.async_close()
        self.assertEqual(self.frontend.requestCount, 1)

    async def test_keysRefuseMutation(self) -> None:
        self.assertTrue(await self.cache.async_start())
        keys = self.cache.keys()
        [kid] = list(keys)
        with self.assertRaises(TypeError):
            keys[kid] = Ed25519PrivateKey.generate().public_key()  # type: ignore[index]
        with self.assertRaises(TypeError):
            del keys[kid]  # type: ignore[attr-defined]
        self.assertIs(self.cache.keys(), keys)

    async def test_noLogLineCarriesTheUnknownKid(self) -> None:
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            self.assertTrue(await self.cache.async_start())
            # Ran and succeeded, skipped in the cooldown, ran and failed.
            self.assertIs(
                await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
                ForcedRefresh.RAN_OK,
            )
            self.assertIs(
                await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
                ForcedRefresh.SKIPPED,
            )
            self.clock.now += 60
            self.frontend.failing = True
            self.assertIs(
                await self.cache.async_refreshForUnknownKeyId(_UNTRUSTED_KID),
                ForcedRefresh.RAN_FAILED,
            )
        self.assertEqual(len(logs.output), 6)
        for line in logs.output:
            self.assertNotIn("attacker-chosen-kid", line)
            self.assertNotIn("forged", line)

    async def test_failureLogDescribesANonCtsErrorByType(self) -> None:
        async def broken() -> dict[str, Ed25519PublicKey]:
            raise OSError("disk on fire")

        cache = CapabilityKeyCache(fetch_keys=broken, sleep=self._sleep)
        self.extraCaches.append(cache)
        with self.assertLogs(key_cache_module._LOG, level=logging.INFO) as logs:
            self.assertFalse(await cache.async_start())
        self.assertEqual(
            logs.output,
            [
                f"ERROR:{key_cache_module._LOG.name}:capability keys refresh "
                f"failed: OSError; keeping the 0 keys held"
            ],
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
