"""`LoreTokenProvider` under concurrent readers (design §8.3, "The LORe token").

The pull Secret pass and the job artifact fetch read one provider. These tests
drive two readers at once against the real provider; the token source stands
where the `image-puller` manager's `async_mintAccessToken` stands, counting its
mints and holding each one on an `asyncio.Event` so the two readers overlap.
DB-free; no `unittest.mock`.
"""

from __future__ import annotations

import asyncio
import datetime
import logging
import unittest
import uuid

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.security_controller.health_report import MintedAccessToken
from lumecode.actgraph.security_controller.workload import lore_token
from lumecode.actgraph.security_controller.workload.lore_token import (
    PULL_LORE_MINT_FAILED_EVENT,
    LoreTokenProvider,
)

_START = datetime.datetime(2026, 11, 27, 12, 0, 0, tzinfo=datetime.timezone.utc)
_LIFETIME_SECONDS = 3600


class _MutableClock:
    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, seconds: int) -> None:
        self.now = self.now + datetime.timedelta(seconds=seconds)


class _GatedTokenSource:
    """Mints one-hour tokens at the clock's now; a gated mint waits for `release`.

    `failAfterFirst` makes every mint after the first gated one raise, which is
    how a second reader's mint would fail if it ever ran.
    """

    def __init__(self, clock: _MutableClock) -> None:
        self._clock = clock
        self.mints: list[MintedAccessToken] = []
        self.calls = 0
        self.gated = False
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.failAfterFirst = False

    async def __call__(self) -> MintedAccessToken:
        self.calls += 1
        if self.gated:
            if self.failAfterFirst and self.entered.is_set():
                raise ConnectionError("the store is unreachable")
            self.entered.set()
            await self.release.wait()
        issued = int(self._clock().timestamp())
        minted = MintedAccessToken(
            token=f"image-puller-token-{len(self.mints)}-{uuid.uuid4().hex}",
            token_id=uuid.uuid4(),
            issued_at_unix=issued,
            expires_at_unix=issued + _LIFETIME_SECONDS,
        )
        self.mints.append(minted)
        return minted


class _RecordingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def mintFailureStates(self) -> list[str]:
        return [
            record.__dict__.get("state")
            for record in self.records
            if record.__dict__.get(lumesof_logging.EVENT) == PULL_LORE_MINT_FAILED_EVENT
        ]


class LoreTokenProviderConcurrencyTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.getLogger().setLevel(logging.INFO)
        self._clock = _MutableClock(_START)
        self._source = _GatedTokenSource(self._clock)
        self._provider = LoreTokenProvider(token_source=self._source, clock=self._clock)
        self._handler = _RecordingHandler()
        moduleLogger = logging.getLogger(lore_token.__name__)
        moduleLogger.addHandler(self._handler)
        self.addCleanup(moduleLogger.removeHandler, self._handler)
        # One token held, then the clock moved past its midpoint, so both
        # readers below are due to renew it.
        self._first = await self._provider.async_token()
        self._clock.advance(_LIFETIME_SECONDS // 2 + 1)
        self._source.gated = True

    async def _async_twoReaders(self):
        readers = [
            asyncio.create_task(self._provider.async_token()),
            asyncio.create_task(self._provider.async_token()),
        ]
        await asyncio.wait_for(self._source.entered.wait(), timeout=10)
        # Both readers have run up to the mint, or to the lock in front of it.
        await asyncio.sleep(0)
        self._source.release.set()
        return await asyncio.wait_for(asyncio.gather(*readers), timeout=10)

    async def test_twoReadersPastTheMidpointMintOnce(self) -> None:
        first, second = await self._async_twoReaders()

        self.assertEqual(self._source.calls, 2, "the initial mint and one renewal")
        self.assertEqual(len(self._source.mints), 2)
        renewed = self._source.mints[1]
        self.assertIs(first, renewed)
        self.assertIs(second, renewed)
        self.assertIsNot(renewed, self._first)

    async def test_aSecondReaderNeverReportsAFresherTokenAsKept(self) -> None:
        # Were the second reader to mint after the first reader's success, its
        # mint would fail and report the just-minted token `kept`.
        self._source.failAfterFirst = True

        first, second = await self._async_twoReaders()

        self.assertIs(first, self._source.mints[1])
        self.assertIs(second, self._source.mints[1])
        self.assertEqual(self._source.calls, 2)
        self.assertNotIn("kept", self._handler.mintFailureStates())
        self.assertEqual(self._handler.mintFailureStates(), [])


class _SlowFailingTokenSource:
    """Mints one-hour tokens until `failSlowly`; then each mint moves the clock
    to `expireAt` while it runs, as a slow store would, and raises."""

    def __init__(self, clock: _MutableClock) -> None:
        self._clock = clock
        self.failSlowly = False
        self.expireAt: datetime.datetime | None = None

    async def __call__(self) -> MintedAccessToken:
        if self.failSlowly:
            await asyncio.sleep(0)
            assert self.expireAt is not None
            self._clock.now = self.expireAt
            raise ConnectionError("the store is unreachable")
        issued = int(self._clock().timestamp())
        return MintedAccessToken(
            token=f"image-puller-token-{uuid.uuid4().hex}",
            token_id=uuid.uuid4(),
            issued_at_unix=issued,
            expires_at_unix=issued + _LIFETIME_SECONDS,
        )


class LoreTokenProviderSlowMintTest(unittest.IsolatedAsyncioTestCase):
    async def test_aMintThatFailsAfterTheHoldExpiresDropsIt(self) -> None:
        logging.getLogger().setLevel(logging.INFO)
        clock = _MutableClock(_START)
        source = _SlowFailingTokenSource(clock)
        provider = LoreTokenProvider(token_source=source, clock=clock)
        handler = _RecordingHandler()
        moduleLogger = logging.getLogger(lore_token.__name__)
        moduleLogger.addHandler(handler)
        self.addCleanup(moduleLogger.removeHandler, handler)
        held = await provider.async_token()
        self.assertIsNotNone(held)

        # Past the midpoint and inside the hold's validity, so a renewal
        # starts; the clock passes the hold's expiry while it runs.
        clock.advance(_LIFETIME_SECONDS // 2 + 1)
        source.failSlowly = True
        source.expireAt = datetime.datetime.fromtimestamp(
            held.expires_at_unix + 1, tz=datetime.timezone.utc
        )

        self.assertIsNone(await provider.async_token())
        self.assertEqual(handler.mintFailureStates(), ["dropped"])
        # The hold is cleared: the next reader, with the mint still failing,
        # gets nothing either, and the state is not re-logged.
        self.assertIsNone(await provider.async_token())
        self.assertEqual(handler.mintFailureStates(), ["dropped"])


if __name__ == "__main__":
    unittest.main()
