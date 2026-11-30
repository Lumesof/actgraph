from __future__ import annotations

import asyncio
import logging
import unittest

from lumecode.base.python.net.async_admission import AsyncAdmissionGates
from lumecode.base.python.net.retry_models import QuotaFacts


class _FakeClock:
    def __init__(self) -> None:
        self.now = 50.0
        self.delays: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def async_sleep(self, delay: float) -> None:
        self.delays.append(delay)
        self.now += delay


class AsyncAdmissionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    async def test_proactivelyDelaysExhaustedQuotaScope(self) -> None:
        clock = _FakeClock()
        gates = AsyncAdmissionGates(
            maximumConcurrent=2,
            clock=clock.monotonic,
            sleeper=clock.async_sleep,
        )

        async with gates.async_admit(
            ("gcp", "project-a", "run"),
            quotaFacts=QuotaFacts(remaining=0, resetAfterSeconds=4),
        ):
            pass

        self.assertEqual(clock.delays, [4])

    async def test_limitsConcurrencyWithinOneScope(self) -> None:
        gates = AsyncAdmissionGates(maximumConcurrent=1)
        firstEntered = asyncio.Event()
        releaseFirst = asyncio.Event()
        secondEntered = asyncio.Event()

        async def async_first() -> None:
            async with gates.async_admit("project-a"):
                firstEntered.set()
                await releaseFirst.wait()

        async def async_second() -> None:
            await firstEntered.wait()
            async with gates.async_admit("project-a"):
                secondEntered.set()

        firstTask = asyncio.create_task(async_first())
        secondTask = asyncio.create_task(async_second())
        await firstEntered.wait()
        await asyncio.sleep(0)
        self.assertFalse(secondEntered.is_set())
        releaseFirst.set()
        await asyncio.gather(firstTask, secondTask)
        self.assertTrue(secondEntered.is_set())

    async def test_independentScopesDoNotBlockEachOther(self) -> None:
        gates = AsyncAdmissionGates(maximumConcurrent=1)
        releaseFirst = asyncio.Event()
        firstEntered = asyncio.Event()
        secondEntered = asyncio.Event()

        async def async_first() -> None:
            async with gates.async_admit("project-a"):
                firstEntered.set()
                await releaseFirst.wait()

        async def async_second() -> None:
            await firstEntered.wait()
            async with gates.async_admit("project-b"):
                secondEntered.set()

        firstTask = asyncio.create_task(async_first())
        secondTask = asyncio.create_task(async_second())
        await firstEntered.wait()
        await asyncio.wait_for(secondEntered.wait(), timeout=1)
        releaseFirst.set()
        await asyncio.gather(firstTask, secondTask)


if __name__ == "__main__":
    unittest.main()
