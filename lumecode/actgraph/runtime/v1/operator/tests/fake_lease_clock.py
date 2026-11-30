"""A lease clock a test moves by hand, for the operator SDK's lease keeper."""

from __future__ import annotations

import asyncio


class FakeLeaseClock:
    """Wall and monotonic time that stand still until the test moves them.

    `async_advance` moves both; `stepWall` moves only the wall clock, as an NTP
    step does. A sleeper waits on the monotonic clock and wakes when it reaches
    its time or its wake event is set. The keeper's renewal RPCs still run on
    the real event loop, so a test waits for what a step caused (an extend
    arriving, a handler cancelled) rather than for a fixed time.
    """

    def __init__(self, nowUnixSeconds: float = 1_790_000_000.0) -> None:
        self._now = nowUnixSeconds
        self._monotonic = 0.0
        self._sleepers: list[tuple[float, asyncio.Event]] = []

    def nowUnixSeconds(self) -> float:
        return self._now

    def monotonicSeconds(self) -> float:
        return self._monotonic

    def sleeperCount(self) -> int:
        return len(self._sleepers)

    async def async_sleepUntil(self, monotonicSeconds: float, wake: asyncio.Event) -> None:
        if self._monotonic >= monotonicSeconds or wake.is_set():
            return
        due = asyncio.Event()
        sleeper = (monotonicSeconds, due)
        self._sleepers.append(sleeper)
        dueTask = asyncio.ensure_future(due.wait())
        wakeTask = asyncio.ensure_future(wake.wait())
        try:
            await asyncio.wait({dueTask, wakeTask}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            dueTask.cancel()
            wakeTask.cancel()
            self._sleepers.remove(sleeper)

    def stepWall(self, seconds: float) -> None:
        """Step the wall clock alone, forward or back; no sleeper wakes."""

        self._now += seconds

    async def async_advance(self, seconds: float) -> None:
        """Move both clocks forward, wake every sleeper now due, and let them run a step."""

        self._now += seconds
        self._monotonic += seconds
        for monotonicSeconds, due in list(self._sleepers):
            if monotonicSeconds <= self._monotonic:
                due.set()
        for _ in range(10):
            await asyncio.sleep(0)
