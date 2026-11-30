from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Hashable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from lumecode.base.python.net.retry_models import QuotaFacts


Clock = Callable[[], float]
Sleeper = Callable[[float], Awaitable[None]]


@dataclass(slots=True)
class _ScopeState:
    semaphore: asyncio.Semaphore
    updateLock: asyncio.Lock = field(default_factory=asyncio.Lock)
    blockedUntil: float = 0.0


class AsyncAdmissionGates:
    def __init__(
        self,
        *,
        maximumConcurrent: int,
        clock: Clock = time.monotonic,
        sleeper: Sleeper = asyncio.sleep,
    ) -> None:
        if maximumConcurrent < 1:
            raise ValueError("maximumConcurrent must be at least one")
        self._maximumConcurrent = maximumConcurrent
        self._clock = clock
        self._sleeper = sleeper
        self._states: dict[Hashable, _ScopeState] = {}
        self._statesLock = asyncio.Lock()

    @asynccontextmanager
    async def async_admit(
        self,
        quotaScope: Hashable,
        *,
        quotaFacts: QuotaFacts | None = None,
    ) -> AsyncIterator[None]:
        state = await self._async_getState(quotaScope)
        if quotaFacts is not None:
            await self.async_update(quotaScope, quotaFacts)
        await self._async_waitForReset(state)
        async with state.semaphore:
            await self._async_waitForReset(state)
            yield

    async def async_update(
        self,
        quotaScope: Hashable,
        quotaFacts: QuotaFacts,
    ) -> None:
        state = await self._async_getState(quotaScope)
        if quotaFacts.remaining != 0 or quotaFacts.resetAfterSeconds is None:
            return
        async with state.updateLock:
            state.blockedUntil = max(
                state.blockedUntil,
                self._clock() + quotaFacts.resetAfterSeconds,
            )

    async def _async_getState(self, quotaScope: Hashable) -> _ScopeState:
        async with self._statesLock:
            state = self._states.get(quotaScope)
            if state is None:
                state = _ScopeState(
                    semaphore=asyncio.Semaphore(self._maximumConcurrent)
                )
                self._states[quotaScope] = state
            return state

    async def _async_waitForReset(self, state: _ScopeState) -> None:
        while True:
            delay = state.blockedUntil - self._clock()
            if delay <= 0:
                return
            await self._sleeper(delay)
