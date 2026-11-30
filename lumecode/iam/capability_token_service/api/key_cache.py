"""The capability verification keys, held in memory (CTS design §9).

Modeled on SIM's `AnchorsCache` (`service_identity_manager/frontend/
caller_auth.py`) except at startup: a failed first fetch does not stop the
process. It logs ERROR and the refresh loop retries every
`STARTUP_RETRY_INTERVAL_SECONDS` until a fetch succeeds; after that it
refreshes every `CAPABILITY_KEYS_REFRESH_INTERVAL_SECONDS`, and a failed
refresh keeps the last good set and logs WARNING. `keys()` never performs I/O
and raises `CapabilityKeysUnavailableError` until the first success.

The last good set is trusted for at most `CAPABILITY_KEYS_MAX_AGE_SECONDS`
after the fetch that installed it. Past that bound the cache fails closed:
`keys()` raises `CapabilityKeysUnavailableError` until a fetch succeeds, so a
key `rotate` dropped is not trusted forever by a reader that can no longer
refresh. The first time the bound is crossed in an episode it logs one ERROR,
and while stale the refresh loop drops back to the startup cadence: every
`STARTUP_RETRY_INTERVAL_SECONDS`, failures at ERROR, until a fetch succeeds.

At most one fetch is in flight: the start, the loop and a forced refresh for
an unknown `kid` all join it rather than racing a second one.

The cache creates one task per fetch and shares it among the callers that
join it. The owner runs `async_runRefreshLoop` as its own task, so tests drive
it deterministically. To stop, the owner cancels its refresh loop, then awaits
`async_close()`, then closes the client, in that order.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from types import MappingProxyType
from typing import Optional
import asyncio
import enum
import logging
import time

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.capability_token_service.api.contract import CtsApiError

__all__ = [
    "CAPABILITY_KEYS_MAX_AGE_SECONDS",
    "CAPABILITY_KEYS_REFRESH_INTERVAL_SECONDS",
    "STARTUP_RETRY_INTERVAL_SECONDS",
    "UNKNOWN_KID_REFRESH_COOLDOWN_SECONDS",
    "CapabilityKeyCache",
    "CapabilityKeysUnavailableError",
    "ForcedRefresh",
]

_LOG = logging.getLogger(__name__)

CAPABILITY_KEYS_REFRESH_INTERVAL_SECONDS = 900.0
STARTUP_RETRY_INTERVAL_SECONDS = 30.0
UNKNOWN_KID_REFRESH_COOLDOWN_SECONDS = 60.0
# 3 h, the same number as `tools/cts_secrets.py`'s `ROTATE_MIN_AGE_SECONDS`:
# the rotation schedule (CTS design §7) already lets every reader trust the
# retiring key for 3 h after a promotion, so a reader this stale is no worse
# than the plan. Past it, `keys()` fails closed.
CAPABILITY_KEYS_MAX_AGE_SECONDS = 10_800.0


class CapabilityKeysUnavailableError(Exception):
    """No fetch of the capability verification keys has succeeded yet, or
    none has within `CAPABILITY_KEYS_MAX_AGE_SECONDS`."""


class ForcedRefresh(enum.Enum):
    """What `async_refreshForUnknownKeyId` did."""

    # A fetch ran (started here, or joined in flight) and installed a set.
    RAN_OK = "ran_ok"
    # A fetch ran (started here, or joined in flight) and failed.
    RAN_FAILED = "ran_failed"
    # Within the cooldown, with no fetch in flight or after joining one whose
    # set lacked the `kid`: no fetch of its own ran.
    SKIPPED = "skipped"


class CapabilityKeyCache:
    def __init__(
        self,
        *,
        fetch_keys: Callable[[], Awaitable[Mapping[str, Ed25519PublicKey]]],
        refresh_interval_seconds: float = CAPABILITY_KEYS_REFRESH_INTERVAL_SECONDS,
        startup_retry_seconds: float = STARTUP_RETRY_INTERVAL_SECONDS,
        unknown_kid_cooldown_seconds: float = UNKNOWN_KID_REFRESH_COOLDOWN_SECONDS,
        max_age_seconds: float = CAPABILITY_KEYS_MAX_AGE_SECONDS,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._fetchKeys = fetch_keys
        self._refreshIntervalSeconds = refresh_interval_seconds
        self._startupRetrySeconds = startup_retry_seconds
        self._unknownKidCooldownSeconds = unknown_kid_cooldown_seconds
        self._maxAgeSeconds = max_age_seconds
        self._sleep = sleep
        self._monotonic = monotonic
        self._keys: Optional[Mapping[str, Ed25519PublicKey]] = None
        # `monotonic()` at the last successful install; None before the first.
        self._lastSuccessAt: Optional[float] = None
        # Set when the stale ERROR has been logged; reset on a success, so it
        # is logged once per stale episode.
        self._staleLogged = False
        self._lastForcedRefreshAt: Optional[float] = None
        self._inflight: Optional[asyncio.Task[bool]] = None
        self.refreshCount = 0

    async def async_start(self) -> bool:
        """One fetch (or a join of the one in flight); True when a set was
        installed. Never raises; a failure logs ERROR."""
        return await self.async_refresh(failure_level=logging.ERROR)

    def keys(self) -> Mapping[str, Ed25519PublicKey]:
        """The held set, read-only; never performs I/O.

        Raises `CapabilityKeysUnavailableError` before the first success and
        once the held set is at least the maximum age old (fail closed).
        """
        if self._keys is None or self._lastSuccessAt is None:
            raise CapabilityKeysUnavailableError(
                "no fetch of the capability verification keys has succeeded yet"
            )
        if self._isPastMaxAge(self._lastSuccessAt):
            self._noteStale()
            raise CapabilityKeysUnavailableError(
                f"the capability verification keys held are at least "
                f"{self._maxAgeSeconds:g} s old; no fetch has succeeded since"
            )
        return self._keys

    def isStale(self) -> bool:
        """True before the first success and once the held set's age reaches
        the maximum age; never performs I/O."""
        if self._lastSuccessAt is None:
            return True
        return self._isPastMaxAge(self._lastSuccessAt)

    async def async_refresh(self, *, failure_level: int = logging.WARNING) -> bool:
        """Re-fetch once; True when the new set was installed.

        Single-flight: while a fetch is in flight every caller joins it rather
        than starting a second, so an older response can never overwrite a
        newer one. A caller cancelled while waiting does not cancel the fetch.
        `failure_level` is the starter's; a joiner shares its outcome and log.
        """
        task = self._inflight
        if task is None:
            task = asyncio.create_task(self._async_refreshOnce(failure_level))
            self._inflight = task
        return await asyncio.shield(task)

    async def async_refreshForUnknownKeyId(self, kid: str) -> ForcedRefresh:
        """At most one forced refresh per cooldown; joins one in flight.

        `kid` comes from an unauthenticated token header and is never logged.
        """
        task = self._inflight
        if task is not None:
            # A fetch is already running, but it may have been sent before the
            # key was published. Join it without touching the cooldown; if its
            # set holds `kid` that is enough, otherwise fall through to a
            # fresh fetch of our own (still subject to the cooldown).
            installed = await asyncio.shield(task)
            if not installed:
                return ForcedRefresh.RAN_FAILED
            if self._keys is not None and kid in self._keys:
                return ForcedRefresh.RAN_OK
        now = self._monotonic()
        if (
            self._lastForcedRefreshAt is not None
            and now - self._lastForcedRefreshAt < self._unknownKidCooldownSeconds
        ):
            _LOG.info(
                f"capability keys forced refresh skipped: within the "
                f"{self._unknownKidCooldownSeconds:g} s cooldown"
            )
            return ForcedRefresh.SKIPPED
        self._lastForcedRefreshAt = now
        _LOG.info("capability keys forced refresh for an unknown kid")
        installed = await self.async_refresh()
        return ForcedRefresh.RAN_OK if installed else ForcedRefresh.RAN_FAILED

    async def async_close(self) -> None:
        """Wait for the fetch in flight, if any, to finish; never cancels it.

        The fetch is bounded by the client's timeout. Its result and any
        exception are ignored here: its own task already logged the outcome.
        """
        task = self._inflight
        if task is None:
            return
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            # Only the fetch's own cancellation is swallowed; ours propagates.
            if not task.cancelled():
                raise
        except Exception:
            pass

    async def async_runRefreshLoop(self) -> None:
        """Refresh forever; cancel to stop.

        While stale (no success yet, or the held set past the maximum age) it
        retries every `startup_retry_seconds` with failures at ERROR, so an
        ERROR-based alert keeps firing while verification fails closed;
        otherwise it refreshes every `refresh_interval_seconds` with failures
        at WARNING. The steady sleep is cut short so it ends when the held set
        reaches the bound: a set installed off-phase (a forced refresh) or a
        run of slow failed fetches never leaves the loop at the 900 s cadence
        past the bound.
        """
        while True:
            if self.isStale():
                if self._keys is not None:
                    # Crossed the bound in steady state.
                    self._noteStale()
                await self._sleep(self._startupRetrySeconds)
                await self.async_refresh(failure_level=logging.ERROR)
            else:
                await self._sleep(
                    min(self._refreshIntervalSeconds, self._secondsUntilStale())
                )
                await self.async_refresh()

    async def _async_refreshOnce(self, failure_level: int) -> bool:
        try:
            try:
                keys = await self._async_fetch()
            except Exception as error:
                # Decided at failure time: a fetch started before the bound
                # that fails after it is a failure while verification fails
                # closed, so it logs at ERROR whatever the starter asked.
                level = (
                    max(failure_level, logging.ERROR)
                    if self.isStale()
                    else failure_level
                )
                _LOG.log(
                    level,
                    f"capability keys refresh failed: {_describeFetchError(error)}; "
                    f"keeping the {len(self._keys or {})} keys held",
                )
                return False
            first = self._keys is None
            self._keys = keys
            self._lastSuccessAt = self._monotonic()
            self._staleLogged = False
            verb = "loaded" if first else "refreshed"
            _LOG.info(f"capability keys {verb}: {len(keys)} keys")
            return True
        finally:
            self.refreshCount += 1
            self._inflight = None

    def _isPastMaxAge(self, lastSuccessAt: float) -> bool:
        # `>=`, not `>`: the set is stale the moment its age reaches the bound,
        # so the loop iteration after a sleep that ends exactly on the bound
        # (see `_secondsUntilStale`) takes the stale branch.
        return self._monotonic() - lastSuccessAt >= self._maxAgeSeconds

    def _secondsUntilStale(self) -> float:
        """Time until `isStale()` becomes True; 0 when it already is."""
        if self._lastSuccessAt is None:
            return 0.0
        return max(
            0.0, self._lastSuccessAt + self._maxAgeSeconds - self._monotonic()
        )

    def _noteStale(self) -> None:
        """Log the stale ERROR once per episode; no kid, no body."""
        if self._staleLogged:
            return
        self._staleLogged = True
        _LOG.error(
            f"capability keys are stale: the held set is at least "
            f"{self._maxAgeSeconds:g} s old; verification fails closed until a "
            f"refresh succeeds"
        )

    async def _async_fetch(self) -> Mapping[str, Ed25519PublicKey]:
        fetched = await self._fetchKeys()
        if not fetched:
            raise ValueError("the capability verification key set is empty")
        # A private copy behind a read-only view: no caller can change what
        # later verifications trust, and `keys()` allocates nothing.
        return MappingProxyType(dict(fetched))


def _describeFetchError(error: Exception) -> str:
    """The type, plus the HTTP status and code for a `CtsApiError`; none of
    them is secret, and they tell a wrong URL from an outage."""
    if isinstance(error, CtsApiError):
        return f"{type(error).__name__} HTTP {error.status_code} {error.code}"
    return type(error).__name__
