"""Signing-key configuration, startup load and polling (CTS design §7, §11).

Follows `user_manager/tokens/runtime.py` without depending on it, trimmed to
what `auth-cts` needs: no metrics, no unknown-key coalesced reload, and no
verification-key refresh or validity window, because the Security Controller,
through the CTS client (CTS design §9), not a token verifier, is the reader of
the JWKS.

- The initial load is fatal: `async_loadInitial` lets the
  `CapabilitySigningKeyError` propagate so the process does not start.
- A poll runs every `signingKeyPollSeconds` from an anchored base, plus up to
  `signingKeyPollJitterSeconds` of jitter. A retriable failure is retried with
  jittered exponential backoff until the next scheduled poll; a non-retriable
  one waits for it.
- A failure keeps the last-known-good snapshot for at most
  `signingKeyMaxAgeSeconds`, counted from when the load that installed it
  began reading the secrets. Every successful load, startup or poll, an
  `UNCHANGED` poll included, restarts that age. Once the snapshot is at least
  that old, `getSigningKeySnapshot`, `getVerificationKeysJson` and
  `async_checkReady` raise `CapabilitySigningKeyStaleError` until a load
  succeeds: minting and the JWKS fail closed, and the gRPC readiness service
  reports `NOT_SERVING`. Cloud Run probes readiness at startup only (CTS
  design §12), so a running stale instance stays in the serving pool and
  answers `UNAVAILABLE`. The first stale read or poll of an episode logs one
  ERROR, and a retriable poll failure while stale logs at ERROR. This is where
  CTS departs from `user_manager/tokens/runtime.py`, which keeps its snapshot
  forever: a signer that cannot re-read its key would keep signing under a key
  `rotate` is about to drop from every reader, and would keep that key in the
  JWKS it serves.
- A load over a stale snapshot re-bootstraps: the provider validates the
  candidate with the startup rule (the pin, or `(kid, x)` among the additional
  keys read in the same load) instead of the promotion rule against the stale
  snapshot, so an instance that got no CPU across a publication recovers at
  its next successful load.
- The Secret Manager version read is logged at each successful load, and never
  published.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import Enum
import logging
import os
import random
import re
import time

from lumecode.iam.capability_token_service.keys.jwks import renderCapabilityJwks
from lumecode.iam.capability_token_service.keys.signing_key_provider import (
    CapabilitySigningKeyError,
    CapabilitySigningKeyProvider,
    CapabilitySigningKeyStaleError,
    SigningKeySnapshot,
)

__all__ = [
    "ADDITIONAL_PUBLIC_KEYS_SECRET_ENV",
    "EXPECTED_KEY_ID_ENV",
    "SIGNING_KEY_SECRET_ENV",
    "CapabilityKeyRuntime",
    "CapabilityKeyRuntimeConfig",
    "KeyLoadOperation",
    "KeyPollOutcome",
]

_LOG = logging.getLogger(__name__)

SIGNING_KEY_SECRET_ENV = "CTS_SIGNING_KEY_SECRET"
EXPECTED_KEY_ID_ENV = "CTS_EXPECTED_KEY_ID"
ADDITIONAL_PUBLIC_KEYS_SECRET_ENV = "CTS_ADDITIONAL_PUBLIC_KEYS_SECRET"

_KEY_ID_RE = re.compile(r"^[A-Za-z0-9_-]{43}$")
# `SecretKeeper`'s own secret-id rule.
_SECRET_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_SECRET_RESOURCE_RE = re.compile(
    r"^projects/(?P<project>[^/]+)/secrets/(?P<secret>[A-Za-z0-9_-]+)$"
)


class KeyLoadOperation(Enum):
    STARTUP = "startup"
    RELOAD = "reload"


class KeyPollOutcome(Enum):
    CHANGED = "changed"
    UNCHANGED = "unchanged"
    RETRIABLE_FAILURE = "retriable_failure"
    NON_RETRIABLE_FAILURE = "non_retriable_failure"


def _resolveSecretId(value: str, *, project: str, variable: str) -> str:
    """The bare secret id `SecretKeeper` reads, from either form a deploy sets.

    svcdep's `delivery: name` injects `projects/<project>/secrets/<id>`; a bare
    id is accepted too. A resource in another project would be read from the
    wrong one, so it is refused, as is any other shape. The same rule as SIM
    `keys/runtime.py` `resolveSecretId`, restated rather than imported.
    """
    if _SECRET_ID_RE.fullmatch(value) is not None:
        return value
    match = _SECRET_RESOURCE_RE.fullmatch(value)
    if match is None:
        raise ValueError(
            f"{variable} must be a Secret Manager secret id or "
            f"projects/<project>/secrets/<id>, got {value!r}"
        )
    if match.group("project") != project:
        raise ValueError(
            f"{variable} names project {match.group('project')}, but Secret "
            f"Manager is read in project {project}"
        )
    return match.group("secret")


# The longest a signer may keep using a snapshot such that every token it
# signed under the retiring key has expired when the next `rotate` drops that
# key: `ROTATE_MIN_AGE_SECONDS` (10,800, `tools/cts_secrets.py`) minus
# `MAX_TOKEN_LIFETIME_SECONDS` (3,600) minus `MAX_CLOCK_SKEW_SECONDS` (60),
# both `job_capability_tokens/contract.py`'s. A literal, so `keys/` does not
# import the tool; `keys/tests/test_runtime.py` asserts the arithmetic. It is
# both the default and the ceiling of `signingKeyMaxAgeSeconds`: a larger value
# would let a signer mint under a key `rotate` has already dropped.
SIGNING_KEY_MAX_AGE_CEILING_SECONDS = 7_140


@dataclass(frozen=True)
class CapabilityKeyRuntimeConfig:
    signingKeySecretName: str
    expectedKeyId: str
    additionalPublicKeysSecretName: str
    signingKeyPollSeconds: int = 3600
    signingKeyPollJitterSeconds: int = 300
    signingKeyRetryInitialSeconds: int = 60
    signingKeyRetryMaximumSeconds: int = 900
    # The default, and the most any construction may set; see the constant.
    signingKeyMaxAgeSeconds: int = SIGNING_KEY_MAX_AGE_CEILING_SECONDS

    def __post_init__(self) -> None:
        if not self.signingKeySecretName:
            raise ValueError("signingKeySecretName must be provided")
        if _KEY_ID_RE.fullmatch(self.expectedKeyId or "") is None:
            raise ValueError("expectedKeyId must be 43 base64url characters")
        if not self.additionalPublicKeysSecretName:
            raise ValueError("additionalPublicKeysSecretName must be provided")
        _validateBoundedInt(
            value=self.signingKeyPollSeconds,
            label="signingKeyPollSeconds",
            minimum=60,
        )
        _validateBoundedInt(
            value=self.signingKeyPollJitterSeconds,
            label="signingKeyPollJitterSeconds",
            minimum=0,
            maximum=self.signingKeyPollSeconds - 1,
        )
        _validateBoundedInt(
            value=self.signingKeyRetryInitialSeconds,
            label="signingKeyRetryInitialSeconds",
            minimum=1,
            maximum=self.signingKeyPollSeconds - 1,
        )
        _validateBoundedInt(
            value=self.signingKeyRetryMaximumSeconds,
            label="signingKeyRetryMaximumSeconds",
            minimum=self.signingKeyRetryInitialSeconds,
            maximum=self.signingKeyPollSeconds - 1,
        )
        # Strictly above one poll gap (the poll plus its jitter). At exactly
        # one gap, a poll with no jitter followed by one with full jitter
        # reaches the bound at the second poll's scheduled time, so the
        # snapshot goes stale for the length of that poll's read. This `+ 1`
        # is a floor that excludes only that exact-gap tie, not a safe
        # operating value: the age counts from the previous read's start and
        # is replaced only when the new read returns, so a bound near the gap
        # can still go stale for the length of a read. The default, 7,140, is
        # far above the gap.
        _validateBoundedInt(
            value=self.signingKeyMaxAgeSeconds,
            label="signingKeyMaxAgeSeconds",
            minimum=self.signingKeyPollSeconds + self.signingKeyPollJitterSeconds + 1,
            maximum=SIGNING_KEY_MAX_AGE_CEILING_SECONDS,
        )

    @classmethod
    def fromEnvironment(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        project: str,
    ) -> "CapabilityKeyRuntimeConfig":
        """Read the three §11 variables; a missing or malformed one names itself.

        `project` is the project the `SecretKeeper` reads in; both secret
        variables are resolved against it.
        """
        source = os.environ if environ is None else environ
        missing = [
            name
            for name in (
                SIGNING_KEY_SECRET_ENV,
                EXPECTED_KEY_ID_ENV,
                ADDITIONAL_PUBLIC_KEYS_SECRET_ENV,
            )
            if not source.get(name, "").strip()
        ]
        if missing:
            raise ValueError(f"{', '.join(missing)} must be set")
        expectedKeyId = source[EXPECTED_KEY_ID_ENV].strip()
        if _KEY_ID_RE.fullmatch(expectedKeyId) is None:
            raise ValueError(
                f"{EXPECTED_KEY_ID_ENV} must be an RFC 7638 thumbprint, 43 "
                f"base64url characters"
            )
        return cls(
            signingKeySecretName=_resolveSecretId(
                source[SIGNING_KEY_SECRET_ENV].strip(),
                project=project,
                variable=SIGNING_KEY_SECRET_ENV,
            ),
            expectedKeyId=expectedKeyId,
            additionalPublicKeysSecretName=_resolveSecretId(
                source[ADDITIONAL_PUBLIC_KEYS_SECRET_ENV].strip(),
                project=project,
                variable=ADDITIONAL_PUBLIC_KEYS_SECRET_ENV,
            ),
        )


class CapabilityKeyRuntime:
    def __init__(
        self,
        *,
        config: CapabilityKeyRuntimeConfig,
        signingKeyProvider: CapabilitySigningKeyProvider,
        clock: Callable[[], int],
        monotonicClock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        jitter: Callable[[float], float] | None = None,
    ) -> None:
        self._config = config
        self._signingKeyProvider = signingKeyProvider
        # Wall-clock Unix seconds. Unused by the key runtime itself; held so the
        # constructor matches the user-token runtime's.
        self._clock = clock
        self._monotonicClock = monotonicClock
        self._sleep = sleep
        self._jitter = jitter or (lambda maximum: random.uniform(0, maximum))
        self._reloadLock = asyncio.Lock()
        self._pollTask: asyncio.Task[None] | None = None
        # `monotonicClock()` read just before the last successful load began
        # reading the secrets, so the age counts from no later than the moment
        # the signing key was observed; None before the first.
        self._lastLoadAt: float | None = None
        # Set when the stale ERROR has been logged; reset by a successful load,
        # so it is logged once per stale episode.
        self._staleLogged = False

    async def async_loadInitial(self) -> SigningKeySnapshot:
        async with self._reloadLock:
            return await self._async_load(KeyLoadOperation.STARTUP)

    async def async_reload(self) -> SigningKeySnapshot:
        async with self._reloadLock:
            return await self._async_load(KeyLoadOperation.RELOAD)

    def startPolling(self) -> None:
        if self._pollTask is not None:
            raise RuntimeError("signing-key polling already started")
        self._signingKeyProvider.getSnapshot()
        self._pollTask = asyncio.create_task(
            self._async_pollLoop(),
            name="capability-token-signing-key-poll",
        )

    async def async_close(self) -> None:
        pollTask = self._pollTask
        self._pollTask = None
        if pollTask is None:
            return
        pollTask.cancel()
        try:
            await pollTask
        except asyncio.CancelledError:
            pass

    async def async_checkReady(self) -> None:
        self._getFreshSnapshot()

    def getSigningKeySnapshot(self) -> SigningKeySnapshot:
        return self._getFreshSnapshot()

    def getVerificationKeysJson(self) -> str:
        return renderCapabilityJwks(self._getFreshSnapshot().publicJwks)

    def isStale(self) -> bool:
        """True before the first successful load and once the last one is at
        least `signingKeyMaxAgeSeconds` old."""
        lastLoadAt = self._lastLoadAt
        if lastLoadAt is None:
            return True
        # `>=`, not `>`: stale the moment the age reaches the bound, as
        # `api/key_cache.py` reads its own.
        return (
            self._readMonotonicClock() - lastLoadAt
            >= self._config.signingKeyMaxAgeSeconds
        )

    def _getFreshSnapshot(self) -> SigningKeySnapshot:
        # With nothing installed the provider's own error stands; staleness is
        # a property of an installed snapshot.
        snapshot = self._signingKeyProvider.getSnapshot()
        if self.isStale():
            self._logStaleOnce()
            raise CapabilitySigningKeyStaleError()
        return snapshot

    def _logStaleOnce(self) -> None:
        if self._staleLogged:
            return
        self._staleLogged = True
        _LOG.error(
            f"Capability Token signing-key snapshot is stale: no load has "
            f"succeeded in {self._config.signingKeyMaxAgeSeconds} s; minting "
            f"and the JWKS fail closed until one does"
        )

    async def _async_load(self, operation: KeyLoadOperation) -> SigningKeySnapshot:
        readStartedAt = self._readMonotonicClock()
        # Evaluated before the read: a reload over a stale snapshot validates
        # the candidate as startup does (the provider's refusal rule).
        installedIsStale = self.isStale()
        try:
            snapshot = await asyncio.to_thread(
                self._signingKeyProvider.reload, installedIsStale=installedIsStale
            )
        except Exception:
            _LOG.error(f"Capability Token signing-key {operation.value} load failed")
            raise
        self._lastLoadAt = readStartedAt
        self._staleLogged = False
        currentKey = snapshot.currentKey
        _LOG.info(
            f"Capability Token signing-key {operation.value} load succeeded "
            f"kid={currentKey.publicJwk.keyId} "
            f"secret_version={currentKey.secretVersion}"
        )
        return snapshot

    async def _async_pollLoop(self) -> None:
        scheduledBase = self._readMonotonicClock()
        while True:
            scheduledBase += self._config.signingKeyPollSeconds
            scheduledAt = scheduledBase + self._readJitter(
                self._config.signingKeyPollJitterSeconds
            )
            await self._async_sleepUntil(scheduledAt)
            await self._async_pollWithRetries(
                retryDeadline=scheduledBase + self._config.signingKeyPollSeconds
            )

    async def _async_pollWithRetries(self, *, retryDeadline: float) -> None:
        retrySeconds = self._config.signingKeyRetryInitialSeconds
        while True:
            priorSnapshot = self._signingKeyProvider.getSnapshot()
            try:
                snapshot = await self.async_reload()
            except CapabilitySigningKeyError as exc:
                outcome = (
                    KeyPollOutcome.RETRIABLE_FAILURE
                    if exc.retriable
                    else KeyPollOutcome.NON_RETRIABLE_FAILURE
                )
                self._logPoll(outcome)
                if not exc.retriable:
                    return
                retryDelay = max(1.0, self._readJitter(retrySeconds))
                if self._readMonotonicClock() + retryDelay >= retryDeadline:
                    return
                await self._sleep(retryDelay)
                retrySeconds = min(
                    retrySeconds * 2,
                    self._config.signingKeyRetryMaximumSeconds,
                )
                continue
            except Exception:
                self._logPoll(KeyPollOutcome.NON_RETRIABLE_FAILURE)
                return
            self._logPoll(
                KeyPollOutcome.UNCHANGED
                if snapshot is priorSnapshot
                else KeyPollOutcome.CHANGED
            )
            return

    def _logPoll(self, outcome: KeyPollOutcome) -> None:
        message = f"Capability Token signing-key poll outcome={outcome.value}"
        if outcome in (
            KeyPollOutcome.CHANGED,
            KeyPollOutcome.UNCHANGED,
        ) or not self.isStale():
            _LOG.info(message)
            return
        # A failed poll while stale: the crossing, if no read has logged it
        # yet, and a retriable failure at ERROR rather than INFO.
        self._logStaleOnce()
        if outcome is KeyPollOutcome.RETRIABLE_FAILURE:
            _LOG.error(message)
        else:
            _LOG.info(message)

    async def _async_sleepUntil(self, deadline: float) -> None:
        await self._sleep(max(0.0, deadline - self._readMonotonicClock()))

    def _readMonotonicClock(self) -> float:
        value = self._monotonicClock()
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("monotonicClock must return a number")
        return float(value)

    def _readJitter(self, maximum: float) -> float:
        value = self._jitter(maximum)
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or value < 0
            or value > maximum
        ):
            raise ValueError("jitter must return a bounded non-negative value")
        return float(value)


def _validateBoundedInt(
    *,
    value: int,
    label: str,
    minimum: int,
    maximum: int | None = None,
) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{label} must be at least {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{label} must be at most {maximum}")
