"""App id -> active job resolution for the data-plane routes (boundary design §9, §11, §12).

`POST /v1/apps/{app_id}:invoke` and `:inject` name an app, as the pre-gateway
SDK and lumectl did; the data plane never names the job (a keyed invoke's 202
carries only an opaque pin of it, `idempotency.deriveJobPin`). `AppResolver` answers which
job holds the app id, from two Flow Server reads:

- `GetJobIngressLinkRefByAppId`: the newest non-terminal job of this cluster
  holding the app id, whatever its type (an asynchronous job is answered too,
  with empty sync handles) and whatever its status (`SUBMITTED`, `CREATED`,
  `STARTED` or `CANCEL_PENDING`); `NOT_FOUND` when none does;
- `GetJobInjectionMetadata` for that job: its type, status, cluster and
  producer handle, as stored.

**The cache** (design §9's rule). An entry is kept for `ttlSeconds` on the
injected `clock`, at most `maxEntries` of them, least recently used first out,
and only for a job found `STARTED`: absence is never cached, and neither is a
job not yet started (or cancelling), so a job started or submitted right after
a refusal is found by the next call. Concurrent resolutions of one app id
share one read (single-flight); the read is awaited shielded, so one caller's
deadline ends that caller's wait, not the read. The read (both RPCs together)
is bounded by `readSeconds`, the gateway's own bound
(`deadlines.SHARED_READ_SECONDS`, the sync session creation's), never by any
caller's deadline: a short one would fail the read for every longer waiter,
and an absent one would leave it unbounded for all of them. A read that fails
or outlives that bound (504 `DEADLINE_EXCEEDED`, retryable, through
`mapFlowError`) is forgotten, so the next call resolves again. A Flow Server
failure maps through `mapFlowError` and is not cached.

**Using an entry** (`async_callForActiveJob`). The resolved job must be
`STARTED` (`SUBMITTED` or `CREATED`: 409 `JOB_NOT_STARTED`, retryable; a
terminal one, which only a race between the two reads returns: 404
`JOB_NOT_FOUND`; `CANCEL_PENDING`: 409 `FAILED_PRECONDITION`) and of the
route's type (else 409 `FAILED_PRECONDITION`). A call whose failure is one of
the route's `retryOn` codes -- the ones that mean nothing was sent and the
job may no longer be the app's -- invalidates the entry it used and, when that
entry came from the cache, resolves once more and calls once more. An error
marked `sent` (it may have reached the substrate: a keyed invoke's create or
scatter was attempted) is never retried, whatever its code: a keyed reply too large
to retain is `FAILED_PRECONDITION` but has run. Any other
failure (an unknown outcome, a limit, a dependency outage after send) keeps the
entry: it says nothing about which job holds the app id.

**A pinned call** (a keyed invoke resent after a 202, design §11) names the
started job its call runs on: `matchesPin`. A resolution that does not match
is never called: from the cache, the entry is invalidated and the app
resolved once more; fresh, it is `pinMissedError()` (504 `OUTCOME_UNKNOWN`),
nothing sent. So is every refusal meaning the app has no started job of the
route's type -- `JOB_NOT_FOUND`, `NOT_FOUND` (the job deleted), `JOB_NOT_STARTED`, `FAILED_PRECONDITION` --
since a started job never becomes not started: the pinned job is gone or
replaced. Transient failures (Flow Server unavailable, a timeout) stay as they
are.

Nothing here logs a handle; events carry only the app id and job id.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
import re
import time
from typing import TypeVar
import uuid

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.cluster_api.deadlines import SHARED_READ_SECONDS
from lumecode.actgraph.runtime.v1.cluster_api.errors import (
    ApiError,
    jobNotFoundError,
    jobNotStartedError,
)
from lumecode.actgraph.runtime.v1.cluster_api.flow_adapter import FlowAdapter

__all__ = [
    "APP_ID_PATTERN",
    "DEFAULT_APP_RESOLUTION_TTL_SECONDS",
    "STARTED_STATUS",
    "AppResolver",
    "ResolvedJob",
]

#: The app id pattern, applied at submit and in the data-plane path (design §9).
APP_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
DEFAULT_APP_RESOLUTION_TTL_SECONDS = 30.0
#: Flow Server's persisted statuses (`flow_server.py`).
STARTED_STATUS = "STARTED"
_NOT_STARTED_STATUSES = frozenset({"SUBMITTED", "CREATED"})
_TERMINAL_STATUSES = frozenset({"FINISHED", "FAILED", "CANCELLED"})
#: The refusals that, for a call pinned to a started job, mean that job is no
#: longer the app's started job of the route's type.
# `NOT_FOUND` too: Flow Server no longer knows the job (deleted between the app
# resolution and the session's `GetJobInjectionMetadata`), nothing sent.
_PINNED_JOB_GONE = frozenset(
    {"JOB_NOT_FOUND", "NOT_FOUND", "JOB_NOT_STARTED", "FAILED_PRECONDITION"}
)

_LOG = lumesof_logging.getLogger(__name__)

_T = TypeVar("_T")


@dataclass(frozen=True)
class ResolvedJob:
    """The job holding an app id, as Flow Server stores it; the handle stripped."""

    app_id: str
    job_id: uuid.UUID
    job_type: str
    status: str
    cluster_id: str
    producer_handle: str


@dataclass
class _Entry:
    job: ResolvedJob
    expiresAt: float


class AppResolver:
    def __init__(
        self,
        *,
        flowAdapter: FlowAdapter,
        ttlSeconds: float,
        maxEntries: int,
        clock: Callable[[], float] = time.monotonic,
        readSeconds: float = SHARED_READ_SECONDS,
    ) -> None:
        if not ttlSeconds > 0:
            raise ValueError("ttlSeconds must be above 0")
        if not readSeconds > 0:
            raise ValueError("readSeconds must be above 0")
        if maxEntries < 1:
            raise ValueError("maxEntries must be at least 1")
        self._flowAdapter = flowAdapter
        self._ttlSeconds = ttlSeconds
        self._maxEntries = maxEntries
        self._clock = clock
        self._readSeconds = readSeconds
        self._cache: OrderedDict[str, _Entry] = OrderedDict()
        #: The one resolution in flight per app id; every caller for it waits on it.
        self._fetches: dict[str, asyncio.Task[ResolvedJob]] = {}

    async def async_resolve(
        self, appId: str, *, loopDeadline: float | None, useCache: bool = True
    ) -> tuple[ResolvedJob, bool]:
        """The job holding `appId`, and whether it came from the cache.

        `loopDeadline` is on the event loop's clock (None: no bound); past it,
        `TimeoutError`. `ApiError` when Flow Server refuses or fails.
        """
        if useCache:
            cached = self._cachedJob(appId)
            if cached is not None:
                return cached, True
        async with asyncio.timeout_at(loopDeadline):
            return await self._async_sharedFetch(appId), False

    def invalidate(self, appId: str, job: ResolvedJob) -> None:
        """Drop `appId`'s entry if it is still `job`; a newer one is left alone."""
        entry = self._cache.get(appId)
        if entry is not None and entry.job is job:
            del self._cache[appId]

    async def async_callForActiveJob(
        self,
        appId: str,
        call: Callable[[ResolvedJob], Awaitable[_T]],
        *,
        jobType: str,
        wrongTypeMessage: str,
        retryOn: Collection[str],
        loopDeadline: float | None,
        deadlineError: Callable[[], ApiError],
        matchesPin: Callable[[ResolvedJob], bool] | None = None,
        pinMissedError: Callable[[], ApiError] | None = None,
    ) -> _T:
        """`call` on the started job of type `jobType` holding `appId`.

        A failure whose code is in `retryOn` invalidates the entry used and,
        if it was cached, is retried once on a fresh resolution -- unless it
        is `sent` (it may have reached the substrate: its create or scatter was
        attempted), which is raised as is. A deadline
        that ends while resolving is `deadlineError()`: nothing was sent.

        With `matchesPin` (and `pinMissedError`, given together), the call is
        pinned to one started job: see the module docstring.
        """
        pinned = matchesPin is not None
        if pinned != (pinMissedError is not None):
            raise ValueError("matchesPin and pinMissedError are given together or not at all")
        useCache = True
        while True:
            try:
                job, fromCache = await self.async_resolve(
                    appId, loopDeadline=loopDeadline, useCache=useCache
                )
            except TimeoutError:
                raise deadlineError() from None
            except ApiError as error:
                if pinned and error.code in _PINNED_JOB_GONE:
                    raise pinMissedError() from error
                raise
            if pinned and not matchesPin(job):
                self.invalidate(appId, job)
                if fromCache:
                    _LOG.info(
                        "a cached app resolution does not match a pinned call; "
                        "resolving the app again",
                        attrs={"app_id": appId, "job_id": str(job.job_id)},
                    )
                    useCache = False
                    continue
                raise pinMissedError()
            try:
                try:
                    _requireActive(job, jobType=jobType, wrongTypeMessage=wrongTypeMessage)
                except ApiError as error:
                    if pinned and error.code in _PINNED_JOB_GONE:
                        # The pinned job, no longer the app's started job: a
                        # cached entry is read again once, a fresh one is gone.
                        self.invalidate(appId, job)
                        if fromCache:
                            useCache = False
                            continue
                        raise pinMissedError() from error
                    # Unpinned: the retry below, as for a refused call.
                    raise
                return await call(job)
            except ApiError as error:
                if pinned and not error.sent and error.code in _PINNED_JOB_GONE:
                    # The pinned job ended between the read and the call (its
                    # session refused it), nothing sent: the same answer as a
                    # read that no longer finds it.
                    self.invalidate(appId, job)
                    if fromCache:
                        useCache = False
                        continue
                    raise pinMissedError() from error
                # `sent`: the call may have reached the substrate (its create
                # or scatter was attempted), whatever its code;
                # resending it on another resolution could run it twice.
                if error.sent or error.code not in retryOn:
                    raise
                self.invalidate(appId, job)
                if not fromCache:
                    raise
                _LOG.info(
                    "a call on a cached app resolution failed; resolving the app again",
                    attrs={"app_id": appId, "job_id": str(job.job_id), "error_code": error.code},
                )
                useCache = False

    async def async_close(self) -> None:
        fetches = list(self._fetches.values())
        for task in fetches:
            task.cancel()
        await asyncio.gather(*fetches, return_exceptions=True)

    # ------------------------------------------------------------ internals

    def _cachedJob(self, appId: str) -> ResolvedJob | None:
        entry = self._cache.get(appId)
        if entry is None:
            return None
        if self._clock() >= entry.expiresAt:
            del self._cache[appId]
            return None
        self._cache.move_to_end(appId)
        return entry.job

    async def _async_sharedFetch(self, appId: str) -> ResolvedJob:
        task = self._fetches.get(appId)
        if task is None:
            # Bounded by the gateway, not by this caller's deadline: a hung
            # Flow Server fails the read and it is forgotten rather than kept
            # for every later caller to wait on, and no waiter's deadline ends
            # it for the others.
            task = asyncio.create_task(
                self._async_fetch(appId, self._readSeconds), name=f"app-resolution-{appId}"
            )
            self._fetches[appId] = task
            task.add_done_callback(lambda done, key=appId: self._forgetFetch(key, done))
        # Shielded: one waiter's cancellation (its client gone, or its
        # deadline) must not cancel the read the others are waiting on.
        return await asyncio.shield(task)

    def _forgetFetch(self, appId: str, task: asyncio.Task) -> None:
        if self._fetches.get(appId) is task:
            del self._fetches[appId]
        # Retrieved so a read whose waiters have all gone is not reported as
        # "exception was never retrieved".
        if not task.cancelled():
            task.exception()

    async def _async_fetch(self, appId: str, timeoutSeconds: float) -> ResolvedJob:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeoutSeconds
        try:
            ingress = await self._flowAdapter.async_getJobIngressLinkRefByAppId(
                appId, timeoutSeconds=timeoutSeconds
            )
        except ApiError as error:
            if error.code == "NOT_FOUND":
                raise jobNotFoundError() from None
            raise
        try:
            jobId = uuid.UUID(ingress.job_id)
        except ValueError:
            _LOG.warning(
                "flow server answered an app id with a job id that is not a UUID",
                attrs={"app_id": appId},
            )
            raise ApiError(
                code="INTERNAL", message="internal error", http_status=500, retryable=False
            ) from None
        try:
            metadata = await self._flowAdapter.async_getJobInjectionMetadata(
                jobId,
                timeoutSeconds=max(deadline - loop.time(), 0.0),
            )
        except ApiError as error:
            if error.code == "NOT_FOUND":
                # Deleted between the two reads.
                raise jobNotFoundError() from None
            raise
        job = ResolvedJob(
            app_id=appId,
            job_id=jobId,
            job_type=metadata.job_type,
            status=metadata.status,
            cluster_id=metadata.cluster_id,
            # Stripped as Flow Server's own inject path strips it: it is
            # returned as stored.
            producer_handle=metadata.producer_handle.strip(),
        )
        if job.status == STARTED_STATUS:
            self._cache[appId] = _Entry(job=job, expiresAt=self._clock() + self._ttlSeconds)
            self._cache.move_to_end(appId)
            while len(self._cache) > self._maxEntries:
                self._cache.popitem(last=False)
            _LOG.debug(
                "cached an app resolution", attrs={"app_id": appId, "job_id": str(jobId)}
            )
        return job


def _requireActive(job: ResolvedJob, *, jobType: str, wrongTypeMessage: str) -> None:
    if job.status in _NOT_STARTED_STATUSES:
        raise jobNotStartedError()
    if job.status in _TERMINAL_STATUSES:
        # Ended between the two reads: the app has no active job.
        raise jobNotFoundError()
    if job.status != STARTED_STATUS:
        raise ApiError(
            code="FAILED_PRECONDITION",
            message="job is not running",
            http_status=409,
            retryable=False,
        )
    if job.job_type != jobType:
        raise ApiError(
            code="FAILED_PRECONDITION", message=wrongTypeMessage, http_status=409, retryable=False
        )
