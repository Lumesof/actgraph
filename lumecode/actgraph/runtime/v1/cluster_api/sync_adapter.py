"""The gateway's synchronous invocation sessions (managed cluster API boundary design §11).

`POST /v1/apps/{app_id}:invoke` runs over `OpNetSubstrateSyncClient`, the
client the SDK's `SyncJobClient` built before the gateway: the gateway
relocates it and reimplements none of it. The route resolves the app id to its
job (`app_resolver.py`); `SyncAdapter` owns one client (a *session*) per
running synchronous job, keyed by that job id, and multiplexes every invoke
for that job over it.

**One process per return handle.** A session's gather worker acks every reply
whose trace it does not hold as an orphan, and every client of a job reads
the same persisted return-consumer handle, so two processes invoking one job
strand each other's callers (§4, §11.1). The gateway therefore runs exactly
one replica (`ClusterApiGatewayComponent`: `replicas: 1`, `Recreate`), and
within it this adapter keeps exactly one session per job.

**Creating a session.** The first invoke for a job reads
`GetJobInjectionMetadata` once (concurrent first invokes share the read and
the creation). The job must be `STARTED`, `SYNCHRONOUS` (Flow Server's
`_JOB_TYPE_SYNCHRONOUS`, `flow_server/flow_server.py`) and carry an app id,
else `FAILED_PRECONDITION` (409), not cached. The session factory
(`OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService`) resolves the
job's handles by *app id*, and an app id moves to a newer job once the old one
ends, so `GetJobIngressLinkRefByAppId` is read before and after the factory:
both must name this job, or the session is closed and the invoke refused
409. (The factory does not expose the job it resolved; a job id is unique and
an app id only ever moves to a newer job, so "this job" on both sides of the
factory's own read means its read named this job too.) A Flow Server failure
maps through `mapFlowError`, except that the factory finding no running job for
the app id is the same 409 as the read before it; anything else the factory
raises (Config Query or its configuration unreachable or malformed), or a
factory that outlives `_SESSION_CREATE_SECONDS`, is 503 `UNAVAILABLE`,
retryable. A creation the drain cancels answers its waiters 503, shutting down.
Each invoke waits for the creation under its own deadline (below): one that
ends first is 504 `DEADLINE_EXCEEDED`, retryable, nothing sent, and the
creation, awaited shielded, runs on for the other waiters, and is cached for
later invokes. So that a Flow Server that never answers fails a creation,
which is then forgotten, rather than keep it for every later invoke to wait
on, the two reads and the factory are each bounded by `_SESSION_CREATE_SECONDS`
(the gateway's bound on its own shared work, not on any caller: a read past it
is 504 `DEADLINE_EXCEEDED`, retryable). Not the starting invoke's deadline: a
creation outliving a short one would then fail for every waiter and be
re-run by the next invoke, never cached.

**Limits, before anything is sent (§11).** A global and a per-job cap on
invokes in flight, each taken without waiting, and a bound on cached sessions:
a refusal is 429 `RESOURCE_EXHAUSTED`, retryable, and sends nothing. Keyed
invokes count against them like any other. A deadline already past when the
call would be sent is 504 `DEADLINE_EXCEEDED`, also before anything is sent:
retryable for an unkeyed invoke, not for a keyed one, whose client's window
for the key has closed. The caller sends only `timeout_ms` (60 s when absent,
§9); the route turns it into an absolute deadline when the request arrives,
before the app is resolved, and passes it as the invocation's
`deadline_unix_ms`. The deadline handed to the client is, for an unkeyed
invoke, the earlier of that and now + `timeout_ms`
(`deadlines.callerDeadlineMs`, as the inject adapter computes its own), so
that same deadline, and for a keyed one exactly `deadline_unix_ms`.

**The call** runs as a task this adapter owns, awaited shielded, exactly as
the Flow adapter runs a mutating RPC: a client that disconnects, or a handler
that is cancelled, leaves the call running to its deadline, so its reply is
still consumed and acked by this session rather than left for the substrate
to redeliver as an orphan (§11.1). It is never retried here.

**Idempotency keys (§11).** An invoke whose body carries an
`idempotency_key` comes with a master message id and a trace id the route
derived from it and the resolved job (`idempotency.deriveMessageId`,
`deriveTraceId`), and goes through the client's keyed entry
(`OpNetSubstrateSyncClient.async_callKeyed`): it creates the key's Promise root
in the job's ingress namespace, scatters the call under the master id, and awaits
the root, whose reply the session's gather worker stores before acking it.
Every invoke with the key for the job -- first or repeat, the first still in
flight or finished, on this gateway or after a restart -- gets the first call's
reply, and the job sees the call once. The client's outcomes map as §11's
table:

- the stored reply: 200;
- `KeyedReplyTooLargeError` (the call ran; its reply is over the substrate's
  inline limit): 400 `FAILED_PRECONDITION` "performed; its reply is too large
  to retain for an idempotent call", not retryable, with the envelope's
  `reason` `REPLY_TOO_LARGE_REASON`, to every request with the key;
- `KeyedCallWindowClosedError` (the create answered `obsolete`): 409
  `ALREADY_EXISTS` "this idempotency key was already used and its window has
  closed; its outcome is not retained", not retryable;
- `KeyedCallQuotaExceededError` (the job's ingress namespace is at its
  live-root quota; nothing was scattered): 429 `RESOURCE_EXHAUSTED`, retryable;
- `OutcomeUnknownError` (the deadline reached, the root reclaimed while
  awaited, a stale key): 504 `OUTCOME_UNKNOWN`, not retryable;
- `RetryableTransportError` (exactly that type: the create, the scatter or the
  await got no answer before the deadline): 503 `UNAVAILABLE`, retryable --
  the scatter may have committed, so the route does not resend it on a fresh
  resolution; the client decides: resending the same key and deadline to the
  same job is safe; if the app's job has been replaced, a resend is a new call
  on the new job;
- `KeyedCallStillRunningError` (the request reached its ceiling, below,
  before the call's deadline, with the call still running): 202
  `CALL_IN_PROGRESS`, retryable, carrying the route's opaque pin of the job
  as the envelope's `job_pin`; the call goes on, and a resend with the same key
  awaits it again under its own ceiling. The resend carries that pin as
  `expected_job_pin`, and the route answers it 504 `OUTCOME_UNKNOWN`, nothing
  sent, when the app no longer resolves to that started job (`jobs_routes.py`).

**The request ceiling (§9).** Every invoke comes with the request's ceiling,
`holdUnixMs`: its arrival plus `REQUEST_HOLD_SECONDS`, on the gateway's clock
(the route's arrival instant, the deadline's). It bounds the wait for the
session as the deadline does; reached first there, nothing was sent: a keyed
invoke answers 503 `UNAVAILABLE`, retryable, an unkeyed one 504
`DEADLINE_EXCEEDED`, retryable. A keyed call's client gets it as
`awaitUntilMs`, which bounds only this request's await, never the call's root
or deadline. An unkeyed invoke's deadline is never past its ceiling (its
`timeout_ms` is at most 90 s), and the request waits for its call to the
earlier of the deadline plus `_CALL_WAIT_GRACE_SECONDS` and the ceiling; a
keyed one to the earlier of its deadline and its ceiling, plus that grace,
a backstop the client's own bound makes unreachable. So no request outlives
its ceiling by more than the grace.

**Outcomes.** "Not sent" and "unknown" stay distinct on every path:

- refused before the call (caps, a closed session, a past deadline or
  ceiling, or one that ends while the session is created, shutdown): nothing
  was sent, retryable;
- a keyed invoke's outcomes, above;
- an unkeyed invoke's `RetryableTransportError` (exactly that type): its
  retry loop saw no attempt fail after reaching the wire, 503 `UNAVAILABLE`,
  retryable;
- anything else out of the call -- `OutcomeUnknownError`, every
  `TimeoutError`, a session closed under the call, a failed reply -- is 504
  `OUTCOME_UNKNOWN`, not retryable: the scatter may have committed and the
  application may have run.

**Lifetime.** `async_sweepOnce` (every `sweepIntervalSeconds`, from the app's
lifespan) closes sessions idle for `idleSeconds` with nothing in flight, and
reads `GetJobStatus` for every cached job, a few at a time and within one
sweep interval. The reads go in job-id order, rotated so that the next sweep
starts at the first session this one did not read, so a Flow Server too slow
to answer them all in one interval still reaches every job over successive
sweeps. A job no longer
`STARTED` stops admitting (409 "job is not running") and its session closes
once its calls drain. `async_drainAndClose` (shutdown) stops admission (503, retryable),
waits up to `drainSeconds` for calls in flight, then closes every session; a
call still pending ends `OUTCOME_UNKNOWN`.

Nothing here logs a payload, a handle or a target; the debug events for a
session carry only its job id, and a failed call logs only the exception's
type, because the client's messages name targets and handles.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import time
import uuid

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.cluster_api.deadlines import (
    SHARED_READ_SECONDS,
    callerDeadlineMs,
)
from lumecode.actgraph.runtime.v1.cluster_api.errors import (
    REPLY_TOO_LARGE_REASON,
    ApiError,
    callInProgressError,
    outcomeUnknownError,
    requestHoldReachedBeforeSendError,
)
from lumecode.actgraph.runtime.v1.cluster_api.flow_adapter import (
    FLOW_ERRORS,
    FlowAdapter,
    mapFlowError,
)
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    KeyedCallQuotaExceededError,
    KeyedCallStillRunningError,
    KeyedCallWindowClosedError,
    KeyedReplyTooLargeError,
    OpNetSubstrateSyncClient,
    OutcomeUnknownError,
    RetryableTransportError,
    SyncReply,
)

__all__ = [
    "DEFAULT_SWEEP_INTERVAL_SECONDS",
    "SYNCHRONOUS_JOB_TYPE",
    "SessionFactory",
    "SyncAdapter",
    "SyncInvocation",
    "deadlinePassedBeforeSend",
]

#: Flow Server's persisted type of a synchronous job: `_JOB_TYPE_SYNCHRONOUS`
#: in `flow_server/flow_server.py`.
SYNCHRONOUS_JOB_TYPE = "SYNCHRONOUS"
_STARTED_STATUS = "STARTED"

#: How often the sweeper evicts idle sessions and re-reads job status.
DEFAULT_SWEEP_INTERVAL_SECONDS = 30.0
#: How long past its deadline a request waits for its call before it answers
#: `OUTCOME_UNKNOWN` itself. The client bounds the call by the same deadline;
#: this only keeps a request from outliving a call that does not.
_CALL_WAIT_GRACE_SECONDS = 5.0
#: How long shutdown waits, after closing the sessions, for the calls they
#: woke to finish answering.
_CLOSE_SETTLE_SECONDS = 5.0
#: How long the session factory, and each of the metadata and ownership
#: reads around it, may take: the factory's grpclib unary calls to Flow Server
#: and Config Query carry no deadline of their own, and a creation is shared
#: by every invoke for the job. Each invoke waits for it under its own deadline.
_SESSION_CREATE_SECONDS = SHARED_READ_SECONDS
#: How many `GetJobStatus` reads one sweep runs at once.
_SWEEP_STATUS_CONCURRENCY = 8

#: `OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService`'s shape.
SessionFactory = Callable[..., Awaitable[OpNetSubstrateSyncClient]]

_LOG = lumesof_logging.getLogger(__name__)


@dataclass(frozen=True)
class SyncInvocation:
    payload: bytes
    payload_type_url: str
    #: An `OpNetPayloadType.SerializationFormat` value name: `PROTO`, `JSON`, `CUSTOM`.
    payload_serialization_format: str
    #: The call's absolute deadline in unix milliseconds, which the route
    #: takes from `timeout_ms` on arrival; 0 means none. Required (above 0)
    #: with `idempotency_key`, and then the call's deadline.
    deadline_unix_ms: int
    #: The caller's timeout.
    timeout_ms: int | None
    #: The caller's key, or None; the route derives the master message id
    #: and trace id from it per resolved job.
    idempotency_key: str | None = None


@dataclass
class _Session:
    jobId: uuid.UUID
    client: OpNetSubstrateSyncClient
    lastActivity: float
    inFlight: int = 0
    admitting: bool = True
    closing: asyncio.Task | None = None


def _failedPrecondition(message: str) -> ApiError:
    return ApiError(code="FAILED_PRECONDITION", message=message, http_status=409, retryable=False)


def _resourceExhausted(message: str, *, sent: bool = False) -> ApiError:
    return ApiError(
        code="RESOURCE_EXHAUSTED", message=message, http_status=429, retryable=True, sent=sent
    )


def _shuttingDown() -> ApiError:
    return ApiError(
        code="UNAVAILABLE",
        message="the cluster API is shutting down",
        http_status=503,
        retryable=True,
    )


def _outcomeUnknown(*, sent: bool = False) -> ApiError:
    error = outcomeUnknownError("the invocation's outcome is unknown; it may have run")
    error.sent = sent
    return error


def deadlinePassedBeforeSend(*, keyed: bool) -> ApiError:
    """504 `DEADLINE_EXCEEDED`, nothing sent; not retryable for a keyed invoke.

    A keyed invoke's client's window for the key has closed, and only the
    client can decide to open a new one (design §9).
    """
    return ApiError(
        code="DEADLINE_EXCEEDED",
        message="the deadline passed before the invocation was sent",
        http_status=504,
        retryable=not keyed,
    )


def _keyedReplyTooLarge() -> ApiError:
    return ApiError(
        code="FAILED_PRECONDITION",
        message="performed; its reply is too large to retain for an idempotent call",
        http_status=400,
        retryable=False,
        reason=REPLY_TOO_LARGE_REASON,
        sent=True,
    )


def _keyedWindowClosed() -> ApiError:
    return ApiError(
        code="ALREADY_EXISTS",
        message=(
            "this idempotency key was already used and its window has closed; "
            "its outcome is not retained"
        ),
        http_status=409,
        retryable=False,
        sent=True,
    )


def _keyedSubstrateUnavailable() -> ApiError:
    return ApiError(
        code="UNAVAILABLE",
        message=(
            "the job's substrate did not answer; resending the same idempotency key "
            "and deadline to the same job is safe; if the app's job has been replaced, "
            "a resend is a new call on the new job"
        ),
        http_status=503,
        retryable=True,
        sent=True,
    )


def _substrateUnavailable() -> ApiError:
    return ApiError(
        code="UNAVAILABLE",
        message="the job's substrate is unavailable; nothing was sent",
        http_status=503,
        retryable=True,
    )


_NOT_RUNNING_SYNC = "job is not a running synchronous job"


class SyncAdapter:
    def __init__(
        self,
        *,
        flowAdapter: FlowAdapter,
        flowServerTarget: str,
        configQueryTarget: str,
        caCertPath: str,
        maxSessions: int,
        idleSeconds: float,
        maxInFlight: int,
        maxInFlightPerJob: int,
        drainSeconds: float,
        sweepIntervalSeconds: float = DEFAULT_SWEEP_INTERVAL_SECONDS,
        sessionFactory: SessionFactory | None = None,
        clock: Callable[[], float] = time.monotonic,
        wallClockMs: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        for name, value in (
            ("maxSessions", maxSessions),
            ("maxInFlight", maxInFlight),
            ("maxInFlightPerJob", maxInFlightPerJob),
        ):
            if value < 1:
                raise ValueError(f"{name} must be at least 1")
        if not idleSeconds > 0 or not sweepIntervalSeconds > 0 or drainSeconds < 0:
            raise ValueError(
                "idleSeconds and sweepIntervalSeconds must be above 0; drainSeconds must not be negative"
            )
        self._flowAdapter = flowAdapter
        self._flowServerTarget = flowServerTarget
        self._configQueryTarget = configQueryTarget
        self._caCertPath = caCertPath
        self._maxSessions = maxSessions
        self._idleSeconds = idleSeconds
        self._maxInFlight = maxInFlight
        self._maxInFlightPerJob = maxInFlightPerJob
        self._drainSeconds = drainSeconds
        self._sweepIntervalSeconds = sweepIntervalSeconds
        self._sessionFactory: SessionFactory = (
            sessionFactory or OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService
        )
        self._clock = clock
        self._wallClockMs = wallClockMs
        self._sessions: dict[uuid.UUID, _Session] = {}
        #: The one session creation in flight per job; every invoke for that
        #: job waits on it.
        self._creations: dict[uuid.UUID, asyncio.Task[_Session]] = {}
        #: Calls in flight, each awaited shielded by the request that sent it.
        self._calls: set[asyncio.Task] = set()
        self._inFlight = 0
        self._closingSessions: set[asyncio.Task] = set()
        self._sweeper: asyncio.Task | None = None
        #: The job id the next sweep's status reads start at in the job-id
        #: order: the first session the last sweep did not read, or None.
        self._sweepResumeAt: uuid.UUID | None = None
        self._shuttingDown = False
        self._closed: asyncio.Task | None = None

    # ------------------------------------------------------------ inspection

    def cachedJobIds(self) -> list[uuid.UUID]:
        return list(self._sessions)

    def inFlight(self) -> int:
        return self._inFlight

    def isShuttingDown(self) -> bool:
        return self._shuttingDown

    # ------------------------------------------------------------- lifetime

    def start(self) -> None:
        """Start the sweeper; called from the app's lifespan startup."""
        if self._sweeper is None and not self._shuttingDown:
            self._sweeper = asyncio.create_task(
                self._async_sweepForever(), name="sync-session-sweeper"
            )

    async def async_drainAndClose(self) -> None:
        """Stop admission, drain calls in flight up to `drainSeconds`, close every session.

        Idempotent: a second caller waits for the first's drain.
        """
        if self._closed is None:
            self._closed = asyncio.create_task(self._async_drainAndClose(), name="sync-drain")
        await asyncio.shield(self._closed)

    async def _async_drainAndClose(self) -> None:
        self._shuttingDown = True
        sweeper, self._sweeper = self._sweeper, None
        if sweeper is not None:
            sweeper.cancel()
            await asyncio.gather(sweeper, return_exceptions=True)
        pending = set(self._calls)
        if pending:
            _LOG.info(
                f"draining {len(pending)} sync invocation(s) for up to {self._drainSeconds:g}s",
                attrs={"sync_invocations_in_flight": len(pending)},
            )
            _, pending = await asyncio.wait(pending, timeout=self._drainSeconds)
        if pending:
            _LOG.warning(
                f"closing sync sessions with {len(pending)} invocation(s) still in flight; "
                "their outcome is unknown",
                attrs={"sync_invocations_unknown": len(pending)},
            )
        creations = list(self._creations.values())
        for task in creations:
            task.cancel()
        await asyncio.gather(*creations, return_exceptions=True)
        sessions = list(self._sessions.values())
        self._sessions.clear()
        await asyncio.gather(
            *(self._async_closeClient(session, reason="shutdown") for session in sessions),
            *list(self._closingSessions),
            return_exceptions=True,
        )
        # Closing woke every pending call with an error; let each answer its
        # request before the server stops waiting for connections.
        if pending:
            await asyncio.wait(pending, timeout=_CLOSE_SETTLE_SECONDS)

    async def _async_sweepForever(self) -> None:
        while True:
            await asyncio.sleep(self._sweepIntervalSeconds)
            try:
                await self.async_sweepOnce()
            except Exception:
                _LOG.exception("sync session sweep failed")

    async def async_sweepOnce(self) -> None:
        """Evict idle sessions; stop admitting, and close once drained, those of ended jobs."""
        now = self._clock()
        idle = [
            session
            for session in self._sessions.values()
            if session.inFlight == 0 and now - session.lastActivity >= self._idleSeconds
        ]
        for session in idle:
            self._retire(session, reason="idle")
        # Closed before the sweep returns: an evicted session holds nothing open.
        await asyncio.gather(
            *(session.closing for session in idle if session.closing is not None),
            return_exceptions=True,
        )
        # The status reads run concurrently, a bounded number at a time, and
        # the whole pass is bounded by one sweep interval: a session whose
        # read did not finish keeps admitting until a later sweep reads it.
        # The reads go in job-id order, rotated to start at the session the
        # previous sweep recorded, so the next sweep starts at the first
        # session this one did not read rather than the same head again.
        admitting = sorted(
            (session for session in self._sessions.values() if session.admitting),
            key=lambda session: session.jobId,
        )
        if not admitting:
            return
        resumeAt = self._sweepResumeAt
        start = next(
            (
                index
                for index, session in enumerate(admitting)
                if resumeAt is not None and session.jobId >= resumeAt
            ),
            0,
        )
        admitting = admitting[start:] + admitting[:start]
        limit = asyncio.Semaphore(_SWEEP_STATUS_CONCURRENCY)
        #: Job ids whose read returned (an `ApiError` included); a read the
        #: timeout cancels is not here.
        completed: set[uuid.UUID] = set()

        async def _async_checkSession(session: _Session) -> None:
            async with limit:
                stillRunning = await self._async_isStillRunning(session.jobId)
                completed.add(session.jobId)
            if stillRunning or not session.admitting:
                return
            session.admitting = False
            _LOG.debug(
                "a sync session's job is no longer running; it stops admitting",
                attrs={"job_id": str(session.jobId)},
            )
            if session.inFlight == 0:
                self._retire(session, reason="job ended")

        try:
            async with asyncio.timeout(self._sweepIntervalSeconds):
                results = await asyncio.gather(
                    *(_async_checkSession(session) for session in admitting),
                    return_exceptions=True,
                )
        except TimeoutError:
            self._sweepResumeAt = self._firstUnread(admitting, completed)
            _LOG.warning(
                "a sync session status sweep outlived its interval; "
                "the next sweep starts at the first session this one did not read"
            )
            return
        self._sweepResumeAt = self._firstUnread(admitting, completed)
        # Every read finished before the first failure is reported, so none
        # is left running behind the sweep.
        for result in results:
            if isinstance(result, BaseException):
                raise result

    @staticmethod
    def _firstUnread(ordered: list[_Session], completed: set[uuid.UUID]) -> uuid.UUID | None:
        """The job id of the first session in `ordered` whose read did not complete, or None."""
        return next((session.jobId for session in ordered if session.jobId not in completed), None)

    async def _async_isStillRunning(self, jobId: uuid.UUID) -> bool:
        try:
            # Bounded by the sweep interval the caller runs it under.
            response = await self._flowAdapter.async_getJobStatus(jobId, timeoutSeconds=None)
        except ApiError as error:
            # Gone is not running; an outage is not evidence either way.
            return error.code != "NOT_FOUND"
        return response.status == flow_server_pb2.JOB_STATUS_STARTED

    def _retire(self, session: _Session, *, reason: str) -> None:
        """Drop `session` from the cache and close it in the background."""
        if self._sessions.get(session.jobId) is session:
            del self._sessions[session.jobId]
        session.admitting = False
        if session.closing is None:
            task = asyncio.create_task(
                self._async_closeClient(session, reason=reason),
                name=f"sync-session-close-{session.jobId}",
            )
            session.closing = task
            self._closingSessions.add(task)
            task.add_done_callback(self._closingSessions.discard)

    async def _async_closeClient(self, session: _Session, *, reason: str) -> None:
        try:
            await session.client.async_close()
        except Exception as exc:
            _LOG.warning(
                f"closing a sync session failed: {type(exc).__name__}",
                attrs={"job_id": str(session.jobId)},
            )
        _LOG.debug(
            f"closed a sync session ({reason})",
            attrs={"job_id": str(session.jobId), "sync_session_close_reason": reason},
        )

    # --------------------------------------------------------------- invoke

    async def async_invoke(
        self,
        jobId: uuid.UUID,
        invocation: SyncInvocation,
        *,
        holdUnixMs: int,
        masterMessageId: str | None = None,
        traceId: str | None = None,
        jobPin: str | None = None,
    ) -> SyncReply:
        """The job's reply to `invocation`: its bytes and their type URL and format.

        `holdUnixMs` is the request's ceiling in unix ms (its arrival plus
        `REQUEST_HOLD_SECONDS`). `masterMessageId` and `traceId` are the ids
        the route derived from the invocation's idempotency key, both given
        or neither; with them the call goes through the client's keyed entry
        and every repeat of the key gets the first call's reply. `jobPin`,
        given with them, is the job's opaque pin a 202 carries. `ApiError` on
        any refusal or failure.
        """
        keyed = masterMessageId is not None
        if keyed != (traceId is not None) or keyed != (jobPin is not None):
            raise ValueError(
                "masterMessageId, traceId and jobPin are given together or not at all"
            )
        if keyed and invocation.deadline_unix_ms <= 0:
            raise ValueError("a keyed invocation needs deadline_unix_ms above 0")
        if self._shuttingDown:
            raise _shuttingDown()
        if self._inFlight >= self._maxInFlight:
            raise _resourceExhausted("too many invocations in flight")
        # Reserved before any wait, so concurrent invokes cannot overshoot the cap.
        self._inFlight += 1
        handedOver = False
        try:
            nowMs = self._wallClockMs()
            if keyed:
                # Exactly the caller's: it is also the key's replay window.
                deadlineMs = invocation.deadline_unix_ms
            else:
                # The route always sets `timeout_ms` and the absolute
                # `deadline_unix_ms` it took on arrival, so there is a deadline.
                computed = callerDeadlineMs(
                    nowMs=nowMs,
                    deadlineUnixMs=invocation.deadline_unix_ms,
                    timeoutMs=invocation.timeout_ms,
                )
                assert computed is not None
                deadlineMs = computed
            self._refuseIfBoundPassed(nowMs, deadlineMs, holdUnixMs, keyed=keyed)
            try:
                # The creation is awaited shielded inside: this bound ends
                # this request's wait, not the creation other invokes share.
                async with asyncio.timeout((min(deadlineMs, holdUnixMs) - nowMs) / 1000.0):
                    session = await self._async_sessionFor(jobId)
            except TimeoutError:
                raise self._boundPassedBeforeSend(
                    self._wallClockMs(), deadlineMs, holdUnixMs, keyed=keyed
                ) from None
            if self._shuttingDown:
                raise _shuttingDown()
            if not session.admitting:
                raise _failedPrecondition("job is not running")
            if session.inFlight >= self._maxInFlightPerJob:
                raise _resourceExhausted("too many invocations in flight for this job")
            nowMs = self._wallClockMs()
            self._refuseIfBoundPassed(nowMs, deadlineMs, holdUnixMs, keyed=keyed)
            session.inFlight += 1
            session.lastActivity = self._clock()
            task = asyncio.create_task(
                self._async_call(
                    session, invocation, deadlineMs, holdUnixMs, masterMessageId, traceId, jobPin
                ),
                name=f"sync-invoke-{jobId}",
            )
            self._calls.add(task)
            task.add_done_callback(lambda done, owner=session: self._forgetCall(owner, done))
            handedOver = True
        finally:
            if not handedOver:
                self._inFlight -= 1
        graceMs = int(_CALL_WAIT_GRACE_SECONDS * 1000)
        if keyed:
            # The client ends its await at the ceiling itself; this is the backstop.
            waitUntilMs = min(deadlineMs, holdUnixMs) + graceMs
        else:
            # Never past the ceiling: a 90 s call answers within 90 s.
            waitUntilMs = min(deadlineMs + graceMs, holdUnixMs)
        waitSeconds = max((waitUntilMs - nowMs) / 1000.0, 0.0)
        try:
            async with asyncio.timeout(waitSeconds):
                # Shielded: the request going away (its client gone, its
                # handler cancelled) must not cancel a call already sent.
                return await asyncio.shield(task)
        except TimeoutError:
            if keyed and holdUnixMs < deadlineMs and self._wallClockMs() < deadlineMs:
                _LOG.warning(
                    "a keyed sync invocation outlived its request's ceiling; "
                    "answering it as still running",
                    attrs={"job_id": str(jobId)},
                )
                assert jobPin is not None
                raise callInProgressError(jobPin) from None
            _LOG.warning(
                "a sync invocation outlived its deadline; answering its outcome as unknown",
                attrs={"job_id": str(jobId)},
            )
            raise _outcomeUnknown(sent=keyed) from None

    @staticmethod
    def _boundPassedBeforeSend(
        nowMs: int, deadlineMs: int, holdUnixMs: int, *, keyed: bool
    ) -> ApiError:
        """The refusal, nothing sent, once the deadline or the ceiling has ended the wait.

        The deadline wins when it has passed or is the earlier bound: a keyed
        call whose window has closed is not retryable.
        """
        if deadlineMs <= nowMs or deadlineMs <= holdUnixMs:
            return deadlinePassedBeforeSend(keyed=keyed)
        return requestHoldReachedBeforeSendError(keyed=keyed)

    @classmethod
    def _refuseIfBoundPassed(
        cls, nowMs: int, deadlineMs: int, holdUnixMs: int, *, keyed: bool
    ) -> None:
        if min(deadlineMs, holdUnixMs) <= nowMs:
            raise cls._boundPassedBeforeSend(nowMs, deadlineMs, holdUnixMs, keyed=keyed)

    def _forgetCall(self, session: _Session, task: asyncio.Task) -> None:
        self._calls.discard(task)
        self._inFlight -= 1
        session.inFlight -= 1
        session.lastActivity = self._clock()
        # Retrieved so a call whose request has gone is not reported as
        # "exception was never retrieved"; a request still waiting gets the
        # same exception from `shield`.
        if not task.cancelled():
            task.exception()
        if not session.admitting and session.inFlight == 0 and not self._shuttingDown:
            self._retire(session, reason="job ended")

    async def _async_call(
        self,
        session: _Session,
        invocation: SyncInvocation,
        deadlineMs: int,
        holdUnixMs: int,
        masterMessageId: str | None,
        traceId: str | None,
        jobPin: str | None,
    ) -> SyncReply:
        payloadSerializationFormat = opnet_types_pb2.OpNetPayloadType.SerializationFormat.Value(
            invocation.payload_serialization_format
        )
        if masterMessageId is not None:
            assert traceId is not None and jobPin is not None
            return await self._async_callKeyed(
                session,
                invocation,
                payloadSerializationFormat=payloadSerializationFormat,
                deadlineMs=deadlineMs,
                holdUnixMs=holdUnixMs,
                masterMessageId=masterMessageId,
                traceId=traceId,
                jobPin=jobPin,
            )
        try:
            return await session.client.async_callForReply(
                payload=invocation.payload,
                payloadTypeUrl=invocation.payload_type_url,
                payloadSerializationFormat=payloadSerializationFormat,
                deadlineTsUnixMs=deadlineMs,
                timeoutMs=invocation.timeout_ms,
            )
        except Exception as exc:
            self._logCallFailure(session, exc)
            # Exactly the type: its post-send subclass is an unknown outcome.
            if type(exc) is RetryableTransportError:
                raise _substrateUnavailable() from exc
            raise _outcomeUnknown() from exc

    async def _async_callKeyed(
        self,
        session: _Session,
        invocation: SyncInvocation,
        *,
        payloadSerializationFormat: int,
        deadlineMs: int,
        holdUnixMs: int,
        masterMessageId: str,
        traceId: str,
        jobPin: str,
    ) -> SyncReply:
        """One keyed call; the client's outcomes mapped as §11's table.

        The client's await ends at the request's ceiling (`awaitUntilMs`);
        the call's root and deadline stay `deadlineMs`.
        """
        try:
            return await session.client.async_callKeyed(
                payload=invocation.payload,
                payloadTypeUrl=invocation.payload_type_url,
                payloadSerializationFormat=payloadSerializationFormat,
                deadlineTsUnixMs=deadlineMs,
                masterMessageId=masterMessageId,
                traceId=traceId,
                awaitUntilMs=holdUnixMs,
            )
        except KeyedCallStillRunningError as exc:
            _LOG.info(
                "a keyed sync invocation is still running at its request's ceiling; "
                "answering CALL_IN_PROGRESS",
                attrs={"job_id": str(session.jobId)},
            )
            raise callInProgressError(jobPin) from exc
        except KeyedReplyTooLargeError as exc:
            self._logKeyedOutcome(session, "its reply is too large to retain")
            raise _keyedReplyTooLarge() from exc
        except KeyedCallWindowClosedError as exc:
            self._logKeyedOutcome(session, "its key's window has closed")
            raise _keyedWindowClosed() from exc
        except KeyedCallQuotaExceededError as exc:
            self._logKeyedOutcome(session, "the job's ingress namespace is at its root quota")
            raise _resourceExhausted(
                "too many idempotent invocations retained for this job", sent=True
            ) from exc
        except OutcomeUnknownError as exc:
            self._logCallFailure(session, exc)
            raise _outcomeUnknown(sent=True) from exc
        except Exception as exc:
            self._logCallFailure(session, exc)
            # Exactly the type: no answer to a step that is safe to resend.
            if type(exc) is RetryableTransportError:
                raise _keyedSubstrateUnavailable() from exc
            raise _outcomeUnknown(sent=True) from exc

    @staticmethod
    def _logKeyedOutcome(session: _Session, outcome: str) -> None:
        _LOG.info(
            f"a keyed sync invocation was refused: {outcome}",
            attrs={"job_id": str(session.jobId)},
        )

    @staticmethod
    def _logCallFailure(session: _Session, exc: Exception) -> None:
        # The type only: the client's messages name targets and handles.
        _LOG.warning(
            f"a sync invocation failed: {type(exc).__name__}",
            attrs={"job_id": str(session.jobId), "sync_failure": type(exc).__name__},
        )

    # ------------------------------------------------------------- sessions

    async def _async_sessionFor(self, jobId: uuid.UUID) -> _Session:
        session = self._sessions.get(jobId)
        if session is not None:
            return session
        task = self._creations.get(jobId)
        if task is None:
            if len(self._sessions) + len(self._creations) >= self._maxSessions:
                raise _resourceExhausted("too many jobs with open invocation sessions")
            task = asyncio.create_task(
                self._async_createSession(jobId), name=f"sync-session-{jobId}"
            )
            self._creations[jobId] = task
            task.add_done_callback(lambda done, key=jobId: self._forgetCreation(key, done))
        # Shielded: one waiter going away must not cancel the creation the
        # others are waiting on.
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.cancelled():
                # The creation itself was cancelled: only the drain does that,
                # so this waiter is answered as a refusal at shutdown, nothing
                # sent.
                raise _shuttingDown() from None
            # This waiter was cancelled (its request went away); the creation
            # runs on for the others.
            raise

    def _forgetCreation(self, jobId: uuid.UUID, task: asyncio.Task) -> None:
        if self._creations.get(jobId) is task:
            del self._creations[jobId]
        if not task.cancelled():
            task.exception()

    async def _async_createSession(self, jobId: uuid.UUID) -> _Session:
        # `mapFlowError`'s envelope on a Flow Server failure (504
        # `DEADLINE_EXCEEDED` past `_SESSION_CREATE_SECONDS`); nothing cached.
        metadata = await self._flowAdapter.async_getJobInjectionMetadata(
            jobId, timeoutSeconds=_SESSION_CREATE_SECONDS
        )
        appId = metadata.app_id.strip()
        if (
            metadata.status != _STARTED_STATUS
            or metadata.job_type != SYNCHRONOUS_JOB_TYPE
            or not appId
        ):
            raise _failedPrecondition(_NOT_RUNNING_SYNC)
        await self._async_requireAppIdOwnedBy(appId, jobId, requireHandles=True)
        try:
            async with asyncio.timeout(_SESSION_CREATE_SECONDS):
                client = await self._sessionFactory(
                    appId=appId,
                    flowServerTarget=self._flowServerTarget,
                    configServiceTarget=self._configQueryTarget,
                    caCertPath=self._caCertPath,
                )
        except FLOW_ERRORS as exc:
            error = mapFlowError(exc)
            if error.code == "NOT_FOUND":
                # The factory's own app-id lookup found no running job: this
                # one ended after the read before it, which answers the same.
                raise _failedPrecondition(_NOT_RUNNING_SYNC) from exc
            raise error from exc
        except Exception as exc:
            # Config Query unreachable or its answer unusable, or the factory
            # outlived `_SESSION_CREATE_SECONDS` (`TimeoutError`, which lands
            # here). The type only: the message names the target.
            _LOG.warning(
                f"a sync session could not be set up: {type(exc).__name__}",
                attrs={"job_id": str(jobId), "sync_failure": type(exc).__name__},
            )
            raise _substrateUnavailable() from exc
        session = _Session(jobId=jobId, client=client, lastActivity=self._clock())
        try:
            await self._async_requireAppIdOwnedBy(appId, jobId, requireHandles=False)
            if self._shuttingDown:
                raise _shuttingDown()
        except BaseException:
            await self._async_closeClient(session, reason="not this job")
            raise
        self._sessions[jobId] = session
        _LOG.debug("created a sync session", attrs={"job_id": str(jobId)})
        return session

    async def _async_requireAppIdOwnedBy(
        self, appId: str, jobId: uuid.UUID, *, requireHandles: bool
    ) -> None:
        try:
            ingress = await self._flowAdapter.async_getJobIngressLinkRefByAppId(
                appId, timeoutSeconds=_SESSION_CREATE_SECONDS
            )
        except ApiError as error:
            if error.code == "NOT_FOUND":
                # The app id has no running job any more: this one ended.
                raise _failedPrecondition(_NOT_RUNNING_SYNC) from None
            raise
        if not _sameJob(ingress.job_id, jobId):
            raise _failedPrecondition("the job's app id now belongs to another job")
        if requireHandles and not (
            ingress.producer_handle.strip()
            and ingress.return_consumer_handle.strip()
            and ingress.return_queue_link_ref.strip()
        ):
            raise _failedPrecondition("job has no synchronous ingress")


def _sameJob(raw: str, jobId: uuid.UUID) -> bool:
    try:
        return uuid.UUID(raw) == jobId
    except ValueError:
        return False
