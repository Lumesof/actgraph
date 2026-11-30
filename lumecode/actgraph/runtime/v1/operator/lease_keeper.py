"""The operator SDK's delivery lease keeper.

Renewal belongs to the process doing the work: the SDK renews every delivery it
holds, from the moment the relay reads it off the Deliver stream until its final
ack or nack, so an operator that crashes stops renewing and the substrate
redelivers within one lease. The sidecar never renews on its own.

Each held delivery is renewed every lease/3 on the monotonic clock, the first
renewal one interval after receipt; only the deadline is read on the wall clock.
Each renewal's write to the operator-to-sidecar stream is bounded by the lease,
and none is written after the delivery's final ack or nack; both hold on that
stream only, since the sidecar forwards extends to the substrate from several
workers, unordered against the final ack. At the delivery's deadline
(plus a small grace) renewal stops and the delivery's handler, if one is running,
is cancelled: the delivery then ends as not accepted, and the substrate drops it
as past its deadline. A Promise task's handler cancelled this way never settles
its Promise (`currentDeliveryDeadlinePassed`).
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import time
from typing import Awaitable, Callable, Optional, Protocol

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result

LOG = logging.getLogger(__name__)

#: The substrate's default redelivery lease (`--pending-ack-max-duration-millis`).
DEFAULT_DELIVERY_LEASE_MS = 10_000
#: How long past its deadline a delivery is still renewed before its handler is
#: cancelled: the deadline is the caller's, so the grace only absorbs clock skew
#: between this process and the substrate.
DEADLINE_GRACE_SECONDS = 1.0
#: A deadline or timeout under this many leases cannot be saved by a redelivery.
SHORT_DEADLINE_LEASES = 3
#: The least time between two short-deadline warnings for one port and kind.
SHORT_DEADLINE_WARNING_PERIOD_SECONDS = 60.0


class LeaseClock(Protocol):
    """The clocks the keeper reads and sleeps on; tests drive a fake one.

    Renewals are scheduled on the monotonic clock; the wall clock is read only
    for deadlines, which message contexts carry in Unix time.
    """

    def nowUnixSeconds(self) -> float:
        """The current wall-clock time in Unix seconds."""

    def monotonicSeconds(self) -> float:
        """The current monotonic time in seconds."""

    async def async_sleepUntil(self, monotonicSeconds: float, wake: asyncio.Event) -> None:
        """Return at monotonic time `monotonicSeconds`, or as soon as `wake` is set."""


class SystemLeaseClock:
    """The process's wall and monotonic clocks."""

    def nowUnixSeconds(self) -> float:
        return time.time()

    def monotonicSeconds(self) -> float:
        return time.monotonic()

    async def async_sleepUntil(self, monotonicSeconds: float, wake: asyncio.Event) -> None:
        remaining = monotonicSeconds - self.monotonicSeconds()
        if remaining <= 0 or wake.is_set():
            return
        try:
            await asyncio.wait_for(wake.wait(), remaining)
        except asyncio.TimeoutError:
            return


# The delivery whose handler runs in the current task: the relay sets it when it
# starts the handler task, which copies it into the task's context.
_HELD_DELIVERY_VAR: contextvars.ContextVar[Optional["HeldDelivery"]] = contextvars.ContextVar(
    "lumeflow_operator_held_delivery", default=None
)


def currentDeliveryDeadlinePassed() -> bool:
    """Whether the delivery whose handler runs in this task passed its deadline while held.

    Once it has, the handler was cancelled and the delivery ends as not
    accepted: nothing the handler returns or raises afterwards may become an
    application outcome, such as a settled Promise.
    """

    held = _HELD_DELIVERY_VAR.get()
    return held is not None and held.deadlinePassed


def deliveryDeadlineUnixMicros(request: operator_pb2.DeliverRequest) -> Optional[int]:
    """The deadline a delivery's activation runs under, in Unix microseconds, or None.

    A gather delivery's is its master context's; every other delivery's is its
    own message context's (as `Operator.currentMessageContext` reads them).
    """

    if request.WhichOneof("payload_envelope") == "gather_payload" and request.gather_payload.HasField(
        "master_message_context"
    ):
        context = request.gather_payload.master_message_context
    elif request.HasField("message_context"):
        context = request.message_context
    else:
        return None
    if context.HasField("deadline_ts") and context.deadline_ts > 0:
        return context.deadline_ts
    return None


class ShortDeadlineWarner:
    """Warns, in the operator's own log, about a deadline no redelivery can save.

    A deadline or timeout under `SHORT_DEADLINE_LEASES` leases is allowed; the
    warning says that a delivery lost with a crashed operator or a lost hand-out
    is redelivered only after a lease, by which time little or none of it is
    left. At most one warning per port and kind per
    `SHORT_DEADLINE_WARNING_PERIOD_SECONDS`.
    """

    def __init__(self, *, leaseMs: int, now: Callable[[], float]) -> None:
        self._leaseSeconds = leaseMs / 1000
        self._now = now
        self._lastWarnedAt: dict[tuple[str, str], float] = {}

    @property
    def floorSeconds(self) -> float:
        return SHORT_DEADLINE_LEASES * self._leaseSeconds

    def check(self, *, port: str, kind: str, seconds: float) -> bool:
        """Warn when `seconds` is under the floor and the port and kind have not warned lately.

        Returns whether it warned.
        """

        if seconds >= self.floorSeconds:
            return False
        now = self._now()
        key = (port, kind)
        last = self._lastWarnedAt.get(key)
        if last is not None and now - last < SHORT_DEADLINE_WARNING_PERIOD_SECONDS:
            return False
        self._lastWarnedAt[key] = now
        LOG.warning(
            f"{kind} on port '{port}' has {seconds:.1f} s to its deadline, under "
            f"{SHORT_DEADLINE_LEASES} x the {self._leaseSeconds:g} s delivery lease "
            f"({self.floorSeconds:g} s): if its operator crashes or the delivery is lost, "
            f"it is redelivered only after a lease, with little or none of its deadline left. "
            f"Give the call a longer deadline (at most one warning per port and kind per "
            f"{SHORT_DEADLINE_WARNING_PERIOD_SECONDS:g} s)"
        )
        return True


class HeldDelivery:
    """One delivery the SDK holds, from its read off the Deliver stream to its final ack or nack."""

    def __init__(
        self, request: operator_pb2.DeliverRequest, *, receivedAt: float, receivedAtMonotonic: float
    ) -> None:
        self.request = request
        #: Wall-clock receipt, compared with the deadline.
        self.receivedAt = receivedAt
        #: Monotonic receipt, from which renewals are scheduled.
        self.receivedAtMonotonic = receivedAtMonotonic
        deadlineMicros = deliveryDeadlineUnixMicros(request)
        self.deadlineUnixSeconds: Optional[float] = None if deadlineMicros is None else deadlineMicros / 1_000_000
        #: Set when the deadline (plus grace) passed while the delivery was held:
        #: renewal has stopped and the delivery must end as not accepted.
        self.deadlinePassed = False
        self.renewalCount = 0
        self._released = asyncio.Event()
        self._handler: Optional[asyncio.Future[Result]] = None
        self._renewal: Optional[asyncio.Task[None]] = None

    def startHandler(self, handler: Awaitable[Result]) -> asyncio.Future[Result]:
        """Run the delivery's handler in its own task, cancelled if the deadline passes.

        The task sees this delivery as `currentDeliveryDeadlinePassed`'s.
        """

        token = _HELD_DELIVERY_VAR.set(self)
        try:
            task = asyncio.ensure_future(handler)
        finally:
            _HELD_DELIVERY_VAR.reset(token)
        self.attachHandler(task)
        return task

    def attachHandler(self, handler: asyncio.Future[Result]) -> None:
        """The task running the delivery's handler, cancelled if the deadline passes."""

        self._handler = handler
        if self.deadlinePassed:
            handler.cancel()

    def _expire(self) -> None:
        self.deadlinePassed = True
        if self._handler is not None and not self._handler.done():
            self._handler.cancel()


class DeliveryLeaseKeeper:
    """Renews every delivery the SDK holds until it is released, its deadline passes, or the keeper closes."""

    def __init__(
        self,
        renew: Callable[[operator_pb2.AckRequest], Awaitable[Result]],
        *,
        leaseMs: int,
        clock: Optional[LeaseClock] = None,
        warner: Optional[ShortDeadlineWarner] = None,
    ) -> None:
        if leaseMs <= 0:
            raise ValueError(f"the delivery lease must be > 0 ms, got {leaseMs}")
        self._renew = renew
        self._leaseSeconds = leaseMs / 1000
        self._intervalSeconds = self._leaseSeconds / 3
        self._clock: LeaseClock = clock if clock is not None else SystemLeaseClock()
        self._warner = warner
        self._held: set[HeldDelivery] = set()

    @property
    def intervalSeconds(self) -> float:
        return self._intervalSeconds

    def heldCount(self) -> int:
        return len(self._held)

    def hold(self, request: operator_pb2.DeliverRequest) -> HeldDelivery:
        """Start renewing `request` now, as it is read off the Deliver stream."""

        held = HeldDelivery(
            request, receivedAt=self._clock.nowUnixSeconds(), receivedAtMonotonic=self._clock.monotonicSeconds()
        )
        # The context carries only the deadline, not the one the caller gave:
        # on a first delivery the time left is close to it, but a redelivery
        # has spent part of it on the lost attempt, and one already past its
        # deadline is nacked unrun. Neither says the caller's deadline was short.
        if (
            self._warner is not None
            and held.deadlineUnixSeconds is not None
            and request.delivery_attempt <= 1
            and held.deadlineUnixSeconds > held.receivedAt
        ):
            self._warner.check(
                port=request.port,
                kind="delivery",
                seconds=held.deadlineUnixSeconds - held.receivedAt,
            )
        if request.message_id:
            held._renewal = asyncio.create_task(self._async_renew(held))
            self._held.add(held)
        return held

    async def async_release(self, held: HeldDelivery) -> None:
        """Stop renewing `held` before its final ack or nack is sent.

        The renewal task is woken, not cancelled, so an extend already being
        written finishes before the final ack is written, and none is written
        after it. That order holds on the operator-to-sidecar stream; the
        sidecar forwards extends to the substrate unordered against the final
        ack, and the substrate answers a late one NotFound.
        """

        held._released.set()
        renewal = held._renewal
        if renewal is not None:
            await asyncio.gather(renewal, return_exceptions=True)
        self._held.discard(held)

    async def async_close(self) -> None:
        """Stop renewing everything: the operator's stream or process is going away."""

        renewals = [held._renewal for held in self._held if held._renewal is not None]
        for renewal in renewals:
            renewal.cancel()
        await asyncio.gather(*renewals, return_exceptions=True)
        self._held.clear()

    async def _async_renew(self, held: HeldDelivery) -> None:
        request = held.request
        extend = operator_pb2.AckRequest(port=request.port, message_id=request.message_id, extend=True)
        stopAt = None if held.deadlineUnixSeconds is None else held.deadlineUnixSeconds + DEADLINE_GRACE_SECONDS
        # Renewals are scheduled on the monotonic clock, so a step of the wall
        # clock neither delays nor bunches them; only the deadline is wall time.
        nextRenewalAt = held.receivedAtMonotonic + self._intervalSeconds
        while not held._released.is_set():
            wakeAt = nextRenewalAt
            if stopAt is not None:
                untilStop = max(0.0, stopAt - self._clock.nowUnixSeconds())
                wakeAt = min(wakeAt, self._clock.monotonicSeconds() + untilStop)
            await self._clock.async_sleepUntil(wakeAt, held._released)
            if held._released.is_set():
                return
            if stopAt is not None and self._clock.nowUnixSeconds() >= stopAt:
                LOG.warning(
                    f"Delivery port={request.port} message_id={request.message_id} passed its deadline; "
                    "renewal stopped and its handler is cancelled, so the delivery ends as not accepted"
                )
                held._expire()
                return
            now = self._clock.monotonicSeconds()
            if now < nextRenewalAt:
                continue
            # The next renewal is one interval after this one, or after now when
            # this one came late, so a stalled loop does not send a burst.
            nextRenewalAt = max(nextRenewalAt + self._intervalSeconds, now + self._intervalSeconds / 2)
            try:
                result = await asyncio.wait_for(self._renew(extend), self._leaseSeconds)
            except asyncio.TimeoutError:
                LOG.warning(
                    f"Delivery renewal timed out after the {self._leaseSeconds:g} s lease "
                    f"port={request.port} message_id={request.message_id}"
                )
                continue
            except Exception as exc:  # noqa: BLE001 - a failed renewal must not stop the handler
                LOG.warning(f"Delivery renewal raised port={request.port} message_id={request.message_id}: {exc!r}")
                continue
            held.renewalCount += 1
            if not result.ok:
                LOG.warning(
                    f"Delivery renewal failed port={request.port} message_id={request.message_id}: {result.message}"
                )
