import asyncio
import contextlib
import time
import unittest
from typing import Optional

from grpclib import exceptions as grpclib_exceptions

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator_proxy import (
    OperatorDownstream,
    OperatorUpstream,
)
from lumecode.actgraph.runtime.v1.operator.lease_keeper import DeliveryLeaseKeeper
from lumecode.actgraph.runtime.v1.operator.operator_relay import OperatorRelay
from lumecode.actgraph.runtime.v1.operator.tests.fake_lease_clock import FakeLeaseClock
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result


class _FakeUpstream(OperatorUpstream):
    def __init__(
        self,
        deliver_request: operator_pb2.DeliverRequest,
        *,
        ack_ok: bool = True,
        max_deliveries: Optional[int] = 1,
    ) -> None:
        self._deliver_request = deliver_request
        self._ack_ok = ack_ok
        self._max_deliveries = max_deliveries
        self.get_event = asyncio.Event()
        self.ack_event = asyncio.Event()
        self.final_ack_event = asyncio.Event()
        self.deliveries = 0
        self.ack_requests: list[operator_pb2.AckRequest] = []

    async def async_getOpNetMessage(self):
        if self._max_deliveries is not None and self.deliveries >= self._max_deliveries:
            # No more input: block like an idle stream until the relay is cancelled.
            # Without this the relay loop never yields and the test cannot run.
            await asyncio.Event().wait()
        self.deliveries += 1
        self.get_event.set()
        return Result(ok=True), self._deliver_request

    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        self.ack_requests.append(request)
        self.ack_event.set()
        if not request.extend:
            self.final_ack_event.set()
        return Result(ok=self._ack_ok)

    async def async_reset(self, reset_id: str) -> Result:
        return Result(ok=True)


class _FakeDownstream(OperatorDownstream):
    def __init__(self, *, ok: bool = True, message: str = "", handle_seconds: float = 0.0) -> None:
        self._ok = ok
        self._message = message
        self._handle_seconds = handle_seconds
        self.put_event = asyncio.Event()
        self.requests: list[operator_pb2.DeliverRequest] = []

    async def async_putOpNetMessage(self, request: operator_pb2.DeliverRequest) -> Result:
        self.requests.append(request)
        self.put_event.set()
        if self._handle_seconds > 0:
            await asyncio.sleep(self._handle_seconds)
        return Result(ok=self._ok, message=self._message)


class _GatedDownstream(OperatorDownstream):
    """Holds each delivery until the test opens `gate`, so the handler runs for
    as long as the test needs rather than for a fixed time."""

    def __init__(self) -> None:
        self.gate = asyncio.Event()
        self.put_event = asyncio.Event()
        self.running = False

    async def async_putOpNetMessage(self, request: operator_pb2.DeliverRequest) -> Result:
        self.running = True
        self.put_event.set()
        try:
            await self.gate.wait()
        finally:
            self.running = False
        return Result(ok=True)


class _GatedRaisingDownstream(OperatorDownstream):
    """A handler that raises once the test opens `gate`."""

    def __init__(self) -> None:
        self.gate = asyncio.Event()
        self.put_event = asyncio.Event()

    async def async_putOpNetMessage(self, request: operator_pb2.DeliverRequest) -> Result:
        self.put_event.set()
        await self.gate.wait()
        raise RuntimeError("boom")


_LEASE_MS = 9_000


class _ClosingUpstream(OperatorUpstream):
    def __init__(self, message: str) -> None:
        self._message = message

    async def async_getOpNetMessage(self):
        return Result(ok=False, message=self._message), operator_pb2.DeliverRequest()

    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        return Result(ok=True)

    async def async_reset(self, reset_id: str) -> Result:
        return Result(ok=True)


class _ListUpstream(OperatorUpstream):
    """Hands out a fixed list of deliveries, then blocks like an idle stream."""

    def __init__(self, deliveries: list[operator_pb2.DeliverRequest]) -> None:
        self._deliveries = list(deliveries)
        self.ack_requests: list[operator_pb2.AckRequest] = []

    async def async_getOpNetMessage(self):
        if not self._deliveries:
            await asyncio.Event().wait()
        return Result(ok=True), self._deliveries.pop(0)

    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        self.ack_requests.append(request)
        return Result(ok=True)

    async def async_reset(self, reset_id: str) -> Result:
        return Result(ok=True)


class _WaitingDownstream(OperatorDownstream):
    """A handler on port "in" that waits until a handler on port "task" has run."""

    def __init__(self) -> None:
        self.task_ran = asyncio.Event()
        self.order: list[str] = []

    async def async_putOpNetMessage(self, request: operator_pb2.DeliverRequest) -> Result:
        self.order.append(f"start {request.message_id}")
        if request.port == "task":
            self.task_ran.set()
        else:
            await self.task_ran.wait()
        self.order.append(f"end {request.message_id}")
        return Result(ok=True)


async def _async_stopRelay(relay: OperatorRelay, relay_task: asyncio.Task) -> None:
    relay.stop()
    relay_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await relay_task


class OperatorRelayTests(unittest.IsolatedAsyncioTestCase):
    async def test_relay_forwards_delivery_and_ack(self) -> None:
        deliver = operator_pb2.DeliverRequest(port="out", message_id="relay-1")
        upstream = _FakeUpstream(deliver)
        downstream = _FakeDownstream()
        relay = OperatorRelay(upstream, downstream, error_backoff=0)

        relay_task = asyncio.create_task(relay.start())

        await upstream.get_event.wait()
        await downstream.put_event.wait()
        await asyncio.sleep(0)

        await _async_stopRelay(relay, relay_task)

        self.assertEqual(len(downstream.requests), 1)
        self.assertIs(downstream.requests[0], deliver)

        self.assertEqual(len(upstream.ack_requests), 1)
        ack_request = upstream.ack_requests[0]
        self.assertEqual(ack_request.port, "out")
        self.assertEqual(ack_request.message_id, "relay-1")

    async def test_relay_skips_ack_when_message_id_missing(self) -> None:
        deliver = operator_pb2.DeliverRequest(port="no-ack", message_id="")
        upstream = _FakeUpstream(deliver)
        downstream = _FakeDownstream()
        relay = OperatorRelay(upstream, downstream, error_backoff=0)

        relay_task = asyncio.create_task(relay.start())

        await upstream.get_event.wait()
        await downstream.put_event.wait()

        await _async_stopRelay(relay, relay_task)

        self.assertEqual(len(downstream.requests), 1)
        self.assertIs(downstream.requests[0], deliver)
        self.assertEqual(upstream.ack_requests, [])

    async def test_relay_sends_failed_ack_on_downstream_failure(self) -> None:
        deliver = operator_pb2.DeliverRequest(port="out", message_id="relay-error")
        upstream = _FakeUpstream(deliver)
        downstream = _FakeDownstream(ok=False, message="downstream error")
        relay = OperatorRelay(upstream, downstream, error_backoff=0)

        relay_task = asyncio.create_task(relay.start())

        await upstream.get_event.wait()
        await downstream.put_event.wait()
        await asyncio.sleep(0)

        await _async_stopRelay(relay, relay_task)

        self.assertEqual(len(upstream.ack_requests), 1)
        ack_request = upstream.ack_requests[0]
        self.assertEqual(ack_request.port, "out")
        self.assertEqual(ack_request.message_id, "relay-error")
        self.assertEqual(ack_request.error.code, 13)
        self.assertEqual(ack_request.error.message, "downstream error")

    async def test_pass_through_mode_skips_acks(self) -> None:
        deliver = operator_pb2.DeliverRequest(port="out", message_id="relay-pass")
        upstream = _FakeUpstream(deliver)
        downstream = _FakeDownstream()
        relay = OperatorRelay(upstream, downstream, error_backoff=0, pass_through=True)

        relay_task = asyncio.create_task(relay.start())

        await upstream.get_event.wait()
        await downstream.put_event.wait()
        await asyncio.sleep(0)

        await _async_stopRelay(relay, relay_task)

        self.assertEqual(len(upstream.ack_requests), 0)

    async def test_relay_raises_when_upstream_stream_closes(self) -> None:
        upstream = _ClosingUpstream("deliver stream closed")
        downstream = _FakeDownstream()
        relay = OperatorRelay(upstream, downstream, error_backoff=0)

        with self.assertRaises(grpclib_exceptions.StreamTerminatedError):
            await asyncio.wait_for(relay.start(), timeout=0.1)

    def _keeper(self, upstream: OperatorUpstream, clock: FakeLeaseClock) -> DeliveryLeaseKeeper:
        return DeliveryLeaseKeeper(upstream.async_ack, leaseMs=_LEASE_MS, clock=clock)

    async def _async_waitForExtends(self, upstream: _FakeUpstream, count: int) -> None:
        while sum(1 for request in upstream.ack_requests if request.extend) < count:
            upstream.ack_event.clear()
            if sum(1 for request in upstream.ack_requests if request.extend) >= count:
                return
            await asyncio.wait_for(upstream.ack_event.wait(), timeout=30)

    async def test_relayRenewsEveryLeaseThirdWhileHandlerRuns(self) -> None:
        deliver = operator_pb2.DeliverRequest(port="in", message_id="relay-slow")
        upstream = _FakeUpstream(deliver)
        downstream = _GatedDownstream()
        clock = FakeLeaseClock(time.time())
        relay = OperatorRelay(upstream, downstream, error_backoff=0, lease_keeper=self._keeper(upstream, clock))
        relay_task = asyncio.create_task(relay.start())
        await asyncio.wait_for(downstream.put_event.wait(), timeout=30)

        # Nothing before the first interval, then one renewal per lease/3.
        await clock.async_advance(_LEASE_MS / 1000 / 3 - 1)
        self.assertEqual(upstream.ack_requests, [])
        for count in range(1, 4):
            await clock.async_advance(1 if count == 1 else _LEASE_MS / 1000 / 3)
            await self._async_waitForExtends(upstream, count)
        self.assertTrue(downstream.running)
        self.assertFalse(upstream.final_ack_event.is_set())

        downstream.gate.set()
        await asyncio.wait_for(upstream.final_ack_event.wait(), timeout=30)
        # Renewal stopped before the final ack, so nothing can follow it.
        await clock.async_advance(_LEASE_MS / 1000)
        await _async_stopRelay(relay, relay_task)

        extends = [request for request in upstream.ack_requests if request.extend]
        self.assertEqual(len(extends), 3)
        for request in extends:
            self.assertEqual(request.port, "in")
            self.assertEqual(request.message_id, "relay-slow")
        final_ack = upstream.ack_requests[-1]
        self.assertFalse(final_ack.extend)
        self.assertEqual(final_ack.message_id, "relay-slow")
        self.assertEqual(final_ack.error.code, 0)
        self.assertEqual(len(upstream.ack_requests), len(extends) + 1)

    async def test_relayWithoutAKeeperDoesNotRenew(self) -> None:
        deliver = operator_pb2.DeliverRequest(port="in", message_id="relay-no-extend")
        upstream = _FakeUpstream(deliver)
        downstream = _FakeDownstream()
        relay = OperatorRelay(upstream, downstream, error_backoff=0)
        relay_task = asyncio.create_task(relay.start())
        await asyncio.wait_for(upstream.final_ack_event.wait(), timeout=30)
        await _async_stopRelay(relay, relay_task)

        self.assertEqual(len(upstream.ack_requests), 1)
        self.assertFalse(upstream.ack_requests[0].extend)
        self.assertEqual(upstream.ack_requests[0].message_id, "relay-no-extend")

    async def test_relayStopsRenewingWhenHandlerRaises(self) -> None:
        deliver = operator_pb2.DeliverRequest(port="in", message_id="relay-slow-raise")
        upstream = _FakeUpstream(deliver)
        downstream = _GatedRaisingDownstream()
        clock = FakeLeaseClock(time.time())
        keeper = self._keeper(upstream, clock)
        relay = OperatorRelay(upstream, downstream, error_backoff=0, lease_keeper=keeper)
        relay_task = asyncio.create_task(relay.start())
        await asyncio.wait_for(downstream.put_event.wait(), timeout=30)
        await clock.async_advance(_LEASE_MS / 1000 / 3)
        await self._async_waitForExtends(upstream, 1)

        downstream.gate.set()
        with self.assertRaisesRegex(RuntimeError, "boom"):
            await asyncio.wait_for(relay_task, timeout=30)
        self.assertEqual(keeper.heldCount(), 0)
        self.assertEqual(clock.sleeperCount(), 0)
        requestsAtRaise = len(upstream.ack_requests)
        await clock.async_advance(_LEASE_MS / 1000)
        self.assertEqual(len(upstream.ack_requests), requestsAtRaise)

    async def test_concurrentPortRunsWhileASerialHandlerWaits(self) -> None:
        upstream = _ListUpstream(
            [
                operator_pb2.DeliverRequest(port="in", message_id="in-1"),
                operator_pb2.DeliverRequest(port="in", message_id="in-2"),
                operator_pb2.DeliverRequest(port="task", message_id="task-1"),
            ]
        )
        downstream = _WaitingDownstream()
        relay = OperatorRelay(upstream, downstream, error_backoff=0, concurrent_ports=frozenset({"task"}))
        relay_task = asyncio.create_task(relay.start())

        async def _async_allAcked() -> None:
            while len(upstream.ack_requests) < 3:
                await asyncio.sleep(0.005)

        await asyncio.wait_for(_async_allAcked(), timeout=2)
        await _async_stopRelay(relay, relay_task)

        # "in-2" starts only after "in-1" ends; "task-1" runs while "in-1" waits.
        self.assertEqual(
            downstream.order,
            ["start in-1", "start task-1", "end task-1", "end in-1", "start in-2", "end in-2"],
        )
        self.assertEqual(
            [request.message_id for request in upstream.ack_requests],
            ["task-1", "in-1", "in-2"],
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
