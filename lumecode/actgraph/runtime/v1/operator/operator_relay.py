"""Relay utilities for bridging operator upstream and downstream proxies."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Optional

from google.rpc import status_pb2
from grpclib import exceptions as grpclib_exceptions

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.lease_keeper import DeliveryLeaseKeeper, HeldDelivery
from lumecode.actgraph.runtime.v1.operator.operator_proxy import (
    OperatorDownstream,
    OperatorUpstream,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result

LOG = logging.getLogger(__name__)

_STREAM_CLOSED_MARKER = "stream closed"
# google.rpc.Code DEADLINE_EXCEEDED: the nack of a delivery whose deadline passed
# while it was held. Not an application outcome: the substrate drops it.
_GOOGLE_RPC_CODE_DEADLINE_EXCEEDED = 4


class OperatorRelay:
    """Continuously forwards deliveries from an upstream proxy to a downstream proxy."""

    def __init__(
        self,
        upstream: OperatorUpstream,
        downstream: OperatorDownstream,
        *,
        error_backoff: float = 0.1,
        pass_through: bool = False,
        lease_keeper: Optional[DeliveryLeaseKeeper] = None,
        concurrent_ports: frozenset[str] = frozenset(),
    ) -> None:
        """Create a relay.

        With a ``lease_keeper``, every delivery that has a message id is held
        by it from the moment it is read until its final ack or nack: renewed
        while it waits for a serial handler and while its handler runs, and,
        once its deadline passes, no longer renewed, its handler cancelled and
        the delivery nacked as not accepted. Pass-through relays hold nothing.

        A delivery on a port in ``concurrent_ports`` is handled and acked in its
        own task, so it runs while a delivery on another port is still being
        handled. Deliveries on all other ports are handled one at a time.
        """
        self._upstream = upstream
        self._downstream = downstream
        self._error_backoff = error_backoff
        self._running = False
        self._pass_through = pass_through
        self._lease_keeper = None if pass_through else lease_keeper
        self._concurrent_ports = concurrent_ports
        self._concurrent_tasks: set[asyncio.Task[None]] = set()

    def stop(self) -> None:
        """Signal the relay loop to exit."""

        self._running = False

    async def start(self) -> None:
        """Begin relaying messages until `stop` is invoked."""

        self._running = True
        try:
            if self._concurrent_ports:
                await self._async_startWithConcurrentPorts()
                return
            while self._running:
                upstream_result, deliver_request = await self._upstream.async_getOpNetMessage()
                if not await self._async_checkUpstreamResult(upstream_result):
                    if not self._running:
                        break
                    continue
                await self._async_deliverAndAck(deliver_request, self._hold(deliver_request))
        finally:
            # The stream or the process is going away: nothing it held is renewed
            # any more, so the substrate redelivers it within one lease.
            if self._lease_keeper is not None:
                await self._lease_keeper.async_close()

    def _hold(self, deliver_request: operator_pb2.DeliverRequest) -> Optional[HeldDelivery]:
        """Start renewing a delivery as it is read off the stream."""

        if self._lease_keeper is None or not deliver_request.message_id:
            return None
        return self._lease_keeper.hold(deliver_request)

    async def _async_checkUpstreamResult(self, upstream_result: Result) -> bool:
        """Return True when the read gave a delivery; raise when the stream closed."""

        if upstream_result.ok:
            return True
        if not self._running:
            LOG.debug("Relay is stopped. Dropping failed message: %s", upstream_result.message)
            return False
        message_text = (upstream_result.message or "").lower()
        if _STREAM_CLOSED_MARKER in message_text:
            LOG.info("Detected upstream stream closure (%s); terminating relay", upstream_result.message)
            raise grpclib_exceptions.StreamTerminatedError()
        LOG.warning("Upstream delivery failed: %s", upstream_result.message)
        await self._maybe_backoff()
        return False

    async def _async_startWithConcurrentPorts(self) -> None:
        """Relay loop that keeps reading while a delivery is being handled.

        Deliveries on ``concurrent_ports`` each run in their own task. All
        other deliveries go, in order, to one worker that handles them one at a
        time. The loop never waits on a handler, so a delivery on a concurrent
        port is read and started even while another handler is still running.
        """

        serial_queue: asyncio.Queue[tuple[operator_pb2.DeliverRequest, Optional[HeldDelivery]]] = asyncio.Queue()
        serial_worker = asyncio.create_task(self._async_serialWorker(serial_queue))
        try:
            while self._running:
                read_task = asyncio.ensure_future(self._upstream.async_getOpNetMessage())
                done, _ = await asyncio.wait(
                    {read_task, serial_worker}, return_when=asyncio.FIRST_COMPLETED
                )
                if read_task not in done:
                    read_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await read_task
                    # The worker only ends by raising; re-raise its error.
                    serial_worker.result()
                    return
                upstream_result, deliver_request = read_task.result()
                if not await self._async_checkUpstreamResult(upstream_result):
                    if not self._running:
                        break
                    continue
                # Held from now: a delivery queued behind a running serial
                # handler is renewed while it waits.
                held = self._hold(deliver_request)
                if deliver_request.port in self._concurrent_ports:
                    task = asyncio.create_task(self._async_deliverAndAck(deliver_request, held))
                    self._concurrent_tasks.add(task)
                    task.add_done_callback(self._onConcurrentTaskDone)
                    continue
                serial_queue.put_nowait((deliver_request, held))
        finally:
            serial_worker.cancel()
            pending = [serial_worker, *self._concurrent_tasks]
            for task in self._concurrent_tasks:
                task.cancel()
            for task in pending:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    async def _async_serialWorker(
        self, serial_queue: asyncio.Queue[tuple[operator_pb2.DeliverRequest, Optional[HeldDelivery]]]
    ) -> None:
        while True:
            deliver_request, held = await serial_queue.get()
            await self._async_deliverAndAck(deliver_request, held)

    def _onConcurrentTaskDone(self, task: asyncio.Task[None]) -> None:
        self._concurrent_tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            LOG.error(f"Concurrent delivery handling failed: {task.exception()!r}")

    async def _async_deliverAndAck(
        self, deliver_request: operator_pb2.DeliverRequest, held: Optional[HeldDelivery] = None
    ) -> None:
        """Hand one delivery to the downstream, then ack or nack it."""

        try:
            downstream_result = await self._async_putHeld(deliver_request, held)
        finally:
            # No renewal is sent after this point, so none follows the final ack.
            if held is not None and self._lease_keeper is not None:
                await self._lease_keeper.async_release(held)
        if held is not None and held.deadlinePassed:
            # Whatever the handler returned or raised once cancelled, the
            # delivery was not accepted: nack it, with no service result, and
            # let the substrate drop it as past its deadline.
            ack_request = operator_pb2.AckRequest(port=deliver_request.port, message_id=deliver_request.message_id)
            ack_request.error.code = _GOOGLE_RPC_CODE_DEADLINE_EXCEEDED
            ack_request.error.message = "the delivery's deadline passed while it was held"
            ack_result = await self._upstream.async_ack(ack_request)
            if not ack_result.ok:
                LOG.warning("Upstream nack after deadline failed: %s", ack_result.message)
            return
        if not downstream_result.ok:
            LOG.warning("Downstream publish failed: %s", downstream_result.message)
            if not self._pass_through and deliver_request.message_id:
                ack_request = operator_pb2.AckRequest(
                    port=deliver_request.port,
                    message_id=deliver_request.message_id,
                )
                ack_request.error.CopyFrom(self._result_to_status(downstream_result))
                ack_result = await self._upstream.async_ack(ack_request)
                if not ack_result.ok:
                    LOG.warning("Upstream ack failed: %s", ack_result.message)
                    await self._maybe_backoff()
            await self._maybe_backoff()
            return

        if self._pass_through:
            return

        if deliver_request.message_id:
            ack_request = operator_pb2.AckRequest(
                port=deliver_request.port,
                message_id=deliver_request.message_id,
            )
            ack_result = await self._upstream.async_ack(ack_request)
            if not ack_result.ok:
                LOG.warning("Upstream ack failed: %s", ack_result.message)
                await self._maybe_backoff()

    async def _async_putHeld(
        self, deliver_request: operator_pb2.DeliverRequest, held: Optional[HeldDelivery]
    ) -> Result:
        """Run the delivery's handler; its cancellation at the deadline is a result, not an error."""

        if held is None:
            return await self._downstream.async_putOpNetMessage(deliver_request)
        if held.deadlinePassed:
            # Its deadline passed while it waited for a serial handler.
            return Result(ok=False, message="the delivery's deadline passed before its handler ran")
        handler = held.startHandler(self._downstream.async_putOpNetMessage(deliver_request))
        try:
            return await handler
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if held.deadlinePassed and (current is None or current.cancelling() == 0):
                return Result(ok=False, message="the delivery's handler was cancelled at its deadline")
            raise
        except Exception:
            # A handler that turned its cancellation into an error.
            if held.deadlinePassed:
                return Result(ok=False, message="the delivery's handler was cancelled at its deadline")
            raise

    async def _maybe_backoff(self) -> None:
        """Sleep for the configured backoff period when needed."""

        if self._error_backoff > 0:
            await asyncio.sleep(self._error_backoff)

    @staticmethod
    def _result_to_status(result: Result) -> status_pb2.Status:
        status = status_pb2.Status(code=13)
        status.message = result.message or "downstream publish failed"
        return status
