"""Library runtime for the OperatorSidecar streaming service.

What is left here is the sidecar *service* and nothing else: the
`SimpleOperatorSidecar` gRPC servicer, the relay adapters its two streams are
built from, and the `OperatorStatusTracker` that records what the operator is
doing. `//lumecode/actgraph/runtime/v1/test_utils:in_process_operator_sidecar_lib`
hosts those in the driver's own process.

The Docker supervisor that used to live in this file -- the one that shelled the
SDK, recovered conflicting container names and ran with `remove=True` -- is
gone, along with `_asyncMain` that drove it and the OpNet-controller
registration and heartbeat loops it drove in turn. All three were reachable only
from the packaged `standalone_operator_sidecar` binary, which no longer exists.
Container lifecycle now belongs to one implementation,
`//lumecode/actgraph/runtime/v1/executor/local`, which the standalone driver
calls through `DockerClientAdapter`.

Four module-level symbols outlived the binary and have no caller anywhere in
this repository. They are left in place deliberately rather than swept up with
the blocks above; removing any of them is a separate decision, and the reason
each one is still here differs:

* `_expandOperatorInitArgs` -- the only one with anything holding it up. Nine
  cases in `tests/standalone_operator_sidecar_test.py` exercise it, and
  `OPERATOR_INIT_ARGS_DESIGN.md` names it repeatedly, including the row for this
  module in that document's file table. (No tally here on purpose: the count
  moved once already when that document was rewritten, and a number in a
  docstring rots without anything failing.)
* `serve` -- the binary's bind plumbing. Unused, and `in_process_operator_sidecar`
  deliberately re-implements its three lines rather than calling it, because
  `serve` hardcodes `withUdsMode(0o666)` and that host needs `0o660`. Nothing
  documents it and nothing tests it.
* `addOperatorConnectFlags` -- the binary's argparse flags. Unused and untested.
  It is also the *only* reason `DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS`,
  `DEFAULT_OPERATOR_CONNECT_BACKOFF_MS`, `DEFAULT_OPNET_CONNECT_MAX_ATTEMPTS`,
  `DEFAULT_OPNET_CONNECT_BACKOFF_MS` and
  `DEFAULT_OPNET_HEARTBEAT_MAX_CONSECUTIVE_FAILURES` are still defined -- those
  five constants have no other reader, so they go when it goes. (The two
  `OPERATOR_CONNECT_*_ENV` names are unrelated and are live: the standalone
  driver imports them to set the operator container's environment.)
* `_normalizeDockerArgFlags` -- the binary's `--docker-arg` argv fixup. Unused
  and untested.

`_parseOpNetPortSpec` was on this list and is not any more: it was kept on the
belief that a test and a design doc still referred to it, and neither did.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable, Optional, Sequence

from grpclib.const import Status
from grpclib.exceptions import GRPCError
from grpclib.server import Server, Stream

from google.protobuf.any_pb2 import Any as AnyMessage

try:  # pragma: no cover - optional dependency
    from google.rpc import code_pb2  # type: ignore
except ImportError:  # pragma: no cover - fallback when googleapis not installed
    class _RpcCode:
        OK = 0
        UNKNOWN = 2
        UNAVAILABLE = 14

    code_pb2 = _RpcCode()  # type: ignore

try:  # pragma: no cover - optional dependency
    from google.rpc import status_pb2  # type: ignore
except ImportError:  # pragma: no cover - fallback when googleapis not installed
    status_pb2 = None  # type: ignore

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.operator import operator_grpc, operator_pb2
from lumecode.actgraph.runtime.v1.operator import init_args
from lumecode.actgraph.runtime.v1.operator.operator_proxy import (
    OperatorDownstream as OpNetDownstream,
    OperatorProxy as OpNetProxy,
    OperatorUpstream as OpNetUpstream,
)
from lumecode.actgraph.runtime.v1.operator.operator_relay import OperatorRelay
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result
from lumecode.base.python.net.target_parser import NetTarget

LOG = logging.getLogger(__name__)
structuredLogger = lumesof_logging.getLogger(__name__)

OPERATOR_CONNECT_MAX_ATTEMPTS_ENV = "LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS"
OPERATOR_CONNECT_BACKOFF_MS_ENV = "LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS"
DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS = 60
DEFAULT_OPERATOR_CONNECT_BACKOFF_MS = 500
DEFAULT_OPNET_CONNECT_MAX_ATTEMPTS = 3
DEFAULT_OPNET_CONNECT_BACKOFF_MS = 1000
DEFAULT_OPNET_HEARTBEAT_MAX_CONSECUTIVE_FAILURES = 3


@dataclass(frozen=True)
class OperatorStatusSnapshot:
    status: int
    last_contact_ts: Optional[datetime]
    message: str


def _sidecarFlowAttrs(
    *,
    port: Optional[str] = None,
    messageId: Optional[str] = None,
    traceId: Optional[str] = None,
    streamKind: Optional[str] = None,
    exception: Optional[str] = None,
) -> dict[str, Any]:
    attrs: dict[str, Any] = {}
    if port:
        attrs[lumesof_logging.LUMESOF_PORT] = port
    if messageId:
        attrs[lumesof_logging.LUMESOF_MESSAGE_ID] = messageId
    if traceId:
        attrs[lumesof_logging.TRACE_ID] = traceId
    if streamKind:
        attrs[lumesof_logging.LUMESOF_STREAM_KIND] = streamKind
    if exception:
        attrs[lumesof_logging.EXCEPTION] = exception
    return attrs


class OperatorStatusTracker:
    def __init__(self) -> None:
        self._status = opnet_types_pb2.OperatorStatus.NOT_STARTED
        self._last_contact_ts: Optional[datetime] = None
        self._message = ""
        self._lock = asyncio.Lock()

    async def async_markDownloadFailed(self, message: str) -> None:
        await self._async_markTerminalFailure(
            opnet_types_pb2.OperatorStatus.DOWNLOAD_FAILED,
            message,
        )

    async def async_markLaunchFailed(self, message: str) -> None:
        await self._async_markTerminalFailure(
            opnet_types_pb2.OperatorStatus.LAUNCH_FAILED,
            message,
        )

    async def async_markOperatorConnected(self) -> None:
        await self.async_recordOperatorActivity()

    async def async_recordOperatorActivity(self) -> None:
        now = datetime.utcnow()
        async with self._lock:
            if self._status in (
                opnet_types_pb2.OperatorStatus.DOWNLOAD_FAILED,
                opnet_types_pb2.OperatorStatus.LAUNCH_FAILED,
            ):
                return
            self._status = opnet_types_pb2.OperatorStatus.RUNNING
            self._last_contact_ts = now
            self._message = ""

    async def async_refreshResponsiveness(self, *, timeout_s: float, has_work: bool = True) -> None:
        now = datetime.utcnow()
        async with self._lock:
            if self._status in (
                opnet_types_pb2.OperatorStatus.DOWNLOAD_FAILED,
                opnet_types_pb2.OperatorStatus.LAUNCH_FAILED,
            ):
                return
            if self._last_contact_ts is None:
                return
            drift_s = (now - self._last_contact_ts).total_seconds()
            if drift_s > timeout_s and has_work:
                self._status = opnet_types_pb2.OperatorStatus.NOT_RESPONSIVE
            else:
                self._status = opnet_types_pb2.OperatorStatus.RUNNING
            if self._status != opnet_types_pb2.OperatorStatus.NOT_RESPONSIVE:
                self._message = ""

    async def async_snapshot(self) -> OperatorStatusSnapshot:
        async with self._lock:
            return OperatorStatusSnapshot(
                status=self._status,
                last_contact_ts=self._last_contact_ts,
                message=self._message,
            )

    async def _async_markTerminalFailure(self, status: int, message: str) -> None:
        async with self._lock:
            if self._status in (
                opnet_types_pb2.OperatorStatus.DOWNLOAD_FAILED,
                opnet_types_pb2.OperatorStatus.LAUNCH_FAILED,
            ):
                return
            self._status = status
            self._message = message


def _expandOperatorInitArgs(init_args_json: str) -> list[str]:
    """Deserialize --operator-init-args JSON into a flat [--key, value, ...] list.

    Args:
        init_args_json: JSON-encoded object string from --operator-init-args, or empty.

    Returns:
        A flat list of CLI flag/value pairs to append to the operator docker command.

    Raises:
        RuntimeError: If init_args_json is not a valid JSON object, or a key
            collides with a flag owned by Operator.runMain.
    """
    try:
        return init_args.expandInitArgs(init_args_json)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc


def addOperatorConnectFlags(parser: Any) -> None:
    parser.add_argument(
        "--operator-connect-max-attempts",
        type=int,
        default=DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS,
        help=(
            "Maximum operator connect attempts from inside the container "
            f"(exported as {OPERATOR_CONNECT_MAX_ATTEMPTS_ENV})."
        ),
    )
    parser.add_argument(
        "--operator-connect-backoff-ms",
        type=int,
        default=DEFAULT_OPERATOR_CONNECT_BACKOFF_MS,
        help=(
            "Backoff in milliseconds between operator connect attempts from inside the container "
            f"(exported as {OPERATOR_CONNECT_BACKOFF_MS_ENV})."
        ),
    )
    parser.add_argument(
        "--opnet-connect-max-attempts",
        type=int,
        default=DEFAULT_OPNET_CONNECT_MAX_ATTEMPTS,
        help="Maximum attempts to connect to OpNet controller before sidecar exits.",
    )
    parser.add_argument(
        "--opnet-connect-backoff-ms",
        type=int,
        default=DEFAULT_OPNET_CONNECT_BACKOFF_MS,
        help="Backoff in milliseconds between OpNet controller connect retry attempts.",
    )
    parser.add_argument(
        "--opnet-heartbeat-max-consecutive-failures",
        type=int,
        default=DEFAULT_OPNET_HEARTBEAT_MAX_CONSECUTIVE_FAILURES,
        help="Maximum consecutive OpNet heartbeat failures before sidecar exits.",
    )


class _PublishStreamUpstream(OpNetUpstream):
    """Adapts the Publish gRPC stream to the OperatorRelay upstream API."""

    def __init__(
        self,
        stream: Stream[operator_pb2.DeliverRequest, operator_pb2.PublishResponse],
        reset_id: str,
        on_reset: Optional[Callable[[str], Awaitable[None]]] = None,
        on_activity: Optional[Callable[[], Awaitable[None]]] = None,
    ) -> None:
        self._stream = stream
        self._closed = False
        self._relay: Optional[OperatorRelay] = None
        self._reset_id = reset_id
        self._on_reset = on_reset
        self._on_activity = on_activity
        self._reset_notified = False

    def attachRelay(self, relay: OperatorRelay) -> None:
        self._relay = relay

    async def _notifyReset(self) -> None:
        if self._on_reset is None or self._reset_notified:
            return
        self._reset_notified = True
        await self._on_reset(self._reset_id)

    async def _notifyActivity(self) -> None:
        if self._on_activity is None:
            return
        with contextlib.suppress(Exception):
            await self._on_activity()

    async def async_getOpNetMessage(
        self,
    ) -> tuple[Result, operator_pb2.DeliverRequest]:
        if self._closed:
            await self._notifyReset()
            return Result(ok=False, message="publish stream closed"), operator_pb2.DeliverRequest()

        try:
            request = await self._stream.recv_message()
        except Exception:
            self._closed = True
            if self._relay is not None:
                self._relay.stop()
            await self._notifyReset()
            raise
        if request is None:
            self._closed = True
            if self._relay is not None:
                self._relay.stop()
            await self._notifyReset()
            return Result(ok=False, message="publish stream closed"), operator_pb2.DeliverRequest()

        structuredLogger.info(
            "Publish stream received request",
            event="lumeflow.sidecar.publish.received",
            attrs=_sidecarFlowAttrs(
                port=request.port,
                messageId=request.message_id or None,
                traceId=request.message_context.trace_id or None,
                streamKind="publish",
            ) | {
                lumesof_logging.EVENT_OUTCOME: "start",
            },
        )
        await self._notifyActivity()
        return Result(ok=True), request

    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        return Result(ok=True)

    async def async_reset(self, reset_id: str) -> Result:
        return Result(ok=True)

    @property
    def resetNotified(self) -> bool:
        return self._reset_notified

    async def sendResponse(
        self, response: operator_pb2.PublishResponse
    ) -> None:
        if response.error.code == 0:
            response.error.code = code_pb2.OK
        await self._stream.send_message(response)


class _ProxyPublishDownstream(OpNetDownstream):
    """Forwards publish requests into the OpNet proxy and records responses."""

    def __init__(self, proxy: OpNetProxy, upstream: _PublishStreamUpstream) -> None:
        self._proxy = proxy
        self._upstream = upstream

    async def async_putOpNetMessage(
        self, request: operator_pb2.DeliverRequest
    ) -> Result:
        structuredLogger.info(
            "Dispatching publish to OpNet",
            event="lumeflow.sidecar.publish.dispatch",
            attrs=_sidecarFlowAttrs(
                port=request.port,
                messageId=request.message_id or None,
                traceId=request.message_context.trace_id or None,
                streamKind="publish",
            ) | {
                lumesof_logging.EVENT_OUTCOME: "start",
            },
        )
        try:
            result = await self._proxy.async_putOpNetMessage(request)
        except asyncio.CancelledError:  # pragma: no cover - cooperative shutdown
            raise
        except Exception as exc:  # pragma: no cover - backend failure
            LOG.exception("OpNet proxy publish raised for port=%s", request.port)
            result = Result(ok=False, message=str(exc) or "opnet proxy publish failed")

        response = operator_pb2.PublishResponse(
            port=request.port,
            message_id=request.message_id,
        )
        if request.HasField("message_context"):
            response.message_context.CopyFrom(request.message_context)

        if result.ok:
            response.error.code = code_pb2.OK
        else:
            if result.message == "opnet proxy is not configured":
                response.error.code = code_pb2.UNAVAILABLE
            else:
                response.error.code = code_pb2.UNKNOWN
            response.error.message = result.message or "opnet publish failed"
            structuredLogger.warning(
                "OpNet publish failed",
                event="lumeflow.sidecar.publish.failed",
                attrs=_sidecarFlowAttrs(
                    port=request.port,
                    messageId=request.message_id or None,
                    traceId=request.message_context.trace_id or None,
                    streamKind="publish",
                    exception=result.message or None,
                ) | {
                    lumesof_logging.EVENT_OUTCOME: "failure",
                },
            )

        with contextlib.suppress(asyncio.CancelledError):
            await self._upstream.sendResponse(response)

        if result.ok:
            structuredLogger.info(
                "Publish dispatched to OpNet",
                event="lumeflow.sidecar.publish.completed",
                attrs=_sidecarFlowAttrs(
                    port=request.port,
                    messageId=request.message_id or None,
                    traceId=request.message_context.trace_id or None,
                    streamKind="publish",
                ) | {
                    lumesof_logging.EVENT_OUTCOME: "success",
                },
            )

        # Always report success back to the relay so that the response is emitted.
        return Result(ok=True)


class _AckStreamUpstream(OpNetUpstream):
    """Adapts the Ack gRPC stream for OperatorRelay consumption."""

    def __init__(
        self,
        stream: Stream[operator_pb2.AckRequest, operator_pb2.DeliverRequest],
        stop_event: asyncio.Event,
        reset_id: str,
        on_reset: Optional[Callable[[str], Awaitable[None]]] = None,
        on_activity: Optional[Callable[[], Awaitable[None]]] = None,
    ) -> None:
        self._stream = stream
        self._stop_event = stop_event
        self._relay: Optional[OperatorRelay] = None
        self._closed = False
        self._reset_id = reset_id
        self._on_reset = on_reset
        self._on_activity = on_activity
        self._reset_notified = False

    def attachRelay(self, relay: OperatorRelay) -> None:
        self._relay = relay

    async def _notifyReset(self) -> None:
        if self._on_reset is None or self._reset_notified:
            return
        self._reset_notified = True
        await self._on_reset(self._reset_id)

    async def _notifyActivity(self) -> None:
        if self._on_activity is None:
            return
        with contextlib.suppress(Exception):
            await self._on_activity()

    async def async_getOpNetMessage(
        self,
    ) -> tuple[Result, operator_pb2.DeliverRequest]:
        if self._closed or self._stop_event.is_set():
            await self._notifyReset()
            return Result(ok=False, message="ack stream stopping"), operator_pb2.DeliverRequest()

        while True:
            try:
                ack = await self._stream.recv_message()
            except Exception:
                self._closed = True
                self._stop_event.set()
                if self._relay is not None:
                    self._relay.stop()
                await self._notifyReset()
                raise
            if ack is None:
                self._closed = True
                self._stop_event.set()
                if self._relay is not None:
                    self._relay.stop()
                await self._notifyReset()
                return Result(ok=False, message="ack stream closed"), operator_pb2.DeliverRequest()

            if not ack.message_id:
                LOG.debug("received ack handshake without message id; ignoring")
                continue

            structuredLogger.info(
                "Ack stream received request",
                event="lumeflow.sidecar.ack.received",
                attrs=_sidecarFlowAttrs(
                    port=ack.port,
                    messageId=ack.message_id,
                    streamKind="ack",
                ) | {
                    lumesof_logging.EVENT_OUTCOME: "start",
                },
            )
            await self._notifyActivity()
            deliver = operator_pb2.DeliverRequest(port=ack.port, message_id=ack.message_id)
            if (
                status_pb2 is not None
                and (ack.error.code != 0 or bool(ack.error.message))
            ):
                packedStatus = AnyMessage()
                packedStatus.Pack(ack.error)
                deliver.payload.CopyFrom(packedStatus)
            return Result(ok=True), deliver

    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        # Ack stream does not require additional acknowledgements back to the client.
        return Result(ok=True)

    async def async_reset(self, reset_id: str) -> Result:
        return Result(ok=True)

    @property
    def resetNotified(self) -> bool:
        return self._reset_notified


class _ProxyAckDownstream(OpNetDownstream):
    """Converts relay deliveries back into proxy acknowledgements."""

    def __init__(self, proxy: OpNetProxy) -> None:
        self._proxy = proxy

    async def async_putOpNetMessage(
        self, request: operator_pb2.DeliverRequest
    ) -> Result:
        ack = operator_pb2.AckRequest(port=request.port, message_id=request.message_id)
        if status_pb2 is not None and request.payload.type_url:
            unpackedStatus = status_pb2.Status()
            if request.payload.Unpack(unpackedStatus):
                ack.error.CopyFrom(unpackedStatus)
        structuredLogger.info(
            "Dispatching ack to OpNet",
            event="lumeflow.sidecar.ack.dispatch",
            attrs=_sidecarFlowAttrs(
                port=ack.port,
                messageId=ack.message_id or None,
                streamKind="ack",
            ) | {
                lumesof_logging.EVENT_OUTCOME: "start",
            },
        )
        try:
            result = await self._proxy.async_ack(ack)
        except asyncio.CancelledError:  # pragma: no cover - cooperative shutdown
            raise
        except Exception as exc:  # pragma: no cover - backend failure
            LOG.exception(
                "OpNet proxy ack raised for port=%s message_id=%s",
                ack.port,
                ack.message_id or "<none>",
            )
            return Result(ok=False, message=str(exc) or "opnet ack failed")

        if not result.ok:
            structuredLogger.warning(
                "OpNet ack failed",
                event="lumeflow.sidecar.ack.failed",
                attrs=_sidecarFlowAttrs(
                    port=ack.port,
                    messageId=ack.message_id or None,
                    streamKind="ack",
                    exception=result.message or None,
                ) | {
                    lumesof_logging.EVENT_OUTCOME: "failure",
                },
            )
        else:
            structuredLogger.info(
                "Ack dispatched to OpNet",
                event="lumeflow.sidecar.ack.completed",
                attrs=_sidecarFlowAttrs(
                    port=ack.port,
                    messageId=ack.message_id or None,
                    streamKind="ack",
                ) | {
                    lumesof_logging.EVENT_OUTCOME: "success",
                },
            )
        return result


class _StreamDeliverDownstream(OpNetDownstream):
    """Forwards deliveries from the proxy to the operator Ack stream."""

    def __init__(
        self,
        stream: Stream[operator_pb2.AckRequest, operator_pb2.DeliverRequest],
        on_activity: Optional[Callable[[], Awaitable[None]]] = None,
    ) -> None:
        self._stream = stream
        self._initial_sent = False
        self._on_activity = on_activity

    async def async_putOpNetMessage(
        self, request: operator_pb2.DeliverRequest
    ) -> Result:
        if not self._initial_sent:
            send_initial = getattr(self._stream, "send_initial_metadata", None)
            if callable(send_initial):
                with contextlib.suppress(Exception):
                    await send_initial()
            self._initial_sent = True
        try:
            await self._stream.send_message(request)
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("Failed to forward delivery to operator")
            return Result(ok=False, message="failed to send delivery to operator")
        if self._on_activity is not None:
            with contextlib.suppress(Exception):
                await self._on_activity()
        structuredLogger.info(
            "Forwarded delivery to operator",
            event="lumeflow.sidecar.delivery.forwarded",
            attrs=_sidecarFlowAttrs(
                port=request.port,
                messageId=request.message_id or None,
                traceId=request.message_context.trace_id or None,
                streamKind="ack",
            ) | {
                lumesof_logging.EVENT_OUTCOME: "success",
            },
        )
        return Result(ok=True)


class _ProxyDeliverUpstream(OpNetUpstream):
    """Fetches deliveries from the OpNet proxy for operator consumption."""

    def __init__(self, proxy: OpNetProxy, stop_event: asyncio.Event) -> None:
        self._proxy = proxy
        self._stop_event = stop_event
        self._relay: Optional[OperatorRelay] = None

    def attachRelay(self, relay: OperatorRelay) -> None:
        self._relay = relay

    async def async_getOpNetMessage(
        self,
    ) -> tuple[Result, operator_pb2.DeliverRequest]:
        if self._stop_event.is_set():
            if self._relay is not None:
                self._relay.stop()
            return Result(ok=False, message="deliver relay stopped"), operator_pb2.DeliverRequest()

        try:
            result, delivery = await self._proxy.async_getOpNetMessage()
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            LOG.info("GetOpNetMessage timed out")
            return Result(ok=False, message="GetOpNetMessage timed out"), operator_pb2.DeliverRequest()
        except Exception:
            LOG.exception("OpNet proxy delivery retrieval failed")
            return Result(ok=False, message="opnet delivery failure"), operator_pb2.DeliverRequest()

        if not result.ok:
            LOG.warning("OpNet delivery fetch failed: %s", result.message or "<no message>")
            return result, operator_pb2.DeliverRequest()

        structuredLogger.info(
            "Fetched delivery from OpNet",
            event="lumeflow.sidecar.delivery.fetched",
            attrs=_sidecarFlowAttrs(
                port=delivery.port,
                messageId=delivery.message_id or None,
                traceId=delivery.message_context.trace_id or None,
                streamKind="ack",
            ) | {
                lumesof_logging.EVENT_OUTCOME: "success",
            },
        )
        return Result(ok=True), delivery

    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        # Passing acks back into the proxy is handled by the main ack relay.
        return Result(ok=True)

    async def async_reset(self, reset_id: str) -> Result:
        try:
            return await self._proxy.async_reset(reset_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("OpNet proxy reset failed for id=%s", reset_id)
            return Result(ok=False, message="opnet reset failed")


class _UnconfiguredOpNetProxy(OpNetProxy):
    """Fallback proxy used when no OpNet proxy is injected."""

    _ERROR_MESSAGE = (
        "No OpNet proxy configured for python sidecar; "
        "this runtime requires explicit proxy injection."
    )

    async def async_setup(
        self,
        *,
        connections: Sequence[opnet_types_pb2.OpNetConnection],
    ) -> Result:
        del connections
        return Result(ok=False, message=self._ERROR_MESSAGE)

    async def async_putOpNetMessage(
        self, request: operator_pb2.DeliverRequest
    ) -> Result:
        del request
        return Result(ok=False, message=self._ERROR_MESSAGE)

    async def async_getOpNetMessage(self) -> tuple[Result, operator_pb2.DeliverRequest]:
        return Result(ok=False, message=self._ERROR_MESSAGE), operator_pb2.DeliverRequest()

    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        del request
        return Result(ok=False, message=self._ERROR_MESSAGE)

    async def async_reset(self, reset_id: str) -> Result:
        del reset_id
        return Result(ok=False, message=self._ERROR_MESSAGE)

    async def async_hasWork(self) -> bool:
        return False


class SimpleOperatorSidecar(operator_grpc.OperatorSidecarBase):
    """grpclib OperatorSidecar service with optional OpNet proxy routing."""

    def __init__(
        self,
        opnet_proxy: Optional[OpNetProxy] = None,
        status_tracker: Optional[OperatorStatusTracker] = None,
        *,
        error_backoff: float = 0.1,
    ) -> None:
        super().__init__()
        self._opnet_proxy: OpNetProxy = opnet_proxy or _UnconfiguredOpNetProxy()
        self._error_backoff = max(error_backoff, 0.0)
        self._status_tracker = status_tracker

    async def _maybeBackoff(self) -> None:
        if self._error_backoff > 0:
            await asyncio.sleep(self._error_backoff)

    async def _async_markOperatorConnected(self) -> None:
        if self._status_tracker is None:
            return
        await self._status_tracker.async_markOperatorConnected()

    async def _async_recordOperatorActivity(self) -> None:
        if self._status_tracker is None:
            return
        await self._status_tracker.async_recordOperatorActivity()

    async def async_hasWork(self) -> bool:
        return await self._opnet_proxy.async_hasWork()

    @staticmethod
    def _streamResetId(kind: str, stream: Stream[Any, Any]) -> str:
        return f"{kind}:{id(stream)}"

    async def _handleStreamReset(self, reset_id: str) -> None:
        LOG.info("Initiating OpNet proxy reset for id=%s", reset_id)
        try:
            result = await self._opnet_proxy.async_reset(reset_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("OpNet proxy reset raised for id=%s", reset_id)
            return
        if not result.ok:
            LOG.warning(
                "OpNet proxy reset failed for id=%s: %s",
                reset_id,
                result.message or "<no message>",
            )

    async def async_configureOpNetLinks(
        self,
        connections: Sequence[opnet_types_pb2.OpNetConnection],
    ) -> None:
        LOG.info(
            "Configuring OpNet proxy links connection_count=%d",
            len(connections),
        )
        result = await self._opnet_proxy.async_setup(
            connections=connections,
        )
        if not result.ok:
            LOG.warning(
                "OpNet proxy link configuration failed message=%s",
                result.message or "<none>",
            )
            raise RuntimeError(f"OpNet proxy setup failed: {result.message or 'unknown error'}")
        LOG.info("Configured OpNet proxy links successfully")

    async def Publish(
        self, stream: Stream[operator_pb2.DeliverRequest, operator_pb2.PublishResponse]
    ) -> None:  # type: ignore[override]
        structuredLogger.info(
            "Operator connected to Publish stream",
            event="lumeflow.sidecar.publish.connected",
        )
        await self._async_markOperatorConnected()
        reset_id = self._streamResetId("publish", stream)
        structuredLogger.info(
            "Starting publish dispatch loop",
            event="lumeflow.sidecar.publish.loop_started",
            attrs={"reset_id": reset_id},
        )
        publish_upstream = _PublishStreamUpstream(
            stream,
            reset_id,
            self._handleStreamReset,
            self._async_recordOperatorActivity,
        )
        try:
            proxy = self._opnet_proxy

            publish_downstream = _ProxyPublishDownstream(proxy, publish_upstream)
            relay = OperatorRelay(
                publish_upstream,
                publish_downstream,
                error_backoff=self._error_backoff,
                pass_through=True,
            )
            publish_upstream.attachRelay(relay)

            try:
                await relay.start()
            finally:
                relay.stop()
        finally:
            if not publish_upstream.resetNotified:
                await self._handleStreamReset(reset_id)
            structuredLogger.info(
                "Operator disconnected from Publish stream",
                event="lumeflow.sidecar.publish.disconnected",
                attrs={"reset_id": reset_id},
            )

    async def Ack(
        self, stream: Stream[operator_pb2.AckRequest, operator_pb2.DeliverRequest]
    ) -> None:  # type: ignore[override]
        structuredLogger.info(
            "Operator connected to Ack stream",
            event="lumeflow.sidecar.ack.connected",
        )
        await self._async_markOperatorConnected()
        reset_id = self._streamResetId("ack", stream)
        structuredLogger.info(
            "Starting ack and deliver dispatch loops",
            event="lumeflow.sidecar.ack.loop_started",
            attrs={"reset_id": reset_id},
        )
        ack_upstream: Optional[_AckStreamUpstream] = None
        try:
            proxy = self._opnet_proxy

            stop_event = asyncio.Event()
            ack_upstream = _AckStreamUpstream(
                stream,
                stop_event,
                reset_id,
                self._handleStreamReset,
                self._async_recordOperatorActivity,
            )
            ack_downstream = _ProxyAckDownstream(proxy)
            ack_relay = OperatorRelay(
                ack_upstream,
                ack_downstream,
                error_backoff=self._error_backoff,
                pass_through=True,
            )
            ack_upstream.attachRelay(ack_relay)

            deliver_upstream = _ProxyDeliverUpstream(proxy, stop_event)
            deliver_downstream = _StreamDeliverDownstream(
                stream,
                self._async_recordOperatorActivity,
            )
            deliver_relay = OperatorRelay(
                deliver_upstream,
                deliver_downstream,
                error_backoff=self._error_backoff,
                pass_through=True,
            )
            deliver_upstream.attachRelay(deliver_relay)

            send_initial = getattr(stream, "send_initial_metadata", None)
            if callable(send_initial):
                with contextlib.suppress(Exception):
                    await send_initial()

            ack_task = asyncio.create_task(ack_relay.start())
            deliver_task = asyncio.create_task(deliver_relay.start())

            try:
                await asyncio.wait(
                    {ack_task, deliver_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            except asyncio.CancelledError:
                raise
            finally:
                stop_event.set()
                ack_relay.stop()
                deliver_relay.stop()
                for task in (ack_task, deliver_task):
                    if not task.done():
                        task.cancel()
                for task in (ack_task, deliver_task):
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
        finally:
            if ack_upstream is not None and not ack_upstream.resetNotified:
                await self._handleStreamReset(reset_id)
            structuredLogger.info(
                "Operator disconnected from Ack stream",
                event="lumeflow.sidecar.ack.disconnected",
                attrs={"reset_id": reset_id},
            )

    async def Promise(
        self, stream: Stream[operator_pb2.PromiseRequest, operator_pb2.PromiseResponse]
    ) -> None:  # type: ignore[override]
        raise GRPCError(
            Status.UNIMPLEMENTED,
            "the test sidecar does not relay Promise operations",
        )

    async def Kv(
        self, stream: Stream[operator_pb2.KvRequest, operator_pb2.KvResponse]
    ) -> None:  # type: ignore[override]
        raise GRPCError(
            Status.UNIMPLEMENTED,
            "the test sidecar does not serve KV stores",
        )


async def serve(bind: str, *, service: Optional[SimpleOperatorSidecar] = None) -> Server:
    """Start the OperatorSidecar server bound to TCP or a Unix socket."""

    sidecar = service or SimpleOperatorSidecar()
    server = Server([sidecar])
    normalizedBind = bind if bind.startswith("tcp://") or bind.startswith("unix:///") else f"tcp://{bind}"
    bindTarget = NetTarget.parseTarget(normalizedBind).withUdsMode(0o666)
    await bindTarget.async_bindGrpclibServer(server)
    if bindTarget.getPath():
        LOG.info("listening on unix:///%s", bindTarget.getPath())
    else:
        LOG.info("listening on %s:%s", bindTarget.getHost(), bindTarget.getPort())

    return server


def _normalizeDockerArgFlags(argv: Sequence[str]) -> list[str]:
    """Ensure --docker-arg values that start with '-' are passed correctly."""

    normalized: list[str] = []
    i = 0
    while i < len(argv):
        token = argv[i]
        if token == "--docker-arg" and i + 1 < len(argv):
            value = argv[i + 1]
            if value.startswith("-"):
                normalized.append(f"--docker-arg={value}")
                i += 2
                continue
        normalized.append(token)
        i += 1
    return normalized


__all__ = [
    "OperatorStatusSnapshot",
    "OperatorStatusTracker",
    "SimpleOperatorSidecar",
    "serve",
    "_expandOperatorInitArgs",
    "_normalizeDockerArgFlags",
    "addOperatorConnectFlags",
]
