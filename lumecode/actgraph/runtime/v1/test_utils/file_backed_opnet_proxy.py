"""File-backed OpNet proxy for standalone operator testing."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import logging
from pathlib import Path
from typing import Awaitable, Callable, Optional, Sequence, Tuple

from google.protobuf.internal.decoder import _DecodeVarint32
from google.protobuf.internal.encoder import _VarintBytes

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator_proxy import OperatorProxy
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result

LOG = logging.getLogger(__name__)


def _encodeDelimitedMessage(payload: bytes) -> bytes:
  return _VarintBytes(len(payload)) + payload


def _decodeDelimitedDeliverRequests(
    *,
    payload: bytes,
    filePath: str,
    portName: str,
) -> list[operator_pb2.DeliverRequest]:
  messages: list[operator_pb2.DeliverRequest] = []
  offset = 0
  while offset < len(payload):
    try:
      size, nextOffset = _DecodeVarint32(payload, offset)
    except Exception as exc:  # pragma: no cover - defensive parsing path
      raise RuntimeError(
          f"Failed to decode protobuf length prefix file={filePath} "
          f"port={portName} offset={offset}: {exc}"
      ) from exc
    offset = nextOffset
    endOffset = offset + size
    if endOffset > len(payload):
      raise RuntimeError(
          f"Truncated protobuf payload file={filePath} port={portName} "
          f"offset={offset} size={size} file_size={len(payload)}"
      )
    message = operator_pb2.DeliverRequest()
    try:
      message.ParseFromString(payload[offset:endOffset])
    except Exception as exc:  # pragma: no cover - defensive parsing path
      raise RuntimeError(
          f"Failed to parse DeliverRequest file={filePath} port={portName} "
          f"offset={offset} size={size}: {exc}"
      ) from exc
    if message.port and message.port != portName:
      raise RuntimeError(
          f"DeliverRequest port mismatch file={filePath} expected_port={portName} "
          f"actual_port={message.port}"
      )
    if not message.port:
      message.port = portName
    messages.append(message)
    offset = endOffset
  return messages


@dataclasses.dataclass(frozen=True)
class AckReport:
  """One ack/nack report, as the proxy's callers care about it.

  This is deliberately *not* the JSON envelope the UDS path puts on the wire.
  That envelope's nesting (``{"port": ..., "message": {"message_id": ...}}``)
  exists only because the report had to be serialized and framed for a socket
  hop; it carries no meaning of its own. An in-process sink has no wire, so
  handing it the wire shape would preserve a structure for no reason and pin
  the two transports together -- reshaping the JSON would then silently change
  every in-process callback's input. A frozen dataclass keeps the transport's
  encoding where it belongs (in the transport) and gives sinks a typed,
  immutable, misspelling-proof value instead of a nested dict of ``Any``.
  """

  port: str
  messageId: str
  status: str


#: An in-process replacement for the ack-report UDS hop. ``async_ack`` is
#: itself ``async``, so the natural shape for a sink is an async callable; it
#: is awaited exactly once per reported message, in the order the reports are
#: produced.
AckReportSink = Callable[[AckReport], Awaitable[None]]


class FileBackedOpNetProxy(OperatorProxy):
  """OpNet proxy backed by one-time ingress files and append-only egress files."""

  def __init__(
      self,
      *,
      ingressFilesByPort: dict[str, str],
      egressFilesByPort: dict[str, str],
      ingressPortOrder: Sequence[str],
      ackReportUdsPath: str = "",
      ackReportSink: Optional[AckReportSink] = None,
  ) -> None:
    """Build a proxy.

    Exactly one ack-report transport must be supplied. ``ackReportUdsPath``
    dials a Unix socket and writes a JSON line per report -- the shape a
    separate listener process expects. ``ackReportSink`` is awaited directly
    with an :class:`AckReport`, for the case where the listener lives in this
    same process and the socket hop would buy nothing. Supplying both is
    ambiguous about which one is authoritative and supplying neither drops
    reports on the floor, so both are rejected up front rather than at the
    first ack.
    """
    self._ingressFilesByPort = dict(ingressFilesByPort)
    self._egressFilesByPort = dict(egressFilesByPort)
    self._ackReportUdsPath = (ackReportUdsPath or "").strip()
    self._ackReportSink = ackReportSink
    if self._ackReportUdsPath and self._ackReportSink is not None:
      raise ValueError(
          "ackReportUdsPath and ackReportSink are mutually exclusive; set exactly one"
      )
    if not self._ackReportUdsPath and self._ackReportSink is None:
      raise ValueError("exactly one of ackReportUdsPath or ackReportSink must be set")
    self._ingressQueue: asyncio.Queue[operator_pb2.DeliverRequest] = asyncio.Queue()
    self._loadIngressFiles(ingressPortOrder=ingressPortOrder)

  def _loadIngressFiles(self, *, ingressPortOrder: Sequence[str]) -> None:
    totalMessages = 0
    for portName in ingressPortOrder:
      filePath = self._ingressFilesByPort[portName]
      path = Path(filePath)
      if not path.exists():
        raise RuntimeError(
            f"Ingress file does not exist for port={portName}: {filePath}"
        )
      raw = path.read_bytes()
      messages = _decodeDelimitedDeliverRequests(
          payload=raw,
          filePath=filePath,
          portName=portName,
      )
      for message in messages:
        cloned = operator_pb2.DeliverRequest()
        cloned.CopyFrom(message)
        self._ingressQueue.put_nowait(cloned)
      totalMessages += len(messages)
      LOG.info(
          "Loaded ingress messages from file port=%s file=%s message_count=%d",
          portName,
          filePath,
          len(messages),
      )
    LOG.info("Loaded total ingress messages=%d", totalMessages)

  async def async_setup(
      self,
      *,
      connections: Sequence[opnet_types_pb2.OpNetConnection],
  ) -> Result:
    del connections
    return Result(ok=True)

  async def async_getOpNetMessage(
      self,
  ) -> Tuple[Result, operator_pb2.DeliverRequest]:
    message = await self._ingressQueue.get()
    return Result(ok=True), message

  async def async_putOpNetMessage(
      self,
      request: operator_pb2.DeliverRequest,
  ) -> Result:
    filePath = self._egressFilesByPort.get(request.port)
    if not filePath:
      return Result(
          ok=False,
          message=f"No egress file configured for port={request.port}",
      )
    try:
      path = Path(filePath)
      path.parent.mkdir(parents=True, exist_ok=True)
      cloned = operator_pb2.DeliverRequest()
      cloned.CopyFrom(request)
      payload = cloned.SerializeToString()
      with path.open("ab") as fh:
        fh.write(_encodeDelimitedMessage(payload))
    except Exception as exc:
      return Result(
          ok=False,
          message=(
              f"Failed to write egress message port={request.port} file={filePath}: "
              f"{type(exc).__name__}: {exc}"
          ),
      )
    return Result(ok=True)

  async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
    if not request.message_id:
      LOG.info(
          "Received ack/nack without message_id port=%s; ignoring report",
          request.port or "<none>",
      )
      return Result(ok=True)

    if request.error.code == 0:
      LOG.info(
          "Received ACK from operator port=%s message_id=%s",
          request.port,
          request.message_id or "<none>",
      )
    else:
      LOG.warning(
          "Received NACK from operator port=%s message_id=%s code=%s message=%s",
          request.port,
          request.message_id or "<none>",
          request.error.code,
          request.error.message or "<none>",
      )
    report = AckReport(
        port=request.port,
        messageId=request.message_id,
        status="ack" if request.error.code == 0 else "nack",
    )
    sink = self._ackReportSink
    if sink is not None:
      return await self._async_reportOverSink(sink=sink, report=report)
    return await self._async_reportOverUds(report=report)

  def _ackReportFailureMessage(
      self,
      *,
      transport: str,
      report: AckReport,
      exc: Exception,
  ) -> str:
    """Render the failure text shared by both ack-report transports.

    Both paths render through here so a report failure reads the same however
    it was carried; only the leading transport clause differs.
    """
    return (
        f"Failed to report ack/nack over {transport} "
        f"port={report.port} "
        f"message_id={report.messageId}: {type(exc).__name__}: {exc}"
    )

  async def _async_reportOverUds(self, *, report: AckReport) -> Result:
    reportPayload = {
        "port": report.port,
        "message": {
            "message_id": report.messageId,
            "status": report.status,
        },
    }
    writer = None
    try:
      _, writer = await asyncio.open_unix_connection(self._ackReportUdsPath)
      writer.write((json.dumps(reportPayload, separators=(",", ":")) + "\n").encode("utf-8"))
      await writer.drain()
    except Exception as exc:
      return Result(
          ok=False,
          message=self._ackReportFailureMessage(
              transport=f"UDS path={self._ackReportUdsPath}",
              report=report,
              exc=exc,
          ),
      )
    finally:
      if writer is not None:
        writer.close()
        with contextlib.suppress(Exception):
          await writer.wait_closed()
    return Result(ok=True)

  async def _async_reportOverSink(
      self,
      *,
      sink: AckReportSink,
      report: AckReport,
  ) -> Result:
    # The sink arrives as a parameter rather than being re-read from `self`:
    # `async_ack` has already established it is not None, and passing it in
    # keeps that narrowing in the type system instead of an `assert` that a
    # `python -O` interpreter would strip out of the shipped wheel.
    #
    # A sink that raises must not change the operator's ack behaviour, so its
    # exception is absorbed into a failed Result exactly as a socket error is
    # on the UDS path. `except Exception` is deliberate and matches the UDS
    # path: `asyncio.CancelledError` derives from `BaseException`, so a
    # cancellation still propagates and is never mistaken for a sink failure.
    try:
      await sink(report)
    except Exception as exc:
      return Result(
          ok=False,
          message=self._ackReportFailureMessage(
              transport="in-process sink",
              report=report,
              exc=exc,
          ),
      )
    return Result(ok=True)

  async def async_reset(self, reset_id: str) -> Result:
    LOG.info("Received proxy reset request reset_id=%s", reset_id)
    return Result(ok=True)

  async def async_hasWork(self) -> bool:
    return not self._ingressQueue.empty()


__all__ = [
    "AckReport",
    "AckReportSink",
    "FileBackedOpNetProxy",
    "_decodeDelimitedDeliverRequests",
    "_encodeDelimitedMessage",
]
