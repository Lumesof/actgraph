"""Tests for `FileBackedOpNetProxy`'s two ack-report transports.

The proxy can report an ack/nack either over a Unix socket (a listener in a
separate process) or by awaiting an in-process sink. The two must stay
observably identical apart from transport, so the equivalence test below drives
the *same* deliveries through both and compares the reports the two produce.

Everything here is hermetic: no Docker, no operator container, no gRPC. The UDS
half uses a real `asyncio.start_unix_server` listener -- per the repo's test
rules a socket test binds UDS, and this path is UDS by construction. The sink
half uses a real recording class rather than a `unittest.mock` double, so an
assertion about what the sink received can actually fail.
"""

from __future__ import annotations

import asyncio
import json
import logging
import tempfile
import unittest
from pathlib import Path

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
    AckReport,
    FileBackedOpNetProxy,
    _encodeDelimitedMessage,
)


class _RecordingSink:
  """A real async callable that records every report it is handed.

  Deliberately not a `unittest.mock.AsyncMock`: a mock answers any attribute
  and would let an assertion about `messageId` pass even if the proxy handed it
  a differently-shaped object.
  """

  def __init__(self) -> None:
    self.reports: list[AckReport] = []

  async def __call__(self, report: AckReport) -> None:
    self.reports.append(report)


class _RaisingSink:
  """A real async callable that always raises, recording its calls."""

  def __init__(self, *, exc: BaseException) -> None:
    self._exc = exc
    self.callCount = 0

  async def __call__(self, report: AckReport) -> None:
    del report
    self.callCount += 1
    raise self._exc


def _ackRequest(*, port: str, messageId: str, errorCode: int = 0) -> operator_pb2.AckRequest:
  """Build the exact type `Operator` hands `async_ack` in production."""
  request = operator_pb2.AckRequest(port=port, message_id=messageId)
  if errorCode:
    request.error.code = errorCode
    request.error.message = "downstream failure"
  return request


class FileBackedOpNetProxyAckReportTests(unittest.IsolatedAsyncioTestCase):

  def setUp(self) -> None:
    self._tempDir = tempfile.TemporaryDirectory()
    self.addCleanup(self._tempDir.cleanup)
    self._root = Path(self._tempDir.name)
    self._ingressPath = self._root / "ingress.bin"
    # One real delimited DeliverRequest: the constructor loads ingress eagerly
    # and raises if the file is missing, so every proxy here needs a real one.
    self._ingressPath.write_bytes(
        _encodeDelimitedMessage(
            operator_pb2.DeliverRequest(port="in", message_id="seed").SerializeToString()
        )
    )
    self._egressPath = self._root / "egress.bin"

  def _makeProxy(self, **ackKwargs) -> FileBackedOpNetProxy:
    return FileBackedOpNetProxy(
        ingressFilesByPort={"in": str(self._ingressPath)},
        egressFilesByPort={"out": str(self._egressPath)},
        ingressPortOrder=["in"],
        **ackKwargs,
    )

  async def _async_startUdsListener(
      self,
      *,
      socketPath: Path,
  ) -> tuple[asyncio.AbstractServer, "asyncio.Queue[dict[str, str]]", list[bytes]]:
    """Start a real UDS listener that decodes the proxy's JSON report lines.

    It also keeps every line verbatim. Both real listeners
    (`standalone_operator_test_driver._parseAckEvent` and the sidecar test's)
    are `readline()`-based and the proxy closes the writer after each report,
    so a payload with no trailing newline or with different JSON separators
    still arrives intact at EOF -- decoded reports alone therefore cannot
    detect wire-framing drift. `rawLines` is what makes that drift visible.
    """
    reportQueue: asyncio.Queue[dict[str, str]] = asyncio.Queue()
    rawLines: list[bytes] = []

    async def _async_handleConnection(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
      try:
        while True:
          line = await reader.readline()
          if not line:
            return
          rawLines.append(line)
          payload = json.loads(line.decode("utf-8"))
          message = payload.get("message", {})
          reportQueue.put_nowait({
              "port": str(payload.get("port") or ""),
              "message_id": str(message.get("message_id") or ""),
              "status": str(message.get("status") or ""),
          })
      finally:
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_unix_server(_async_handleConnection, path=str(socketPath))
    self.addCleanup(server.close)
    return server, reportQueue, rawLines

  async def _async_collectUdsReports(
      self,
      *,
      requests: list[operator_pb2.AckRequest],
  ) -> tuple[list[dict[str, str]], list[bool]]:
    """Drive `requests` through a proxy wired to a real UDS listener."""
    socketPath = self._root / "uds_reports.sock"
    if socketPath.exists():
      socketPath.unlink()
    server, reportQueue, _rawLines = await self._async_startUdsListener(socketPath=socketPath)
    try:
      proxy = self._makeProxy(ackReportUdsPath=str(socketPath))
      okFlags = [(await proxy.async_ack(request)).ok for request in requests]
      collected = [
          await asyncio.wait_for(reportQueue.get(), timeout=5.0) for _ in requests
      ]
      return collected, okFlags
    finally:
      server.close()
      await server.wait_closed()

  @staticmethod
  async def _async_waitForLines(*, rawLines: list[bytes], count: int) -> None:
    while len(rawLines) < count:
      await asyncio.sleep(0.005)

  # -- constructor validation ------------------------------------------------

  def test_constructorRejectsBothAckTransports(self) -> None:
    sink = _RecordingSink()
    with self.assertRaisesRegex(ValueError, "mutually exclusive"):
      self._makeProxy(
          ackReportUdsPath=str(self._root / "unused.sock"),
          ackReportSink=sink,
      )

  def test_constructorRejectsNeitherAckTransport(self) -> None:
    with self.assertRaisesRegex(ValueError, "exactly one of"):
      self._makeProxy()

  def test_constructorRejectsBlankUdsPathWithNoSink(self) -> None:
    # The path is stripped before the emptiness check, so whitespace must not
    # sneak past as a configured transport.
    with self.assertRaisesRegex(ValueError, "exactly one of"):
      self._makeProxy(ackReportUdsPath="   ")

  def test_constructorAcceptsUdsPathAlone(self) -> None:
    proxy = self._makeProxy(ackReportUdsPath=str(self._root / "alone.sock"))
    self.assertIsInstance(proxy, FileBackedOpNetProxy)

  def test_constructorAcceptsSinkAlone(self) -> None:
    proxy = self._makeProxy(ackReportSink=_RecordingSink())
    self.assertIsInstance(proxy, FileBackedOpNetProxy)

  # -- sink delivery ---------------------------------------------------------

  async def test_sinkReceivesOneReportPerAck(self) -> None:
    sink = _RecordingSink()
    proxy = self._makeProxy(ackReportSink=sink)

    first = await proxy.async_ack(_ackRequest(port="in", messageId="m1"))
    second = await proxy.async_ack(_ackRequest(port="other", messageId="m2"))

    self.assertTrue(first.ok)
    self.assertTrue(second.ok)
    self.assertEqual(
        [
            AckReport(port="in", messageId="m1", status="ack"),
            AckReport(port="other", messageId="m2", status="ack"),
        ],
        sink.reports,
    )

  async def test_sinkStatusFlipsBetweenAckAndNack(self) -> None:
    sink = _RecordingSink()
    proxy = self._makeProxy(ackReportSink=sink)

    okResult = await proxy.async_ack(_ackRequest(port="in", messageId="ok-1", errorCode=0))
    failResult = await proxy.async_ack(
        _ackRequest(port="in", messageId="bad-1", errorCode=13)
    )

    self.assertTrue(okResult.ok)
    self.assertTrue(failResult.ok)
    self.assertEqual(["ack", "nack"], [report.status for report in sink.reports])
    self.assertEqual(["ok-1", "bad-1"], [report.messageId for report in sink.reports])

  async def test_sinkIsNotCalledWithoutMessageId(self) -> None:
    # The empty-message_id short circuit predates the sink and must still fire
    # ahead of any transport work.
    sink = _RecordingSink()
    proxy = self._makeProxy(ackReportSink=sink)

    result = await proxy.async_ack(_ackRequest(port="in", messageId=""))

    self.assertTrue(result.ok)
    self.assertEqual([], sink.reports)

  # -- sink failure semantics ------------------------------------------------

  async def test_raisingSinkReturnsFailedResultInsteadOfPropagating(self) -> None:
    sink = _RaisingSink(exc=RuntimeError("sink exploded"))
    proxy = self._makeProxy(ackReportSink=sink)

    result = await proxy.async_ack(_ackRequest(port="in", messageId="m1", errorCode=7))

    self.assertEqual(1, sink.callCount)
    self.assertFalse(result.ok)
    self.assertIn("Failed to report ack/nack over in-process sink", result.message)
    self.assertIn("port=in", result.message)
    self.assertIn("message_id=m1", result.message)
    self.assertIn("RuntimeError: sink exploded", result.message)

  async def test_raisingSinkFailureMessageMatchesUdsFailureShape(self) -> None:
    # The UDS path fails the same way when nothing is listening. Apart from the
    # transport clause the two texts must be identical, or a failure reads
    # differently depending on which transport happened to be wired.
    missingSocket = self._root / "nobody_home.sock"
    udsProxy = self._makeProxy(ackReportUdsPath=str(missingSocket))
    udsResult = await udsProxy.async_ack(_ackRequest(port="in", messageId="m1"))

    sinkProxy = self._makeProxy(ackReportSink=_RaisingSink(exc=RuntimeError("boom")))
    sinkResult = await sinkProxy.async_ack(_ackRequest(port="in", messageId="m1"))

    self.assertFalse(udsResult.ok)
    self.assertFalse(sinkResult.ok)
    udsPrefix = f"Failed to report ack/nack over UDS path={missingSocket} "
    sinkPrefix = "Failed to report ack/nack over in-process sink "
    self.assertTrue(udsResult.message.startswith(udsPrefix), udsResult.message)
    self.assertTrue(sinkResult.message.startswith(sinkPrefix), sinkResult.message)
    udsTail = udsResult.message[len(udsPrefix):]
    sinkTail = sinkResult.message[len(sinkPrefix):]
    self.assertTrue(udsTail.startswith("port=in message_id=m1: "), udsTail)
    self.assertEqual(
        udsTail.split(":", 1)[0],
        sinkTail.split(":", 1)[0],
    )

  async def test_cancelledErrorFromSinkPropagates(self) -> None:
    # `CancelledError` is a `BaseException`; the UDS path's bare
    # `except Exception` lets it through and the sink path must not widen that.
    sink = _RaisingSink(exc=asyncio.CancelledError())
    proxy = self._makeProxy(ackReportSink=sink)

    with self.assertRaises(asyncio.CancelledError):
      await proxy.async_ack(_ackRequest(port="in", messageId="m1"))
    self.assertEqual(1, sink.callCount)

  # -- UDS regression --------------------------------------------------------

  async def test_udsPathStillReportsAckAndNack(self) -> None:
    # The two existing callers pass only `ackReportUdsPath`; this is their
    # regression surface.
    requests = [
        _ackRequest(port="in", messageId="m1"),
        _ackRequest(port="in", messageId="m2", errorCode=13),
    ]
    collected, okFlags = await self._async_collectUdsReports(requests=requests)

    self.assertEqual([True, True], okFlags)
    self.assertEqual(
        [
            {"port": "in", "message_id": "m1", "status": "ack"},
            {"port": "in", "message_id": "m2", "status": "nack"},
        ],
        collected,
    )

  async def test_udsWireEncodingIsExactBytes(self) -> None:
    """Pin the exact bytes the UDS path puts on the socket.

    The in-process sink has no wire at all, so the JSON envelope, its
    separators and its newline framing are the one part of the UDS transport
    that has no counterpart to be compared against. Decoded-report assertions
    cannot see them: a listener doing `json.loads(readline())` against a
    writer that closes after every report accepts pretty-printed JSON and
    accepts a payload with no trailing newline. Framing only starts to matter
    when something batches two reports onto one connection -- at which point
    a missing newline silently concatenates them -- so it is pinned here
    rather than left to be discovered then.
    """
    socketPath = self._root / "wire_encoding.sock"
    if socketPath.exists():
      socketPath.unlink()
    server, _reportQueue, rawLines = await self._async_startUdsListener(socketPath=socketPath)
    try:
      proxy = self._makeProxy(ackReportUdsPath=str(socketPath))
      result = await proxy.async_ack(_ackRequest(port="in", messageId="m1"))
      self.assertTrue(result.ok)
      await asyncio.wait_for(self._async_waitForLines(rawLines=rawLines, count=1), timeout=5.0)
    finally:
      server.close()
      await server.wait_closed()

    self.assertEqual(
        [b'{"port":"in","message":{"message_id":"m1","status":"ack"}}\n'],
        rawLines,
    )

  async def test_udsWireEncodingIsExactBytesForNack(self) -> None:
    socketPath = self._root / "wire_encoding_nack.sock"
    if socketPath.exists():
      socketPath.unlink()
    server, _reportQueue, rawLines = await self._async_startUdsListener(socketPath=socketPath)
    try:
      proxy = self._makeProxy(ackReportUdsPath=str(socketPath))
      result = await proxy.async_ack(
          _ackRequest(port="out", messageId="m2", errorCode=13)
      )
      self.assertTrue(result.ok)
      await asyncio.wait_for(self._async_waitForLines(rawLines=rawLines, count=1), timeout=5.0)
    finally:
      server.close()
      await server.wait_closed()

    self.assertEqual(
        [b'{"port":"out","message":{"message_id":"m2","status":"nack"}}\n'],
        rawLines,
    )

  async def test_cancelledErrorFromUdsConnectPropagates(self) -> None:
    """The UDS path must not absorb a cancellation either.

    `test_cancelledErrorFromSinkPropagates` pins the sink half; this pins the
    half its comment reasons about. Both `except Exception` clauses have to
    stay narrow, or a cancelled operator turns into a reported ack failure.

    `asyncio.open_unix_connection` is swapped for a real async function that
    raises, not a mock: the point is the exception type crossing the proxy's
    except clause, and a real function models the cancellation arriving while
    the connection is being awaited.
    """
    async def _async_cancelledOpenUnixConnection(path):
      del path
      raise asyncio.CancelledError()

    original = asyncio.open_unix_connection
    asyncio.open_unix_connection = _async_cancelledOpenUnixConnection
    self.addCleanup(setattr, asyncio, "open_unix_connection", original)

    proxy = self._makeProxy(ackReportUdsPath=str(self._root / "cancelled.sock"))
    with self.assertRaises(asyncio.CancelledError):
      await proxy.async_ack(_ackRequest(port="in", messageId="m1"))

  # -- equivalence -----------------------------------------------------------

  async def test_udsAndSinkReportsAreEquivalent(self) -> None:
    """The same deliveries must produce the same report content either way."""
    requests = [
        _ackRequest(port="in", messageId="m1"),
        _ackRequest(port="in", messageId="m2", errorCode=13),
        _ackRequest(port="other", messageId="m3"),
    ]

    udsCollected, udsOkFlags = await self._async_collectUdsReports(requests=requests)

    sink = _RecordingSink()
    sinkProxy = self._makeProxy(ackReportSink=sink)
    sinkOkFlags = [(await sinkProxy.async_ack(request)).ok for request in requests]

    sinkCollected = [
        {"port": report.port, "message_id": report.messageId, "status": report.status}
        for report in sink.reports
    ]

    self.assertEqual(udsOkFlags, sinkOkFlags)
    self.assertEqual([True, True, True], sinkOkFlags)
    self.assertEqual(3, len(udsCollected))
    self.assertEqual(udsCollected, sinkCollected)
    # Pin the content too: an equality between two empty or two identically
    # wrong lists would otherwise pass.
    self.assertEqual(
        [
            {"port": "in", "message_id": "m1", "status": "ack"},
            {"port": "in", "message_id": "m2", "status": "nack"},
            {"port": "other", "message_id": "m3", "status": "ack"},
        ],
        sinkCollected,
    )


if __name__ == "__main__":
  logging.basicConfig(level=logging.INFO)
  unittest.main()
