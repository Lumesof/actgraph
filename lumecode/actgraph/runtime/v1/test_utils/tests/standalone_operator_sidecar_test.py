"""What survives of the standalone sidecar suite.

The Docker-supervisor and `_asyncMain` cases that used to make up most of this
file are gone with the code they drove: the packaged
`standalone_operator_sidecar` binary and the second container launcher inside
`standalone_operator_sidecar_runtime`. Container lifecycle is now the local
executor's, and it is covered by
`//lumecode/actgraph/runtime/v1/executor/local:local_executor_docker_integration_test`
and by `standalone_operator_driver_test` against the same failing-capable fake --
not re-asserted here against a second implementation that no longer exists.

What is left is what still has a caller: the file-backed proxy's ingress /
egress / ack round trip, the container *name* the driver renders, and the
`--operator-init-args` expansion.

These import the modules directly rather than going through
`lumesof.actgraph.test`. The facade re-exports the same objects, but importing
it drags in `graph` -> `operator_descriptor`, which does a *top-level*
`import requests` -- and this target has no `pip_install`, so `requests` is not
in its runtime. That is why this file used to open by faking `requests`, `grpc`
and three `opentelemetry` modules into `sys.modules`: seven fakes to satisfy one
facade import that bought nothing, since the facade's own surface is what
`//lumesof:actgraph_sdk_test` is for. Importing directly deletes the whole
problem. `standalone_operator_driver_docker_test` already did it this way.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from google.protobuf.any_pb2 import Any

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.test_utils import standalone_operator_sidecar_runtime
from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
    FileBackedOpNetProxy,
    _decodeDelimitedDeliverRequests,
    _encodeDelimitedMessage,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_test_driver import (
    StandaloneOperatorTestDriver,
)


class StandaloneOperatorSidecarTests(unittest.IsolatedAsyncioTestCase):

  async def _async_startAckReportServer(
      self,
      *,
      socketPath: Path,
  ) -> tuple[asyncio.AbstractServer, "asyncio.Queue[dict[str, str]]"]:
    if socketPath.exists():
      socketPath.unlink()
    ackQueue: asyncio.Queue[dict[str, str]] = asyncio.Queue()

    async def _async_handleConnection(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
      try:
        while True:
          line = await reader.readline()
          if not line:
            return
          payload = json.loads(line.decode("utf-8"))
          message = payload.get("message", {})
          ackQueue.put_nowait({
              "port": str(payload.get("port") or ""),
              "message_id": str(message.get("message_id") or ""),
              "status": str(message.get("status") or ""),
          })
      finally:
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_unix_server(_async_handleConnection, path=str(socketPath))
    return server, ackQueue


  async def test_fileBackedOpNetProxyReadsIngressAndWritesEgress(self) -> None:
    with tempfile.TemporaryDirectory() as tempDir:
      ingressPath = Path(tempDir) / "ingress.bin"
      egressPath = Path(tempDir) / "egress.bin"
      ackSocketPath = Path(tempDir) / "ack_report.sock"
      ackServer, ackQueue = await self._async_startAckReportServer(socketPath=ackSocketPath)

      try:
        m1 = operator_pb2.DeliverRequest(message_id="m1")
        m1.payload.CopyFrom(Any(type_url="type://example"))
        m2 = operator_pb2.DeliverRequest(port="in", message_id="m2")
        m2.payload.CopyFrom(Any(type_url="type://example"))
        ingressPath.write_bytes(
            _encodeDelimitedMessage(m1.SerializeToString())
            + _encodeDelimitedMessage(m2.SerializeToString())
        )

        proxy = FileBackedOpNetProxy(
            ingressFilesByPort={"in": str(ingressPath)},
            egressFilesByPort={"out": str(egressPath)},
            ingressPortOrder=["in"],
            ackReportUdsPath=str(ackSocketPath),
        )

        result1, got1 = await proxy.async_getOpNetMessage()
        result2, got2 = await proxy.async_getOpNetMessage()
        self.assertTrue(result1.ok)
        self.assertTrue(result2.ok)
        self.assertEqual(got1.port, "in")
        self.assertEqual(got1.message_id, "m1")
        self.assertEqual(got2.port, "in")
        self.assertEqual(got2.message_id, "m2")

        publish = operator_pb2.DeliverRequest(port="out", message_id="pub-1")
        publishResult = await proxy.async_putOpNetMessage(publish)
        self.assertTrue(publishResult.ok)

        writtenMessages = _decodeDelimitedDeliverRequests(
            payload=egressPath.read_bytes(),
            filePath=str(egressPath),
            portName="out",
        )
        self.assertEqual(len(writtenMessages), 1)
        self.assertEqual(writtenMessages[0].port, "out")
        self.assertEqual(writtenMessages[0].message_id, "pub-1")

        ackResult = await proxy.async_ack(operator_pb2.AckRequest(port="in", message_id="m1"))
        nack = operator_pb2.AckRequest(port="in", message_id="m2")
        nack.error.code = 13
        nack.error.message = "downstream failure"
        nackResult = await proxy.async_ack(nack)
        self.assertTrue(ackResult.ok)
        self.assertTrue(nackResult.ok)

        firstAck = await asyncio.wait_for(ackQueue.get(), timeout=1.0)
        secondAck = await asyncio.wait_for(ackQueue.get(), timeout=1.0)
        self.assertEqual(firstAck, {"port": "in", "message_id": "m1", "status": "ack"})
        self.assertEqual(secondAck, {"port": "in", "message_id": "m2", "status": "nack"})
      finally:
        ackServer.close()
        await ackServer.wait_closed()


  def test_standaloneOperatorTestDriverSanitizesTheDockerContainerName(self) -> None:
    # Retargeted from `_buildLaunchArgv`, which no longer exists: the driver
    # does not render a sidecar argv any more, because there is no sidecar
    # process to render one for. The claim under test was always about the
    # container's *name* -- the string teardown addresses the container by --
    # so it is asserted directly against the method that produces it.
    driver = StandaloneOperatorTestDriver(
        operatorDockerImage="example/image:latest",
        operatorName="Even Odd Sorter",
        opnetNodeId="node-1",
    )
    driver.addIngressGenerator(
        port=opnet_types_pb2.OpNetPort(
            port_name="input",
            port_type=opnet_types_pb2.OpNetPort.PortType.INGRESS,
            payload_type=opnet_types_pb2.OpNetPayloadType(
                type_url="type://example",
                serialization_format=opnet_types_pb2.OpNetPayloadType.SerializationFormat.PROTO,
            ),
        )
    )

    self.assertEqual(
        driver._buildDockerContainerName(appId="standalone-op-test-abcd1234"),
        "lumesof-even-odd-sorter-standalone-op-test-abcd1234",
    )


class ExpandOperatorInitArgsTests(unittest.TestCase):
  """Unit tests for standalone_operator_sidecar_runtime._expandOperatorInitArgs."""

  def test_emptyStringReturnsEmptyList(self) -> None:
    self.assertEqual(standalone_operator_sidecar_runtime._expandOperatorInitArgs(""), [])

  def test_whitespaceOnlyReturnsEmptyList(self) -> None:
    self.assertEqual(standalone_operator_sidecar_runtime._expandOperatorInitArgs("   "), [])

  def test_singleKeyValuePair(self) -> None:
    self.assertEqual(
        standalone_operator_sidecar_runtime._expandOperatorInitArgs('{"threshold": "5"}'),
        ["--threshold", "5"],
    )

  def test_alreadyPrefixedKeyIsNotDoublePrefixed(self) -> None:
    self.assertEqual(
        standalone_operator_sidecar_runtime._expandOperatorInitArgs('{"--verbose": "true"}'),
        ["--verbose", "true"],
    )

  def test_multipleKeysProduceFlatList(self) -> None:
    self.assertEqual(
        standalone_operator_sidecar_runtime._expandOperatorInitArgs('{"a": "1", "b": "2"}'),
        ["--a", "1", "--b", "2"],
    )

  def test_emptyJsonObjectReturnsEmptyList(self) -> None:
    self.assertEqual(standalone_operator_sidecar_runtime._expandOperatorInitArgs("{}"), [])

  def test_malformedJsonRaisesRuntimeError(self) -> None:
    with self.assertRaises(RuntimeError):
      standalone_operator_sidecar_runtime._expandOperatorInitArgs("{not valid json")

  def test_jsonArrayRaisesRuntimeError(self) -> None:
    with self.assertRaises(RuntimeError):
      standalone_operator_sidecar_runtime._expandOperatorInitArgs('["a", "b"]')

  def test_jsonStringRaisesRuntimeError(self) -> None:
    with self.assertRaises(RuntimeError):
      standalone_operator_sidecar_runtime._expandOperatorInitArgs('"just a string"')


if __name__ == "__main__":
  unittest.main()
