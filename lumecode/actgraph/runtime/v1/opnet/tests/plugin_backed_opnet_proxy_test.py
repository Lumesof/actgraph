import asyncio
import contextlib
import time
import unittest
from typing import Optional, Tuple

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_plugin_interface import OpNetNodePlugin
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import OpNetMessage, Result
from lumecode.actgraph.runtime.v1.opnet.plugin_backed_opnet_proxy import PluginBackedOpNetProxy


class _FakeNodePlugin(OpNetNodePlugin):
    def __init__(self) -> None:
        self.addProducerCalls: list[tuple[str, str]] = []
        self.addConsumerCalls: list[tuple[str, str, int]] = []
        self.putCalls: list[tuple[str, OpNetMessage]] = []
        self.putByHandleCalls: list[tuple[str, OpNetMessage]] = []
        self.ackCalls: list[tuple[str, str]] = []
        self.ackByHandleCalls: list[tuple[str, str]] = []
        self.nackCalls: list[tuple[str, str]] = []
        self.nackByHandleCalls: list[tuple[str, str]] = []
        self.nackAllCalls: list[str] = []
        self.nackAllByHandleCalls: list[str] = []
        self.getCalls: list[str] = []
        self.getByHandleCalls: list[str] = []

        self._producerResults: dict[str, Result] = {}
        self._consumerResults: dict[str, Result] = {}
        self._ackResults: dict[str, Result] = {}
        self._nackResults: dict[tuple[str, str], Result] = {}
        self._nackAllResults: dict[str, Result] = {}
        self._putResult = Result(ok=True)
        self._getQueues: dict[str, asyncio.Queue[tuple[Result, Optional[str], Optional[OpNetMessage]]]] = {}
        self._getGates: dict[str, asyncio.Event] = {}

    def getSubstrate(self) -> str:
        return "fake"

    async def async_addProducer(self, *, link_ref: str, port_name: str) -> Tuple[Result, str]:
        self.addProducerCalls.append((link_ref, port_name))
        result = self._producerResults.get(port_name, Result(ok=True))
        return result, f"producer://{port_name}"

    async def async_addConsumer(
        self,
        *,
        link_ref: str,
        port_name: str,
        max_concurrency: int,
    ) -> Tuple[Result, str]:
        self.addConsumerCalls.append((link_ref, port_name, max_concurrency))
        result = self._consumerResults.get(port_name, Result(ok=True))
        return result, f"consumer://{port_name}"

    async def async_putOpNetMessage(self, *, port_name: str, opnet_message: OpNetMessage) -> Result:
        cloned = OpNetMessage()
        cloned.CopyFrom(opnet_message)
        self.putCalls.append((port_name, cloned))
        return self._putResult

    async def async_putOpNetMessageByProducerHandle(
        self, *, producer_handle: str, opnet_message: OpNetMessage
    ) -> Result:
        cloned = OpNetMessage()
        cloned.CopyFrom(opnet_message)
        self.putByHandleCalls.append((producer_handle, cloned))
        port_name = producer_handle.removeprefix("producer://")
        return await self.async_putOpNetMessage(port_name=port_name, opnet_message=opnet_message)

    async def async_getOpNetMessage(
        self,
        *,
        port_name: str,
    ) -> tuple[Result, Optional[str], Optional[OpNetMessage]]:
        self.getCalls.append(port_name)
        queue = self._getQueues.setdefault(port_name, asyncio.Queue())
        result, messageId, opnetMessage = await queue.get()
        gate = self._getGates.get(port_name)
        if gate is not None:
            await gate.wait()
        if opnetMessage is None:
            return result, messageId, None
        cloned = OpNetMessage()
        cloned.CopyFrom(opnetMessage)
        return result, messageId, cloned

    async def async_getOpNetMessageByConsumerHandle(
        self, *, consumer_handle: str
    ) -> tuple[Result, Optional[str], Optional[OpNetMessage]]:
        self.getByHandleCalls.append(consumer_handle)
        port_name = consumer_handle.removeprefix("consumer://")
        return await self.async_getOpNetMessage(port_name=port_name)

    async def async_ack(self, *, port_name: str, message_id: str) -> Result:
        self.ackCalls.append((port_name, message_id))
        return self._ackResults.get(port_name, Result(ok=True))

    async def async_ackByConsumerHandle(self, *, consumer_handle: str, message_id: str) -> Result:
        self.ackByHandleCalls.append((consumer_handle, message_id))
        port_name = consumer_handle.removeprefix("consumer://")
        return await self.async_ack(port_name=port_name, message_id=message_id)

    async def async_nack(self, *, port_name: str, message_id: str) -> Result:
        self.nackCalls.append((port_name, message_id))
        return self._nackResults.get((port_name, message_id), Result(ok=True))

    async def async_nackByConsumerHandle(self, *, consumer_handle: str, message_id: str) -> Result:
        self.nackByHandleCalls.append((consumer_handle, message_id))
        port_name = consumer_handle.removeprefix("consumer://")
        return await self.async_nack(port_name=port_name, message_id=message_id)

    async def async_nackAll(self, *, port_name: str) -> Result:
        self.nackAllCalls.append(port_name)
        return self._nackAllResults.get(port_name, Result(ok=True))

    async def async_nackAllByConsumerHandle(self, *, consumer_handle: str) -> Result:
        self.nackAllByHandleCalls.append(consumer_handle)
        port_name = consumer_handle.removeprefix("consumer://")
        return await self.async_nackAll(port_name=port_name)

    def setProducerResult(self, *, port_name: str, result: Result) -> None:
        self._producerResults[port_name] = result

    def setConsumerResult(self, *, port_name: str, result: Result) -> None:
        self._consumerResults[port_name] = result

    def setAckResult(self, *, port_name: str, result: Result) -> None:
        self._ackResults[port_name] = result

    def setNackAllResult(self, *, port_name: str, result: Result) -> None:
        self._nackAllResults[port_name] = result

    def setPutResult(self, *, result: Result) -> None:
        self._putResult = result

    def queueGetResponse(
        self,
        *,
        port_name: str,
        result: Result,
        message_id: Optional[str],
        opnet_message: Optional[OpNetMessage],
    ) -> None:
        queue = self._getQueues.setdefault(port_name, asyncio.Queue())
        queue.put_nowait((result, message_id, opnet_message))

    def setGetGate(self, *, port_name: str, gate: asyncio.Event) -> None:
        self._getGates[port_name] = gate


def _buildOpNetMessage(
    *,
    payload: bytes,
    type_url: str = "type://example",
    trace_id: str = "",
) -> OpNetMessage:
    message = OpNetMessage()
    if trace_id:
        message.message_context.trace_id = trace_id
    message.payload_type.serialization_format = opnet_types_pb2.OpNetPayloadType.PROTO
    message.payload_type.type_url = type_url
    message.payload = payload
    return message


class PluginBackedOpNetProxyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._proxies: list[PluginBackedOpNetProxy] = []

    async def asyncTearDown(self) -> None:
        for idx, proxy in enumerate(self._proxies):
            with contextlib.suppress(Exception):
                await self._async_setupFromConfig(
                    proxy=proxy,
                    config={
                        "links": {f"link://teardown-{idx}": [f"teardown_out_{idx}"]},
                        "port_roles": {f"teardown_out_{idx}": "producer"},
                    },
                )

    def _createProxy(self, plugin: _FakeNodePlugin, **kwargs) -> PluginBackedOpNetProxy:
        proxy = PluginBackedOpNetProxy(node_plugin=plugin, **kwargs)
        self._proxies.append(proxy)
        return proxy

    @staticmethod
    def _toPortType(roleValue: object) -> int:
        if isinstance(roleValue, int) and roleValue in (
            opnet_types_pb2.OpNetPort.PortType.INGRESS,
            opnet_types_pb2.OpNetPort.PortType.EGRESS,
            opnet_types_pb2.OpNetPort.PortType.INGRESS_BRIDGE,
            opnet_types_pb2.OpNetPort.PortType.EGRESS_BRIDGE,
        ):
            return roleValue
        if isinstance(roleValue, str):
            key = roleValue.strip().upper()
            if key in ("INGRESS", "CONSUMER"):
                return opnet_types_pb2.OpNetPort.PortType.INGRESS
            if key in ("EGRESS", "PRODUCER"):
                return opnet_types_pb2.OpNetPort.PortType.EGRESS
            if key in ("INGRESS_BRIDGE", "CONSUMER_BRIDGE"):
                return opnet_types_pb2.OpNetPort.PortType.INGRESS_BRIDGE
            if key in ("EGRESS_BRIDGE", "PRODUCER_BRIDGE"):
                return opnet_types_pb2.OpNetPort.PortType.EGRESS_BRIDGE
        raise ValueError(f"unsupported role value: {roleValue!r}")

    async def _async_setupFromConfig(self, *, proxy: PluginBackedOpNetProxy, config: dict) -> Result:
        links = config.get("links", {})
        portRoles = config.get("port_roles", {})
        connections: list[opnet_types_pb2.OpNetConnection] = []
        for linkRef, portNames in links.items():
            for portName in portNames:
                portType = self._toPortType(portRoles.get(portName))
                connections.append(
                    opnet_types_pb2.OpNetConnection(
                        port_name=portName,
                        link_ref=linkRef,
                        port_type=portType,
                    )
                )
        return await proxy.async_setup(connections=connections)

    async def _async_waitFor(self, predicate, timeoutS: float = 1.0) -> None:
        deadline = time.monotonic() + timeoutS
        while True:
            if predicate():
                return
            if time.monotonic() >= deadline:
                raise TimeoutError("condition not met before timeout")
            await asyncio.sleep(0.01)

    async def test_setupAllowsProducerOnlyConfig(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        result = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://output": ["out"],
                },
                "port_roles": {
                    "out": "producer",
                },
            }
        )

        self.assertTrue(result.ok)
        self.assertEqual(plugin.addProducerCalls, [("link://output", "out")])
        self.assertEqual(plugin.addConsumerCalls, [])

    async def test_setupAcceptsIngressEgressPortRoles(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        result = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://output": ["out"],
                    "link://input": ["in"],
                },
                "port_roles": {
                    "out": opnet_types_pb2.OpNetPort.PortType.EGRESS,
                    "in": "INGRESS",
                },
            }
        )

        self.assertTrue(result.ok)
        self.assertEqual(plugin.addProducerCalls, [("link://output", "out")])
        self.assertEqual(plugin.addConsumerCalls, [("link://input", "in", 1)])

    async def test_setupAcceptsBridgePortRoles(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        result = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://bridge-out": ["bridge_out"],
                    "link://bridge-in": ["bridge_in"],
                },
                "port_roles": {
                    "bridge_out": opnet_types_pb2.OpNetPort.PortType.EGRESS_BRIDGE,
                    "bridge_in": "INGRESS_BRIDGE",
                },
            },
        )

        self.assertTrue(result.ok)
        self.assertEqual(plugin.addProducerCalls, [("link://bridge-out", "bridge_out")])
        self.assertEqual(plugin.addConsumerCalls, [("link://bridge-in", "bridge_in", 1)])

    async def test_setupRejectsMultipleConsumerPortsPerLink(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        result = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://shared": ["in_a", "in_b"],
                },
                "port_roles": {
                    "in_a": "consumer",
                    "in_b": "consumer",
                },
            }
        )

        self.assertFalse(result.ok)
        self.assertIn("multiple consumer ports", result.message)

    async def test_getReturnsFailureWhenNoConsumerPorts(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://output": ["out"],
                },
                "port_roles": {
                    "out": "producer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        getResult, _ = await proxy.async_getOpNetMessage()
        self.assertFalse(getResult.ok)
        self.assertEqual(getResult.message, "no consumer ports configured")

    async def test_getDequeuesFromFifoBuffer(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input": ["in"],
                },
                "port_roles": {
                    "in": "consumer",
                },
                "consumer_worker_backoff_s": 0.01,
            }
        )
        self.assertTrue(setupResult.ok)

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="message-1",
            opnet_message=_buildOpNetMessage(payload=b"first"),
        )
        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="message-2",
            opnet_message=_buildOpNetMessage(payload=b"second"),
        )

        result1, delivery1 = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.0)
        result2, delivery2 = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.0)

        self.assertTrue(result1.ok)
        self.assertTrue(result2.ok)
        self.assertEqual(delivery1.message_id, "message-1")
        self.assertEqual(delivery2.message_id, "message-2")
        self.assertEqual(delivery1.payload.value, b"first")
        self.assertEqual(delivery2.payload.value, b"second")

    async def test_workerDropsAndNacksWhenQueueFillsAfterFetch(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(
            plugin,
            max_buffered_messages=1,
            consumer_worker_backoff_s=0.01,
        )

        gate = asyncio.Event()
        plugin.setGetGate(port_name="in_a", gate=gate)
        plugin.setGetGate(port_name="in_b", gate=gate)

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://a": ["in_a"],
                    "link://b": ["in_b"],
                },
                "port_roles": {
                    "in_a": "consumer",
                    "in_b": "consumer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        plugin.queueGetResponse(
            port_name="in_a",
            result=Result(ok=True),
            message_id="a-1",
            opnet_message=_buildOpNetMessage(payload=b"a"),
        )
        plugin.queueGetResponse(
            port_name="in_b",
            result=Result(ok=True),
            message_id="b-1",
            opnet_message=_buildOpNetMessage(payload=b"b"),
        )

        await self._async_waitFor(
            lambda: "in_a" in plugin.getCalls and "in_b" in plugin.getCalls,
            timeoutS=1.0,
        )
        gate.set()

        await self._async_waitFor(lambda: len(plugin.nackCalls) >= 1, timeoutS=1.0)
        result, _ = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.0)

        self.assertTrue(result.ok)
        self.assertGreaterEqual(len(plugin.nackCalls), 1)
        nackMessageIds = {messageId for _, messageId in plugin.nackCalls}
        self.assertTrue("a-1" in nackMessageIds or "b-1" in nackMessageIds)

    async def test_getBlocksUntilWorkerEnqueues(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input": ["in"],
                },
                "port_roles": {
                    "in": "consumer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        task = asyncio.create_task(proxy.async_getOpNetMessage())
        await asyncio.sleep(0.05)
        self.assertFalse(task.done())

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="message-1",
            opnet_message=_buildOpNetMessage(payload=b"payload"),
        )

        result, delivery = await asyncio.wait_for(task, timeout=1.0)
        self.assertTrue(result.ok)
        self.assertEqual(delivery.message_id, "message-1")

    async def test_asyncHasWorkTrueWhenBufferedQueueHasDelivery(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin, consumer_worker_backoff_s=0.01)

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input": ["in"],
                },
                "port_roles": {
                    "in": "consumer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="message-1",
            opnet_message=_buildOpNetMessage(payload=b"payload"),
        )
        await self._async_waitFor(lambda: len(proxy._bufferedDeliveries) >= 1, timeoutS=1.0)

        self.assertTrue(await proxy.async_hasWork())

    async def test_asyncHasWorkTracksTimeoutSignal(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(
            plugin,
            consumer_worker_backoff_s=0.01,
            consumer_get_timeout_s=0.1,
        )

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input": ["in"],
                },
                "port_roles": {
                    "in": "consumer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="message-1",
            opnet_message=_buildOpNetMessage(payload=b"payload"),
        )
        await self._async_waitFor(lambda: proxy._hasWorkByPort.get("in") is True, timeoutS=1.0)
        result, _ = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.0)
        self.assertTrue(result.ok)
        self.assertTrue(await proxy.async_hasWork())

        await self._async_waitFor(
            lambda: proxy._hasWorkByPort.get("in") is False and len(proxy._bufferedDeliveries) == 0,
            timeoutS=1.0,
        )
        self.assertFalse(await proxy.async_hasWork())

    async def test_workerRetriesWithBackoffOnFetchFailure(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin, consumer_worker_backoff_s=0.01)

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input": ["in"],
                },
                "port_roles": {
                    "in": "consumer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=False, message="transient failure"),
            message_id=None,
            opnet_message=None,
        )
        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="message-2",
            opnet_message=_buildOpNetMessage(payload=b"ok"),
        )

        result, delivery = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.5)
        self.assertTrue(result.ok)
        self.assertEqual(delivery.message_id, "message-2")

    async def test_resetNacksQueuedMessagesAndNackAllThenRestartsWorkers(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input": ["in"],
                },
                "port_roles": {
                    "in": "consumer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="queued-1",
            opnet_message=_buildOpNetMessage(payload=b"before-reset"),
        )

        await self._async_waitFor(lambda: len(proxy._bufferedDeliveries) >= 1, timeoutS=1.0)

        resetResult = await proxy.async_reset("stream-1")
        self.assertTrue(resetResult.ok)
        self.assertIn(("consumer://in", "queued-1"), plugin.nackByHandleCalls)
        self.assertIn("consumer://in", plugin.nackAllByHandleCalls)
        self.assertIn(("in", "queued-1"), plugin.nackCalls)
        self.assertIn("in", plugin.nackAllCalls)

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="after-reset",
            opnet_message=_buildOpNetMessage(payload=b"after"),
        )
        result, delivery = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.0)
        self.assertTrue(result.ok)
        self.assertEqual(delivery.message_id, "after-reset")

    async def test_reconfigureStopsOldWorkersClearsQueueAndStartsNewWorkers(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        setupAResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input-a": ["in_a"],
                },
                "port_roles": {
                    "in_a": "consumer",
                },
            }
        )
        self.assertTrue(setupAResult.ok)

        plugin.queueGetResponse(
            port_name="in_a",
            result=Result(ok=True),
            message_id="old-1",
            opnet_message=_buildOpNetMessage(payload=b"old"),
        )
        await self._async_waitFor(lambda: len(proxy._bufferedDeliveries) >= 1, timeoutS=1.0)

        setupBResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://input-b": ["in_b"],
                },
                "port_roles": {
                    "in_b": "consumer",
                },
            }
        )
        self.assertTrue(setupBResult.ok)
        self.assertIn(("in_a", "old-1"), plugin.nackCalls)

        plugin.queueGetResponse(
            port_name="in_b",
            result=Result(ok=True),
            message_id="new-1",
            opnet_message=_buildOpNetMessage(payload=b"new"),
        )

        result, delivery = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.0)
        self.assertTrue(result.ok)
        self.assertEqual(delivery.port, "in_b")
        self.assertEqual(delivery.message_id, "new-1")

    async def test_putMapsAnyValueToOpNetMessage(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)
        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://output": ["out"],
                },
                "port_roles": {
                    "out": "producer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        deliver = operator_pb2.DeliverRequest(port="out", message_id="msg-1")
        deliver.payload.type_url = "type://payload"
        deliver.payload.value = b"payload-bytes"

        putResult = await proxy.async_putOpNetMessage(deliver)

        self.assertTrue(putResult.ok)
        self.assertEqual([handle for (handle, _) in plugin.putByHandleCalls], ["producer://out"])
        self.assertEqual(len(plugin.putCalls), 1)
        portName, opnetMessage = plugin.putCalls[0]
        self.assertEqual(portName, "out")
        self.assertEqual(opnetMessage.payload_type.type_url, "type://payload")
        self.assertEqual(opnetMessage.payload, b"payload-bytes")
        self.assertEqual(
            opnetMessage.payload_type.serialization_format,
            opnet_types_pb2.OpNetPayloadType.PROTO,
        )

    async def test_putAndGetPreserveMessageContext(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)
        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://output": ["out"],
                    "link://input": ["in"],
                },
                "port_roles": {
                    "out": "producer",
                    "in": "consumer",
                },
            },
        )
        self.assertTrue(setupResult.ok)

        deliver = operator_pb2.DeliverRequest(port="out", message_id="ctx-1")
        deliver.payload.type_url = "type://payload"
        deliver.payload.value = b"payload"
        deliver.message_context.trace_id = "trace-publish"
        deliver.message_context.bridge_link_refs.extend(["link://a", "link://b"])

        putResult = await proxy.async_putOpNetMessage(deliver)
        self.assertTrue(putResult.ok)
        self.assertEqual(plugin.putCalls[0][1].message_context.trace_id, "trace-publish")
        self.assertEqual(
            list(plugin.putCalls[0][1].message_context.bridge_link_refs),
            ["link://a", "link://b"],
        )

        plugin.queueGetResponse(
            port_name="in",
            result=Result(ok=True),
            message_id="delivery-token-1",
            opnet_message=_buildOpNetMessage(
                payload=b"response",
                type_url="type://resp",
                trace_id="trace-delivery",
            ),
        )
        getResult, received = await asyncio.wait_for(proxy.async_getOpNetMessage(), timeout=1.0)
        self.assertTrue(getResult.ok)
        self.assertIn("consumer://in", plugin.getByHandleCalls)
        self.assertEqual(received.message_id, "delivery-token-1")
        self.assertEqual(received.message_context.trace_id, "trace-delivery")

    async def test_putBroadcastsAcrossBridgeLinksForEgressBridgePort(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)
        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://bridge-default": ["bridge_out"],
                },
                "port_roles": {
                    "bridge_out": "EGRESS_BRIDGE",
                },
            },
        )
        self.assertTrue(setupResult.ok)

        deliver = operator_pb2.DeliverRequest(port="bridge_out")
        deliver.payload.type_url = "type://payload"
        deliver.payload.value = b"payload"
        deliver.message_context.trace_id = "trace-bridge"
        deliver.message_context.bridge_link_refs.extend(["link://a", "link://b", "link://a"])

        putResult = await proxy.async_putOpNetMessage(deliver)
        self.assertTrue(putResult.ok)

        # One initial bind from setup + two dynamic bridge binds.
        self.assertEqual(len(plugin.addProducerCalls), 3)
        self.assertEqual(plugin.addProducerCalls[0], ("link://bridge-default", "bridge_out"))
        dynamicLinks = {link_ref for (link_ref, _) in plugin.addProducerCalls[1:]}
        self.assertEqual(dynamicLinks, {"link://a", "link://b"})
        self.assertEqual(len(plugin.putByHandleCalls), 2)
        self.assertEqual(len(plugin.putCalls), 2)
        self.assertEqual({port_name for (port_name, _) in plugin.putCalls}, {call[1] for call in plugin.addProducerCalls[1:]})
        self.assertEqual({message.message_context.trace_id for (_, message) in plugin.putCalls}, {"trace-bridge"})

    async def test_putRejectsBridgeEgressWhenBridgeLinksMissing(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)
        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://bridge-default": ["bridge_out"],
                },
                "port_roles": {
                    "bridge_out": "EGRESS_BRIDGE",
                },
            },
        )
        self.assertTrue(setupResult.ok)

        deliver = operator_pb2.DeliverRequest(port="bridge_out")
        deliver.payload.type_url = "type://payload"
        deliver.payload.value = b"payload"
        putResult = await proxy.async_putOpNetMessage(deliver)

        self.assertFalse(putResult.ok)
        self.assertIn("requires message_context.bridge_link_refs", putResult.message)
        self.assertEqual(len(plugin.putCalls), 0)

    async def test_ackUsesConsumerPortAndMessageId(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)
        setupResult = await self._async_setupFromConfig(
            proxy=proxy,
            config={
                "links": {
                    "link://output": ["out"],
                    "link://input": ["in"],
                },
                "port_roles": {
                    "out": "producer",
                    "in": "consumer",
                },
            }
        )
        self.assertTrue(setupResult.ok)

        ackResult = await proxy.async_ack(
            operator_pb2.AckRequest(
                port="in",
                message_id="ack-1",
            )
        )
        self.assertTrue(ackResult.ok)
        self.assertEqual(plugin.ackByHandleCalls, [("consumer://in", "ack-1")])
        self.assertEqual(plugin.ackCalls, [("in", "ack-1")])

        invalidRoleResult = await proxy.async_ack(
            operator_pb2.AckRequest(
                port="out",
                message_id="ack-2",
            )
        )
        self.assertFalse(invalidRoleResult.ok)
        self.assertIn("not configured as a consumer", invalidRoleResult.message)

    async def test_operationsFailBeforeSetup(self) -> None:
        plugin = _FakeNodePlugin()
        proxy = self._createProxy(plugin)

        putResult = await proxy.async_putOpNetMessage(operator_pb2.DeliverRequest(port="out"))
        getResult, _ = await proxy.async_getOpNetMessage()
        ackResult = await proxy.async_ack(operator_pb2.AckRequest(port="in", message_id="m"))
        resetResult = await proxy.async_reset("stream-1")

        self.assertFalse(putResult.ok)
        self.assertFalse(getResult.ok)
        self.assertFalse(ackResult.ok)
        self.assertTrue(resetResult.ok)
        self.assertEqual(resetResult.message, "opnet proxy is not configured")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
