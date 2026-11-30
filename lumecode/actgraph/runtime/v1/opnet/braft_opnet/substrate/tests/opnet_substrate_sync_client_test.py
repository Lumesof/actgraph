import asyncio
import contextlib
import gc
from google.protobuf import any_pb2
from google.protobuf.message import DecodeError
import logging
import os
import re
import tempfile
import time
import unittest
import uuid
from unittest import mock

from grpclib import GRPCError
from grpclib.const import Status
from grpclib.server import Server

from lumecode.base.python.net.target_parser import NetTarget

from lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client import ConfigKeyNotFoundError
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
    multi_queue_result_pb2,
    queue_common_pb2,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    _AmbiguousTransportError,
    _async_readReconnectAttemptDeadlineMs,
    _DataPlaneStreamSession,
    _RETURN_CONSUMER_ACTIVITY,
    _StreamOpenLatencyRecorder,
    _tagTimeoutPhase,
    _decodeKeyedReply,
    _encodeKeyedReply,
    _keyedRootId,
    callQueueId,
    KEYED_REPLY_TOO_LARGE_MARKER,
    KeyedCallQuotaExceededError,
    KeyedCallStillRunningError,
    KeyedCallWindowClosedError,
    KeyedReplyTooLargeError,
    RetryableTransportError,
    SyncReply,
    secretFingerprint,
    _PendingCall,
    _RetryableSessionRecycleError,
    _RetryableTransportError,
    OpNetSubstrateSyncClient,
    OutcomeUnknownError,
    SubstrateSyncClientConfig,
)


_FAKE_FLOW_SERVER_JOB_ID = "5d0c6a1e-2b3f-4c4d-9e5f-6a7b8c9d0e1f"
# The job's OpNet controller id: the substrate job id keyed calls use. Distinct
# from the Flow job id so a factory that takes the wrong one fails.
_FAKE_FLOW_SERVER_CONTROLLER_ID = "0a9b8c7d-6e5f-4a3b-9c2d-1e0f9a8b7c6d"

#: A mutation-fence refusal as the substrate sends it (`kMutationFencedMessage`,
#: substrate state machine `mutation_fence_message.h`).
_MUTATION_FENCED_MESSAGE = "MUTATION_FENCED: fenced, retry after resume"


class _FakeFlowServerClient:
    def __init__(self, *, target: str, caCertPath: str = "") -> None:
        self.target = target
        self.caCertPath = caCertPath

    async def async_getJobIngressLinkRefByAppId(self, request):  # type: ignore[no-untyped-def]
        del request
        return flow_server_pb2.GetJobIngressLinkRefByAppIdResponse(
            job_id=_FAKE_FLOW_SERVER_JOB_ID,
            controller_id=_FAKE_FLOW_SERVER_CONTROLLER_ID,
            producer_handle="producer-1",
            return_consumer_handle="consumer-1",
            return_queue_link_ref="job-1/gatherer-1/sync",
        )


class _FakeConfigService:
    """Answers config reads with the real readers' keyword-only call shape.

    A key it does not hold raises `ConfigKeyNotFoundError`, as the real reader
    does for a key the cluster does not export. Every read is recorded.
    """

    def __init__(self, *, target: str, values: dict[str, object]) -> None:
        self._target = target
        self._values = values
        self.reads: list[tuple[str, str]] = []

    def _read(self, *, configServiceTarget: str, key: str, caCertPath: str) -> object:
        if configServiceTarget != self._target:
            raise AssertionError(f"config read from {configServiceTarget}, not {self._target}")
        self.reads.append((key, caCertPath))
        if key not in self._values:
            raise ConfigKeyNotFoundError(f"Unknown config key: {key}")
        return self._values[key]

    async def async_getRequiredStringConfigValue(
        self, *, configServiceTarget: str, key: str, caCertPath: str = ""
    ) -> str:
        value = self._read(configServiceTarget=configServiceTarget, key=key, caCertPath=caCertPath)
        assert isinstance(value, str)
        return value

    async def async_getRequiredStringListConfigValue(
        self, *, configServiceTarget: str, key: str, caCertPath: str = ""
    ) -> list[str]:
        value = self._read(configServiceTarget=configServiceTarget, key=key, caCertPath=caCertPath)
        assert isinstance(value, list)
        return value


class OpNetSubstrateSyncClientTest(unittest.IsolatedAsyncioTestCase):
    def test_canonicalizeTargetPreservesTlsScheme(self) -> None:
        canonicalTarget = OpNetSubstrateSyncClient._canonicalizeTarget(
            target="tls://127.0.0.1:30062",
        )

        self.assertEqual(canonicalTarget, "tls://127.0.0.1:30062")

    def test_configRequiresReturnQueueLinkRef(self) -> None:
        with self.assertRaises(ValueError):
            OpNetSubstrateSyncClient(
                config=SubstrateSyncClientConfig(
                    nodeTarget="tcp://127.0.0.1:30062",
                    producerHandle="producer-1",
                    returnConsumerHandle="consumer-1",
                    returnQueueLinkRef="",
                )
            )

    async def test_asyncFromFlowServerAndConfigServiceFailsWhenReturnQueueMissing(self) -> None:
        class _MissingReturnQueueFlowServerClient(_FakeFlowServerClient):
            async def async_getJobIngressLinkRefByAppId(self, request):  # type: ignore[no-untyped-def]
                del request
                return flow_server_pb2.GetJobIngressLinkRefByAppIdResponse(
                    producer_handle="producer-1",
                    return_consumer_handle="consumer-1",
                    return_queue_link_ref="",
                )

        with (
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.FlowServerClient",
                _MissingReturnQueueFlowServerClient,
            ),
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.async_getRequiredStringConfigValue",
                new=mock.AsyncMock(return_value="tcp://127.0.0.1:30062"),
            ),
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.async_getRequiredStringListConfigValue",
                new=mock.AsyncMock(return_value=["tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"]),
            ),
        ):
            with self.assertRaises(RuntimeError):
                await OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService(
                    appId="app-1",
                    flowServerTarget="tcp://127.0.0.1:30070",
                    configServiceTarget="tcp://127.0.0.1:30074",
                )

    async def test_asyncFromFlowServerAndNodeTargetUsesProvidedNodeTarget(self) -> None:
        with mock.patch(
            "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.FlowServerClient",
            _FakeFlowServerClient,
        ):
            client = await OpNetSubstrateSyncClient.async_fromFlowServerAndNodeTarget(
                appId="app-1",
                flowServerTarget="tcp://127.0.0.1:30070",
                nodeTarget="tcp://127.0.0.1:30062",
            )
        self.assertEqual(client._config.nodeTarget, "tcp://127.0.0.1:30062")
        self.assertEqual(client._config.nodeTargets, ("tcp://127.0.0.1:30062",))
        self.assertEqual(client._config.producerHandle, "producer-1")
        self.assertEqual(client._config.returnConsumerHandle, "consumer-1")
        self.assertEqual(client._config.returnQueueLinkRef, "job-1/gatherer-1/sync")
        # Keyed calls name the job's ingress namespace from the controller id,
        # the substrate's job id, not Flow Server's job id.
        self.assertEqual(client._config.substrateJobId, _FAKE_FLOW_SERVER_CONTROLLER_ID)
        await client.async_close()

    async def test_fromNodeTargetForDataPlanePassesConfiguredCaBundleToChannel(self) -> None:
        client = OpNetSubstrateSyncClient.fromNodeTargetForDataPlane(
            nodeTarget="tls://127.0.0.1:30062",
            caCertPath="/tmp/test-ca.pem",
        )
        sentMessages: list[opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest] = []

        class _FakeStream:
            def __init__(self) -> None:
                self._responses = [
                    opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        request_id="sync-hello-test",
                        hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloResponse(),
                    ),
                    opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        request_id="req-1",
                        result=opnet_substrate_pb2.OpNetSubstrateResult(
                            code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                        ),
                    ),
                ]

            async def send_message(self, message):  # type: ignore[no-untyped-def]
                sentMessages.append(message)

            async def recv_message(self):  # type: ignore[no-untyped-def]
                return self._responses.pop(0)

            async def end(self) -> None:
                return None

        class _FakeStreamContext:
            def __init__(self) -> None:
                self._stream = _FakeStream()

            async def __aenter__(self):  # type: ignore[no-untyped-def]
                return self._stream

            async def __aexit__(self, exc_type, exc, tb):  # type: ignore[no-untyped-def]
                del exc_type, exc, tb
                return False

        class _FakeDataPlaneStream:
            def open(self):  # type: ignore[no-untyped-def]
                return _FakeStreamContext()

        class _FakeNodeStub:
            def __init__(self, _channel) -> None:
                self.DataPlaneStream = _FakeDataPlaneStream()

        fakeChannel = mock.Mock()
        with (
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client._channelFromTarget",
                return_value=fakeChannel,
            ) as channelFromTarget,
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.opnet_substrate_grpc.OpNetSubstrateNodeServiceStub",
                _FakeNodeStub,
            ),
        ):
            response = await client._async_dataPlaneCallOnce(
                target="tls://127.0.0.1:30062",
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="req-1",
                    ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                        connection_id="consumer-1",
                        message_id="message-1",
                    ),
                ),
                rpcTimeoutMs=1_000,
            )

        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertGreaterEqual(len(sentMessages), 1)
        channelFromTarget.assert_called_once_with(
            "tls://127.0.0.1:30062",
            caCertPath="/tmp/test-ca.pem",
        )
        await client.async_close()

    async def _async_clientFromConfigService(self, configService: _FakeConfigService) -> OpNetSubstrateSyncClient:
        module = "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client"
        with (
            mock.patch(f"{module}.FlowServerClient", _FakeFlowServerClient),
            mock.patch(
                f"{module}.async_getRequiredStringConfigValue", configService.async_getRequiredStringConfigValue
            ),
            mock.patch(
                f"{module}.async_getRequiredStringListConfigValue",
                configService.async_getRequiredStringListConfigValue,
            ),
        ):
            return await OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService(
                appId="app-1",
                flowServerTarget="tcp://127.0.0.1:30070",
                configServiceTarget="tcp://127.0.0.1:30074",
            )

    async def test_asyncFromFlowServerAndConfigServiceUsesExportedDataPlaneTargets(self) -> None:
        configService = _FakeConfigService(
            target="tcp://127.0.0.1:30074",
            values={
                "opnet.substrate.data_plane_target": "tcp://127.0.0.1:30062",
                "opnet.substrate.data_plane_targets": ["tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"],
                "opnet.substrate.delivery_lease_ms": "12000",
                "opnet.substrate.reconnect_attempt_deadline_ms": "500",
            },
        )
        client = await self._async_clientFromConfigService(configService)
        self.assertEqual(client._config.nodeTargets, ("tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"))
        self.assertEqual(client._candidateTargets, ("tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"))
        self.assertEqual(client._config.substrateJobId, _FAKE_FLOW_SERVER_CONTROLLER_ID)
        # The cluster's exported lease, which the gather worker renews held replies within.
        self.assertEqual(client._config.deliveryLeaseMs, 12000)
        self.assertIn(("opnet.substrate.delivery_lease_ms", ""), configService.reads)
        # The shape's 500 ms reconnect attempt deadline, raised to the sync
        # client's 1000 ms floor: the shape's value was measured on C++ opens.
        self.assertEqual(client._config.reconnectAttemptDeadlineMs, 1000)
        await client.async_close()

    async def test_aClusterThatExportsNoLeaseGetsTheSubstrateDefault(self) -> None:
        # A cluster rendered before the lease was exported: the key is unknown, and the client
        # renews within the substrate's default lease, 10 s.
        configService = _FakeConfigService(
            target="tcp://127.0.0.1:30074",
            values={"opnet.substrate.data_plane_target": "tcp://127.0.0.1:30062"},
        )
        client = await self._async_clientFromConfigService(configService)
        self.assertEqual(client._config.deliveryLeaseMs, 10_000)
        self.assertEqual(client._config.nodeTargets, ("tcp://127.0.0.1:30062",))
        self.assertIn(("opnet.substrate.delivery_lease_ms", ""), configService.reads)
        await client.async_close()

    async def test_aClusterThatExportsNoReconnectDeadlineGetsTheDefault(self) -> None:
        # A shape without `spec.opnet.timing.reconnectAttemptDeadline` exports
        # no key; the config service answers it as absent.
        configService = _FakeConfigService(
            target="tcp://127.0.0.1:30074",
            values={
                "opnet.substrate.data_plane_target": "tcp://127.0.0.1:30062",
                "opnet.substrate.delivery_lease_ms": "12000",
            },
        )
        client = await self._async_clientFromConfigService(configService)
        self.assertEqual(client._config.reconnectAttemptDeadlineMs, 1000)
        await client.async_close()

    async def test_reconnectDeadlineIsTheShapesButNeverBelowTheClientsFloor(self) -> None:
        # A shape without `spec.opnet.timing.reconnectAttemptDeadline` exports
        # no key; the config service answers it as absent.
        for exported, expected in ((None, 1000), ("500", 1000), ("1000", 1000), ("2500", 2500)):
            with self.subTest(exported=exported):
                readKeys: list[str] = []

                async def _async_configValue(*, configServiceTarget, key, caCertPath):  # type: ignore[no-untyped-def]
                    self.assertEqual(configServiceTarget, "tcp://127.0.0.1:30074")
                    self.assertEqual(caCertPath, "")
                    readKeys.append(key)
                    if exported is None:
                        raise ConfigKeyNotFoundError(f"Unknown config key: {key}")
                    return exported

                deadlineMs = await _async_readReconnectAttemptDeadlineMs(
                    configServiceTarget="tcp://127.0.0.1:30074",
                    caCertPath="",
                    readConfigValue=_async_configValue,
                )
                self.assertEqual(deadlineMs, expected)
                self.assertEqual(readKeys, ["opnet.substrate.reconnect_attempt_deadline_ms"])

    async def test_asyncFromFlowServerAndNodeTargetFailsWhenReturnQueueMissing(self) -> None:
        class _MissingReturnQueueFlowServerClient(_FakeFlowServerClient):
            async def async_getJobIngressLinkRefByAppId(self, request):  # type: ignore[no-untyped-def]
                del request
                return flow_server_pb2.GetJobIngressLinkRefByAppIdResponse(
                    producer_handle="producer-1",
                    return_consumer_handle="consumer-1",
                    return_queue_link_ref="",
                )

        with mock.patch(
            "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.FlowServerClient",
            _MissingReturnQueueFlowServerClient,
        ):
            with self.assertRaises(RuntimeError):
                await OpNetSubstrateSyncClient.async_fromFlowServerAndNodeTarget(
                    appId="app-1",
                    flowServerTarget="tcp://127.0.0.1:30070",
                    nodeTarget="tcp://127.0.0.1:30062",
                )

    async def test_asyncCallUsesScatter(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        operationNames: list[str] = []

        async def _async_fakeScatter(  # type: ignore[no-untyped-def]
            *,
            childQueueMessage,
            masterContextMessage,
            subportName,
            timeoutMillisOverride,
            deadlineTsUnixMs,
        ):
            del masterContextMessage, timeoutMillisOverride, deadlineTsUnixMs
            operationNames.append("scatter")
            self.assertEqual(subportName, "sync")
            pending = None
            async with client._pendingLock:
                pending = client._pendingByTraceId.get(childQueueMessage.trace_id)
            if pending is not None:
                pending.result = SyncReply(
                    payload=b"ok",
                    payloadTypeUrl="type.googleapis.com/test.Reply",
                    payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                )
                pending.event.set()

        async def _async_fakeEnsureWorkerStarted() -> None:
            return None

        client._async_ensureWorkerStarted = _async_fakeEnsureWorkerStarted  # type: ignore[assignment]
        client._async_scatter = _async_fakeScatter  # type: ignore[assignment]

        payload = await client.async_call(
            payload=b"input",
            payloadTypeUrl="type.googleapis.com/test.Msg",
            payloadSerializationFormat=1,
            timeoutMs=1000,
        )
        self.assertEqual(payload, b"ok")
        self.assertIn("scatter", operationNames)
        reply = await client.async_callForReply(
            payload=b"input",
            payloadTypeUrl="type.googleapis.com/test.Msg",
            payloadSerializationFormat=1,
            timeoutMs=60_000,
        )
        self.assertEqual(
            reply,
            SyncReply(
                payload=b"ok",
                payloadTypeUrl="type.googleapis.com/test.Reply",
                payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
            ),
        )
        await client.async_close()

    async def _async_callAndCaptureScatterRequest(
        self, *, timeoutMs: int | None, deadlineTsUnixMs: int = 0
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest:
        """Run async_call through the real scatter path and return the scatter request it sends."""
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        scatterRequests: list[opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest] = []

        async def _async_fakeCallWithRedirects(
            *,
            request,
            operationName,
            duplicateConfirmsCommit=False,
            deadlineTsUnixMs=0,
        ):  # type: ignore[no-untyped-def]
            del duplicateConfirmsCommit, deadlineTsUnixMs
            self.assertEqual(operationName, "scatter")
            scatterRequests.append(request)
            traceId = request.scatter.master_message_context.trace_id
            async with client._pendingLock:
                pending = client._pendingByTraceId.get(traceId)
            if pending is not None:
                pending.result = SyncReply(
                    payload=b"ok",
                    payloadTypeUrl="type.googleapis.com/test.Reply",
                    payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                )
                pending.event.set()
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                )
            )

        async def _async_fakeEnsureWorkerStarted() -> None:
            return None

        client._async_ensureWorkerStarted = _async_fakeEnsureWorkerStarted  # type: ignore[assignment]
        client._async_dataPlaneCallWithRedirects = _async_fakeCallWithRedirects  # type: ignore[assignment]
        try:
            payload = await client.async_call(
                payload=b"input",
                payloadTypeUrl="type.googleapis.com/test.Msg",
                payloadSerializationFormat=1,
                deadlineTsUnixMs=deadlineTsUnixMs,
                timeoutMs=timeoutMs,
            )
        finally:
            await client.async_close()
        self.assertEqual(payload, b"ok")
        self.assertEqual(len(scatterRequests), 1)
        return scatterRequests[0]

    def _requestDeadlines(
        self, request: opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest
    ) -> list[int]:
        """Return every deadline the scatter request carries, after checking each is set."""
        childQueueMessage = request.scatter.subport_messages[0].message
        masterQueueMessage = request.scatter.master_message_context
        childMessage = opnet_types_pb2.OpNetMessage.FromString(childQueueMessage.payload)
        masterMessage = opnet_types_pb2.OpNetMessage.FromString(masterQueueMessage.payload)
        masterContext = opnet_types_pb2.MessageContext.FromString(masterMessage.payload)
        self.assertTrue(childQueueMessage.HasField("deadline_unix_micros"))
        self.assertTrue(masterQueueMessage.HasField("deadline_unix_micros"))
        self.assertTrue(childMessage.message_context.HasField("deadline_ts"))
        self.assertTrue(masterMessage.message_context.HasField("deadline_ts"))
        self.assertTrue(masterContext.HasField("deadline_ts"))
        return [
            childQueueMessage.deadline_unix_micros,
            masterQueueMessage.deadline_unix_micros,
            childMessage.message_context.deadline_ts,
            masterMessage.message_context.deadline_ts,
            masterContext.deadline_ts,
        ]

    def test_secretFingerprintMatchesTheCppGoldenValues(self) -> None:
        # The same inputs and values as //lumecode/actgraph/runtime/v1/opnet/braft_opnet/common:secret_fingerprint_test.
        self.assertEqual(secretFingerprint(""), "e3b0c442")
        self.assertEqual(secretFingerprint("50000000-0000-4000-8000-0000000000a1"), "9624d538")

    async def test_asyncCallLogsOnlyFingerprintsOfTheConnectionIds(self) -> None:
        # Substrate design §16: the sync job's two connection IDs never reach a log line.
        producerHandle = "50000000-0000-4000-8000-0000000000a1"
        returnConsumerHandle = "50000000-0000-4000-8000-0000000000a2"
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle=producerHandle,
                returnConsumerHandle=returnConsumerHandle,
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        async def _async_fakeCallWithRedirects(
            *,
            request,
            operationName,
            duplicateConfirmsCommit=False,
            deadlineTsUnixMs=0,
        ):  # type: ignore[no-untyped-def]
            del operationName, duplicateConfirmsCommit, deadlineTsUnixMs
            traceId = request.scatter.master_message_context.trace_id
            async with client._pendingLock:
                pending = client._pendingByTraceId.get(traceId)
            if pending is not None:
                pending.result = SyncReply(
                    payload=b"ok",
                    payloadTypeUrl="type.googleapis.com/test.Reply",
                    payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                )
                pending.event.set()
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                )
            )

        async def _async_fakeEnsureWorkerStarted() -> None:
            return None

        client._async_ensureWorkerStarted = _async_fakeEnsureWorkerStarted  # type: ignore[assignment]
        client._async_dataPlaneCallWithRedirects = _async_fakeCallWithRedirects  # type: ignore[assignment]
        loggerName = "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client"
        try:
            with self.assertLogs(loggerName, level=logging.DEBUG) as captured:
                payload = await client.async_call(
                    payload=b"input",
                    payloadTypeUrl="type.googleapis.com/test.Msg",
                    payloadSerializationFormat=1,
                    timeoutMs=1000,
                )
        finally:
            await client.async_close()
        self.assertEqual(payload, b"ok")
        self.assertTrue(
            any(secretFingerprint(producerHandle) in line for line in captured.output), captured.output
        )
        for line in captured.output:
            self.assertNotIn(producerHandle, line)
            self.assertNotIn(returnConsumerHandle, line)

    async def test_asyncCallPutsTimeoutOnRequestAsDeadline(self) -> None:
        beforeMs = int(time.time() * 1000)
        request = await self._async_callAndCaptureScatterRequest(timeoutMs=1500)
        deadlines = self._requestDeadlines(request)
        self.assertEqual(len(set(deadlines)), 1, deadlines)
        deadlineMicros = deadlines[0]
        self.assertGreaterEqual(deadlineMicros, (beforeMs + 1500) * 1000)
        self.assertLessEqual(deadlineMicros, (beforeMs + 1500 + 1000) * 1000)

    async def test_asyncCallUsesExplicitDeadlineOnRequest(self) -> None:
        explicitDeadlineMs = int(time.time() * 1000) + 3_600_000
        request = await self._async_callAndCaptureScatterRequest(
            timeoutMs=1500, deadlineTsUnixMs=explicitDeadlineMs
        )
        self.assertEqual(
            self._requestDeadlines(request), [explicitDeadlineMs * 1000] * 5
        )

    async def test_theCallersDeadlineIsTheGathersExpiryNotATimeout(self) -> None:
        # A caller's deadline beyond `timeoutMs`, or beyond the client's
        # `callTimeoutMs` when no timeout is given, is the gather's expiry:
        # the reply is awaited until the deadline, not dropped before it.
        for timeoutMs in (1500, None):
            with self.subTest(timeoutMs=timeoutMs):
                beforeMs = int(time.time() * 1000)
                explicitDeadlineMs = beforeMs + 3_600_000
                request = await self._async_callAndCaptureScatterRequest(
                    timeoutMs=timeoutMs, deadlineTsUnixMs=explicitDeadlineMs
                )
                self.assertGreater(request.scatter.timeout_millis_override, 3_600_000 - 60_000)
                self.assertLessEqual(request.scatter.timeout_millis_override, 3_600_000)

    async def test_noDeadlineAndNoTimeoutTakesTheSixtySecondDefault(self) -> None:
        beforeMs = int(time.time() * 1000)
        request = await self._async_callAndCaptureScatterRequest(timeoutMs=None)
        (deadlineMicros,) = set(self._requestDeadlines(request))
        self.assertGreaterEqual(deadlineMicros, (beforeMs + 60_000) * 1000)
        self.assertLessEqual(deadlineMicros, (beforeMs + 61_000) * 1000)
        self.assertGreater(request.scatter.timeout_millis_override, 59_000)
        self.assertLessEqual(request.scatter.timeout_millis_override, 60_000)

    async def test_unknownTraceIdLogsInfoAndDiscards(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        gatherResponses = [
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                gather_delivery=opnet_substrate_pb2.OpNetSubstrateGatherDelivery(
                    gather_message_id="gather-unknown",
                    master_message_context=queue_common_pb2.QueueMessage(
                        message_id="master-1",
                        trace_id="unknown-trace",
                        payload=b"master",
                    ),
                    subport_messages=[
                        opnet_substrate_pb2.OpNetSubstrateGatheredSubportMessage(
                            subport_name="sync",
                            message=queue_common_pb2.QueueMessage(
                                message_id="msg-unknown",
                                trace_id="unknown-trace",
                                payload=b"payload",
                            ),
                        )
                    ],
                ),
            ),
            None,
        ]

        async def _async_fakeGatherOnce():  # type: ignore[no-untyped-def]
            value = gatherResponses.pop(0)
            if value is None:
                client._closed = True
            return value

        ackedMessageIds: list[str] = []

        async def _async_fakeAckMessage(*, messageId: str) -> None:
            ackedMessageIds.append(messageId)

        client._async_gatherOnce = _async_fakeGatherOnce  # type: ignore[assignment]
        client._async_ackMessage = _async_fakeAckMessage  # type: ignore[assignment]

        loggerName = "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client"
        with self.assertLogs(loggerName, level=logging.INFO) as captured:
            await client._async_runGatherWorker()

        self.assertTrue(any("unknown trace_id" in line for line in captured.output))
        self.assertTrue(any("acking orphaned delivery" in line for line in captured.output))
        self.assertEqual(ackedMessageIds, ["gather-unknown"])

    async def test_redirectHandlingUpdatesLeaderHint(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        calledTargets: list[str] = []

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del request, rpcTimeoutMs
            calledTargets.append(target)
            if len(calledTargets) == 1:
                return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    redirect=opnet_substrate_pb2.RedirectMessage(
                        target="tcp://127.0.0.1:30063",
                    ),
                )
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                )
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]

        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req"),
            operationName="scatter",
        )
        self.assertEqual(response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        self.assertEqual(calledTargets, ["tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"])
        self.assertEqual(client._leaderHint, "tcp://127.0.0.1:30063")

    async def test_gatherOnceReturnsDeliveryForGatheredOutcome(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        async def _async_fakeDataPlaneCallWithRedirects(
            *, request, operationName, deadlineTsUnixMs=0, stopOnAmbiguousAttempt=False
        ):  # type: ignore[no-untyped-def]
            del stopOnAmbiguousAttempt
            del request, operationName, deadlineTsUnixMs
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                gather_delivery=opnet_substrate_pb2.OpNetSubstrateGatherDelivery(
                    gather_message_id="r-1",
                    master_message_context=queue_common_pb2.QueueMessage(
                        message_id="m-1",
                        trace_id="t-1",
                        payload=b"p-1",
                    ),
                )
            )

        client._async_dataPlaneCallWithRedirects = _async_fakeDataPlaneCallWithRedirects  # type: ignore[assignment]
        response = await client._async_gatherOnce()
        self.assertIsNotNone(response)
        self.assertEqual(response.gather_delivery.gather_message_id, "r-1")

    async def test_gatherOnceReturnsNoneForNotFound(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        async def _async_fakeDataPlaneCallWithRedirects(
            *, request, operationName, deadlineTsUnixMs=0, stopOnAmbiguousAttempt=False
        ):  # type: ignore[no-untyped-def]
            del stopOnAmbiguousAttempt
            del request, operationName, deadlineTsUnixMs
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
                    message="empty",
                )
            )

        client._async_dataPlaneCallWithRedirects = _async_fakeDataPlaneCallWithRedirects  # type: ignore[assignment]
        response = await client._async_gatherOnce()
        self.assertIsNone(response)

    async def test_gatherOnceRaisesOnUnexpectedOutcome(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        async def _async_fakeDataPlaneCallWithRedirects(
            *, request, operationName, deadlineTsUnixMs=0, stopOnAmbiguousAttempt=False
        ):  # type: ignore[no-untyped-def]
            del stopOnAmbiguousAttempt
            del request, operationName, deadlineTsUnixMs
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloResponse(),
            )

        client._async_dataPlaneCallWithRedirects = _async_fakeDataPlaneCallWithRedirects  # type: ignore[assignment]
        with self.assertRaises(RuntimeError):
            await client._async_gatherOnce()

    async def test_dataPlaneCallWithRedirectsRetriesTransientUnavailableResult(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        calledTargets: list[str] = []

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del request, rpcTimeoutMs
            calledTargets.append(target)
            if len(calledTargets) == 1:
                return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    result=opnet_substrate_pb2.OpNetSubstrateResult(
                        code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
                        message="transient unavailable",
                    )
                )
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                )
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req"),
            operationName="ack",
        )
        self.assertEqual(response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        self.assertEqual(calledTargets, ["tcp://127.0.0.1:30062", "tcp://127.0.0.1:30062"])

    async def test_dataPlaneCallOnceHelloIncludesReachableAddress(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        sentMessages: list[opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest] = []

        class _FakeStream:
            def __init__(self) -> None:
                self._responses = [
                    opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        request_id="sync-hello-test",
                        hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloResponse(),
                    ),
                    opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        request_id="req-1",
                        result=opnet_substrate_pb2.OpNetSubstrateResult(
                            code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                        ),
                    ),
                ]

            async def send_message(self, message, end=False):  # type: ignore[no-untyped-def]
                del end
                sentMessages.append(message)

            async def recv_message(self):  # type: ignore[no-untyped-def]
                if self._responses:
                    return self._responses.pop(0)
                await asyncio.sleep(10.0)
                return None

        class _FakeStreamContext:
            def __init__(self) -> None:
                self._stream = _FakeStream()

            async def __aenter__(self):  # type: ignore[no-untyped-def]
                return self._stream

            async def __aexit__(self, exc_type, exc, tb):  # type: ignore[no-untyped-def]
                del exc_type, exc, tb
                return False

        class _FakeDataPlaneStream:
            def open(self):  # type: ignore[no-untyped-def]
                return _FakeStreamContext()

        class _FakeNodeStub:
            def __init__(self, _channel) -> None:
                self.DataPlaneStream = _FakeDataPlaneStream()

        fakeChannel = mock.Mock()
        with (
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client._channelFromTarget",
                return_value=fakeChannel,
            ),
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.opnet_substrate_grpc.OpNetSubstrateNodeServiceStub",
                _FakeNodeStub,
            ),
        ):
            response = await client._async_dataPlaneCallOnce(
                target="tcp://127.0.0.1:30062",
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="req-1",
                    ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                        connection_id="consumer-1",
                        message_id="message-1",
                    ),
                ),
                rpcTimeoutMs=1_000,
            )
        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertGreaterEqual(len(sentMessages), 1)
        self.assertEqual(
            sentMessages[0].hello.reachable_address,
            "tcp://127.0.0.1:30062",
        )
        await client.async_close()
        fakeChannel.close.assert_called_once()

    async def test_matchedGatherDeliverySignalsPendingCallAndAcks(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        pending = _PendingCall(
            event=asyncio.Event(),
            result=None,
            error=None,
            deadlineTsUnixMs=0,
        )
        async with client._pendingLock:
            client._pendingByTraceId["trace-1"] = pending

        gatherResponses = [
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                gather_delivery=opnet_substrate_pb2.OpNetSubstrateGatherDelivery(
                    gather_message_id="gather-1",
                    master_message_context=queue_common_pb2.QueueMessage(
                        message_id="master-1",
                        trace_id="trace-1",
                        payload=b"master-payload",
                    ),
                    subport_messages=[
                        opnet_substrate_pb2.OpNetSubstrateGatheredSubportMessage(
                            subport_name="sync",
                            message=queue_common_pb2.QueueMessage(
                                message_id="msg-1",
                                trace_id="trace-1",
                                payload=opnet_types_pb2.OpNetMessage(
                                    payload_type=opnet_types_pb2.OpNetPayloadType(
                                        serialization_format=(
                                            opnet_types_pb2.OpNetPayloadType.PROTO
                                        ),
                                        type_url="type.googleapis.com/test.SyncPayload",
                                    ),
                                    payload=b"payload-1",
                                ).SerializeToString(),
                            ),
                        )
                    ],
                ),
            ),
            None,
        ]

        async def _async_fakeGatherOnce():  # type: ignore[no-untyped-def]
            value = gatherResponses.pop(0)
            if value is None:
                client._closed = True
            return value

        ackedMessageIds: list[tuple[str, bool]] = []

        async def _async_fakeAckMessage(*, messageId: str) -> None:
            ackedMessageIds.append((messageId, pending.event.is_set()))

        client._async_gatherOnce = _async_fakeGatherOnce  # type: ignore[assignment]
        client._async_ackMessage = _async_fakeAckMessage  # type: ignore[assignment]

        await client._async_runGatherWorker()
        # The reply's own type URL and format travel with its bytes.
        self.assertEqual(
            pending.result,
            SyncReply(
                payload=b"payload-1",
                payloadTypeUrl="type.googleapis.com/test.SyncPayload",
                payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
            ),
        )
        self.assertTrue(pending.event.is_set())
        self.assertEqual(ackedMessageIds, [("gather-1", True)])

    async def test_aHeldGatherIsRenewedUntilItsAckAndNotAfter(self) -> None:
        # Renewal belongs to the process doing the work: the gather worker
        # renews a reply it holds while it stores it (here a store held open,
        # as across a substrate failover), every lease/3, and stops before
        # the ack.
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                substrateJobId="10000000-0000-4000-8000-000000000001",
                deliveryLeaseMs=9_000,
            )
        )
        gatherResponses = [
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                gather_delivery=opnet_substrate_pb2.OpNetSubstrateGatherDelivery(
                    gather_message_id="gather-held",
                    master_message_context=queue_common_pb2.QueueMessage(
                        message_id="40000000-0000-4000-8000-000000000001", trace_id="trace-keyed"
                    ),
                    subport_messages=[
                        opnet_substrate_pb2.OpNetSubstrateGatheredSubportMessage(
                            subport_name="sync",
                            message=queue_common_pb2.QueueMessage(
                                message_id="msg-held",
                                trace_id="trace-keyed",
                                payload=opnet_types_pb2.OpNetMessage(
                                    payload_type=opnet_types_pb2.OpNetPayloadType(
                                        serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                                        type_url="type.googleapis.com/test.SyncPayload",
                                    ),
                                    payload=b"reply",
                                ).SerializeToString(),
                            ),
                        )
                    ],
                ),
            ),
            None,
        ]

        async def _async_fakeGatherOnce():  # type: ignore[no-untyped-def]
            value = gatherResponses.pop(0)
            if value is None:
                client._closed = True
            return value

        storeStarted = asyncio.Event()
        storeGate = asyncio.Event()

        async def _async_fakeCompleteKeyedRoot(**kwargs):  # type: ignore[no-untyped-def]
            del kwargs
            storeStarted.set()
            await storeGate.wait()
            return "accepted"

        events: list[str] = []
        renewalIntervals: list[float] = []
        ticks: asyncio.Queue[None] = asyncio.Queue()

        async def _async_fakeWaitRenewalInterval(seconds: float, stop: asyncio.Event) -> bool:
            renewalIntervals.append(seconds)
            tick = asyncio.ensure_future(ticks.get())
            stopped = asyncio.ensure_future(stop.wait())
            try:
                await asyncio.wait({tick, stopped}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                tick.cancel()
                stopped.cancel()
            return stop.is_set()

        async def _async_fakeDataPlaneCall(*, request, operationName, **kwargs):  # type: ignore[no-untyped-def]
            del kwargs
            self.assertEqual(operationName, "extend_ack")
            self.assertEqual(request.extend_ack.connection_id, "consumer-1")
            events.append(f"extend {request.extend_ack.message_id}")
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                )
            )

        ackEntered = asyncio.Event()
        ackGate = asyncio.Event()

        async def _async_fakeAckMessage(*, messageId: str) -> None:
            events.append(f"ack {messageId}")
            ackEntered.set()
            await ackGate.wait()

        client._async_gatherOnce = _async_fakeGatherOnce  # type: ignore[assignment]
        client._async_completeKeyedRoot = _async_fakeCompleteKeyedRoot  # type: ignore[assignment]
        client._async_waitRenewalInterval = _async_fakeWaitRenewalInterval  # type: ignore[assignment]
        client._async_dataPlaneCallWithRedirects = _async_fakeDataPlaneCall  # type: ignore[assignment]
        client._async_ackMessage = _async_fakeAckMessage  # type: ignore[assignment]

        worker = asyncio.create_task(client._async_runGatherWorker())
        await asyncio.wait_for(storeStarted.wait(), timeout=30)

        async def _async_waitForEvents(count: int) -> None:
            while len(events) < count:
                await asyncio.sleep(0.01)

        for count in range(1, 4):
            ticks.put_nowait(None)
            # A hang guard only; the renewal follows its tick at once.
            await asyncio.wait_for(_async_waitForEvents(count), timeout=30)
        storeGate.set()
        await asyncio.wait_for(ackEntered.wait(), timeout=30)
        # The ack is open: a renewal still running would take this tick and send an extend.
        ticks.put_nowait(None)
        for _ in range(50):
            await asyncio.sleep(0)
        self.assertEqual(ticks.qsize(), 1, "a renewal took a tick while the ack was in flight")
        ackGate.set()
        await asyncio.wait_for(worker, timeout=30)

        self.assertEqual(events, ["extend gather-held"] * 3 + ["ack gather-held"])
        self.assertEqual(set(renewalIntervals), {3.0})

    def test_extractResponseReplyNamesWhatEachDeliveryShapeCarries(self) -> None:
        jsonMessage = opnet_types_pb2.OpNetMessage(
            payload_type=opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.JSON,
                type_url="example.Json",
            ),
            payload=b'{"a": 1}',
        )
        self.assertEqual(
            OpNetSubstrateSyncClient._extractResponseReply(jsonMessage.SerializeToString()),
            SyncReply(
                payload=b'{"a": 1}',
                payloadTypeUrl="example.Json",
                payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.JSON,
            ),
        )
        # An empty delivery parses as neither shape: no type URL to report.
        self.assertEqual(
            OpNetSubstrateSyncClient._extractResponseReply(b""),
            SyncReply(
                payload=b"",
                payloadTypeUrl="",
                payloadSerializationFormat=(
                    opnet_types_pb2.OpNetPayloadType.SERIALIZATION_FORMAT_UNSPECIFIED
                ),
            ),
        )

    def test_extractResponseReplyFallsBackWhenAShapeDoesNotParse(self) -> None:
        # An `Any`-wrapped reply is not an `OpNetMessage`: its type URL is not a
        # `MessageContext`, so that parse raises and the `Any` is read instead.
        wrapped = any_pb2.Any(
            type_url="type.googleapis.com/example.Verdict", value=b"\x08\x07"
        )
        rawAny = wrapped.SerializeToString()
        with self.assertRaises(DecodeError):
            opnet_types_pb2.OpNetMessage().ParseFromString(rawAny)
        self.assertEqual(
            OpNetSubstrateSyncClient._extractResponseReply(rawAny),
            SyncReply(
                payload=b"\x08\x07",
                payloadTypeUrl="type.googleapis.com/example.Verdict",
                payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
            ),
        )
        # Bytes that are neither shape (a truncated varint) are the raw payload.
        rawBytes = b"\x80"
        with self.assertRaises(DecodeError):
            any_pb2.Any().ParseFromString(rawBytes)
        self.assertEqual(
            OpNetSubstrateSyncClient._extractResponseReply(rawBytes),
            SyncReply(
                payload=rawBytes,
                payloadTypeUrl="",
                payloadSerializationFormat=(
                    opnet_types_pb2.OpNetPayloadType.SERIALIZATION_FORMAT_UNSPECIFIED
                ),
            ),
        )

    async def test_gatherDecodeFailureSignalsPendingCallAndNacks(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        pending = _PendingCall(
            event=asyncio.Event(),
            result=None,
            error=None,
            deadlineTsUnixMs=0,
        )
        async with client._pendingLock:
            client._pendingByTraceId["trace-1"] = pending

        gatherResponses = [
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                gather_delivery=opnet_substrate_pb2.OpNetSubstrateGatherDelivery(
                    gather_message_id="gather-1",
                    master_message_context=queue_common_pb2.QueueMessage(
                        message_id="master-1",
                        trace_id="trace-1",
                        payload=b"master-payload",
                    ),
                ),
            ),
            None,
        ]

        async def _async_fakeGatherOnce():  # type: ignore[no-untyped-def]
            value = gatherResponses.pop(0)
            if value is None:
                client._closed = True
            return value

        nackedMessageIds: list[str] = []

        async def _async_fakeNackMessage(*, messageId: str) -> None:
            nackedMessageIds.append(messageId)

        client._async_gatherOnce = _async_fakeGatherOnce  # type: ignore[assignment]
        client._async_nackMessage = _async_fakeNackMessage  # type: ignore[assignment]

        await client._async_runGatherWorker()
        self.assertIsInstance(pending.error, Exception)
        self.assertTrue(pending.event.is_set())
        self.assertEqual(nackedMessageIds, ["gather-1"])

    async def test_asyncCloseWakesPending(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        pending = client._pendingByTraceId["trace-1"] = mock.Mock(
            event=asyncio.Event(),
            result=None,
            error=None,
            deadlineTsUnixMs=0,
        )

        await client.async_close()

        self.assertTrue(pending.event.is_set())
        self.assertIsInstance(pending.error, RuntimeError)

    async def test_dataPlaneTimeoutErrorIsRetryable(self) -> None:
        self.assertTrue(
            OpNetSubstrateSyncClient._isRetryableTransportException(
                RuntimeError("substrate DataPlaneStream timed out after 1000ms")
            )
        )

    async def test_dataPlaneUsesOperationSpecificPerAttemptTimeout(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                callTimeoutMs=1000,
            )
        )
        timeoutsByOperation: list[int] = []

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request
            timeoutsByOperation.append(rpcTimeoutMs)
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                )
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id="req-1",
                gather=opnet_substrate_pb2.OpNetSubstrateGatherRequest(
                    connection_id="consumer-1",
                ),
            ),
            operationName="gather",
        )
        await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id="req-2",
                ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                    connection_id="consumer-1",
                    message_id=str(uuid.uuid4()),
                ),
            ),
            operationName="ack",
        )
        self.assertEqual(timeoutsByOperation[0], 35_000)
        self.assertEqual(timeoutsByOperation[1], 5_000)

    async def test_dataPlaneCallWithRedirectsRetriesTimeoutTransportFailure(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            if callCount == 1:
                raise RuntimeError("substrate DataPlaneStream timed out after 1000ms")
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                )
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req"),
            operationName="ack",
        )
        self.assertEqual(response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        self.assertEqual(callCount, 2)

    async def test_gatherOnceReturnsNoneOnRetryableTransportFailure(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        async def _async_fakeDataPlaneCallWithRedirects(
            *, request, operationName, deadlineTsUnixMs=0, stopOnAmbiguousAttempt=False
        ):  # type: ignore[no-untyped-def]
            del stopOnAmbiguousAttempt
            del request, operationName, deadlineTsUnixMs
            raise RuntimeError("gather retryable transport failure target=tcp://127.0.0.1:30062: timed out")

        client._async_dataPlaneCallWithRedirects = _async_fakeDataPlaneCallWithRedirects  # type: ignore[assignment]
        response = await client._async_gatherOnce()
        self.assertIsNone(response)

    async def test_gatherOnceReturnsNoneOnReaderConnectionLoss(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        async def _async_fakeDataPlaneCallWithRedirects(
            *, request, operationName, deadlineTsUnixMs=0, stopOnAmbiguousAttempt=False
        ):  # type: ignore[no-untyped-def]
            del stopOnAmbiguousAttempt
            del request, operationName, deadlineTsUnixMs
            raise RuntimeError(
                "gather non-retryable transport failure target=tcp://127.0.0.1:30063: "
                "substrate DataPlaneStream reader failure: Connection lost"
            )

        client._async_dataPlaneCallWithRedirects = _async_fakeDataPlaneCallWithRedirects  # type: ignore[assignment]
        response = await client._async_gatherOnce()
        self.assertIsNone(response)

    async def test_dataPlaneCallWithRedirectsRetriesGatherOnConnectionRefused(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                nodeTargets=("tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"),
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        calledTargets: list[str] = []

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del request, rpcTimeoutMs
            calledTargets.append(target)
            if len(calledTargets) == 1:
                raise ConnectionRefusedError(111, "Connect call failed ('127.0.0.1', 30063)")
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
                    message="empty",
                )
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req"),
            operationName="gather",
        )
        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
        )
        self.assertEqual(calledTargets, ["tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"])

    async def test_dataPlaneCallWithRedirectsRotatesAcrossSeedTargetsOnSelfRedirect(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                nodeTargets=("tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"),
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        calledTargets: list[str] = []

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del request, rpcTimeoutMs
            calledTargets.append(target)
            if len(calledTargets) == 1:
                response = opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse()
                response.redirect.target = "tcp://127.0.0.1:30062"
                return response
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                    message="ok",
                )
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req"),
            operationName="scatter",
        )
        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(calledTargets, ["tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063"])

    async def test_dataPlaneCallWithRedirectsPreservesRetryableFailureAfterExhaustion(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                maxRedirectHops=2,
            )
        )

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            raise ConnectionRefusedError(111, "Connect call failed ('127.0.0.1', 30063)")

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        with self.assertRaises(_RetryableTransportError):
            await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req"),
                operationName="gather",
            )

    async def test_dataPlaneStreamSessionDrainsRecycledFutureOnSendFailure(self) -> None:
        leakedContexts: list[dict[str, object]] = []
        loop = asyncio.get_running_loop()
        previousHandler = loop.get_exception_handler()

        def _exceptionHandler(loop, context):  # type: ignore[no-untyped-def]
            del loop
            leakedContexts.append(context)

        loop.set_exception_handler(_exceptionHandler)
        session = _DataPlaneStreamSession(
            target="tcp://127.0.0.1:30062",
            caCertPath="",
            closeTimeoutSeconds=0.1,
            inFlightStallRecycleSeconds=10.0,
            idleRecycleSeconds=0.0,
        )
        session._started = True

        class _FakeStream:
            async def send_message(self, request):  # type: ignore[no-untyped-def]
                del request
                await session.async_close(reason="target switch to tcp://127.0.0.1:30063")
                raise RuntimeError("send failed after recycle")

        session._stream = _FakeStream()
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id="ack-1",
            ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                connection_id="consumer-1",
                message_id="message-1",
            ),
        )
        try:
            with self.assertRaisesRegex(RuntimeError, "send failed after recycle"):
                await session.async_request(
                    request=request,
                    rpcTimeoutMs=1000,
                    canonicalReachableAddress="tcp://127.0.0.1:30062",
                )
            gc.collect()
            await asyncio.sleep(0)
            self.assertEqual(leakedContexts, [])
        finally:
            loop.set_exception_handler(previousHandler)
            await session.async_close(reason="test cleanup")

    async def test_internalResponseTimeoutRaisesAmbiguousTransportError(self) -> None:
        requestSent = asyncio.Event()
        session = _DataPlaneStreamSession(
            target="tcp://127.0.0.1:30062",
            caCertPath="",
            closeTimeoutSeconds=0.1,
            inFlightStallRecycleSeconds=10.0,
            idleRecycleSeconds=0.0,
        )
        session._started = True

        class _FakeStream:
            async def send_message(self, request):  # type: ignore[no-untyped-def]
                del request
                requestSent.set()

        session._stream = _FakeStream()
        request = opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id="scatter-timeout-1"
        )

        with self.assertRaises(_AmbiguousTransportError):
            await session.async_request(
                request=request,
                rpcTimeoutMs=1,
                canonicalReachableAddress="tcp://127.0.0.1:30062",
            )

        self.assertTrue(requestSent.is_set())

    async def test_readerFailureClosesSessionBeforeReturning(self) -> None:
        session = _DataPlaneStreamSession(
            target="tcp://127.0.0.1:30062",
            caCertPath="",
            closeTimeoutSeconds=0.1,
            inFlightStallRecycleSeconds=10.0,
            idleRecycleSeconds=0.0,
        )
        session._started = True

        class _FakeStream:
            async def recv_message(self):  # type: ignore[no-untyped-def]
                raise ConnectionResetError("leader connection lost")

            async def end(self) -> None:
                return None

        session._stream = _FakeStream()

        await session._async_readerLoop()

        self.assertTrue(session.isClosed())

    async def test_dataPlaneAttemptIsBoundedByRemainingCallDeadline(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        observedTimeouts: list[int] = []

        async def _async_fakeDataPlaneCallOnce(
            *, target: str, request, rpcTimeoutMs: int
        ):  # type: ignore[no-untyped-def]
            del target, request
            observedTimeouts.append(rpcTimeoutMs)
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                )
            )

        client._async_dataPlaneCallOnce = (  # type: ignore[method-assign]
            _async_fakeDataPlaneCallOnce
        )
        deadlineTsUnixMs = 250
        with mock.patch(
            "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client.time.time",
            return_value=0.0,
        ):
            await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="deadline-scatter-1"
                ),
                operationName="scatter",
                deadlineTsUnixMs=deadlineTsUnixMs,
            )

        self.assertEqual(observedTimeouts, [250])

    async def test_longPollUsesShortSessionStartupTimeout(self) -> None:
        session = _DataPlaneStreamSession(
            target="tcp://127.0.0.1:30062",
            caCertPath="",
            closeTimeoutSeconds=0.1,
            inFlightStallRecycleSeconds=10.0,
            idleRecycleSeconds=0.0,
        )
        observedTimeouts: list[float] = []

        async def _async_fakeEnsureStarted(
            *, timeoutSeconds: float, canonicalReachableAddress: str
        ):  # type: ignore[no-untyped-def]
            del canonicalReachableAddress
            observedTimeouts.append(timeoutSeconds)
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                redirect=opnet_substrate_pb2.RedirectMessage(
                    target="tcp://127.0.0.1:30063"
                )
            )

        session._async_ensureStarted = (  # type: ignore[method-assign]
            _async_fakeEnsureStarted
        )

        await session.async_request(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id="gather-startup-1"
            ),
            rpcTimeoutMs=35_000,
            canonicalReachableAddress="tcp://127.0.0.1:30062",
        )

        # The stream open takes the reconnect attempt deadline (default 1 s),
        # not the long poll's 35 s nor the operation timeout's 5 s.
        self.assertEqual(observedTimeouts, [1.0])

    async def test_gatherLongPollDoesNotUseOneCallDeadline(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        client._pendingByTraceId["trace-1"] = _PendingCall(
            event=asyncio.Event(),
            result=None,
            error=None,
            deadlineTsUnixMs=123,
        )
        observedDeadlines: list[int] = []

        async def _async_fakeDataPlaneCallWithRedirects(
            *, request, operationName, deadlineTsUnixMs=0, stopOnAmbiguousAttempt=False
        ):  # type: ignore[no-untyped-def]
            del stopOnAmbiguousAttempt
            del request
            self.assertEqual(operationName, "gather")
            observedDeadlines.append(deadlineTsUnixMs)
            return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND
                )
            )

        client._async_dataPlaneCallWithRedirects = (  # type: ignore[method-assign]
            _async_fakeDataPlaneCallWithRedirects
        )

        self.assertIsNone(await client._async_gatherOnce())
        self.assertEqual(observedDeadlines, [0])

    async def test_redirectCycleIsRetriedDuringElection(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                nodeTargets=(
                    "tcp://127.0.0.1:30062",
                    "tcp://127.0.0.1:30063",
                ),
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        responses = [
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                redirect=opnet_substrate_pb2.RedirectMessage(
                    target="tcp://127.0.0.1:30063"
                )
            ),
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                redirect=opnet_substrate_pb2.RedirectMessage(
                    target="tcp://127.0.0.1:30062"
                )
            ),
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                result=opnet_substrate_pb2.OpNetSubstrateResult(
                    code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                )
            ),
        ]

        async def _async_fakeDataPlaneCallOnce(
            *, target: str, request, rpcTimeoutMs: int
        ):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            return responses.pop(0)

        client._async_dataPlaneCallOnce = (  # type: ignore[method-assign]
            _async_fakeDataPlaneCallOnce
        )

        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id="election-scatter-1"
            ),
            operationName="scatter",
        )

        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )

    async def test_externalCallerCancellationStillPropagates(self) -> None:
        requestSent = asyncio.Event()
        session = _DataPlaneStreamSession(
            target="tcp://127.0.0.1:30062",
            caCertPath="",
            closeTimeoutSeconds=0.1,
            inFlightStallRecycleSeconds=10.0,
            idleRecycleSeconds=0.0,
        )
        session._started = True

        class _FakeStream:
            async def send_message(self, request):  # type: ignore[no-untyped-def]
                del request
                requestSent.set()

        session._stream = _FakeStream()
        requestTask = asyncio.create_task(
            session.async_request(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="scatter-cancel-1"
                ),
                rpcTimeoutMs=10_000,
                canonicalReachableAddress="tcp://127.0.0.1:30062",
            )
        )
        await asyncio.wait_for(requestSent.wait(), timeout=1.0)

        requestTask.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await requestTask
        await session.async_close(reason="test cleanup")

    async def test_asyncCloseEndsOutgoingStreamBeforeContextExit(self) -> None:
        session = _DataPlaneStreamSession(
            target="tcp://127.0.0.1:30062",
            caCertPath="",
            closeTimeoutSeconds=0.1,
            inFlightStallRecycleSeconds=10.0,
            idleRecycleSeconds=0.0,
        )
        session._started = True

        class _FakeStream:
            def __init__(self) -> None:
                self.ended = False

            async def end(self) -> None:
                self.ended = True

        class _FakeStreamContext:
            def __init__(self, *, stream: _FakeStream) -> None:
                self._stream = stream
                self.exited = False

            async def __aexit__(self, exc_type, exc, tb) -> None:
                del exc_type, exc, tb
                self.exited = True
                if not self._stream.ended:
                    raise RuntimeError("stream was not ended before context exit")

        stream = _FakeStream()
        streamContext = _FakeStreamContext(stream=stream)
        session._stream = stream
        session._streamContext = streamContext

        await session.async_close(reason="test cleanup")

        self.assertTrue(stream.ended)
        self.assertTrue(streamContext.exited)

    async def test_redirectTargetSwitchKeepsGatherWorkerAlive(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        gatherStarted = asyncio.Event()
        failoverGatherObserved = asyncio.Event()

        class _FakeSession:
            def __init__(
                self,
                *,
                target: str,
                redirectTarget: str | None = None,
            ) -> None:
                self._target = target
                self._redirectTarget = redirectTarget
                self._closed = False
                self._pendingDequeueFuture: asyncio.Future | None = None

            @property
            def target(self) -> str:
                return self._target

            def isClosed(self) -> bool:
                return self._closed

            async def async_request(
                self,
                *,
                request,
                rpcTimeoutMs: int,
                canonicalReachableAddress: str,
            ):
                del rpcTimeoutMs, canonicalReachableAddress
                operation = request.WhichOneof("operation")
                if operation == "gather":
                    if self._target == "tcp://127.0.0.1:30062":
                        gatherStarted.set()
                        self._pendingDequeueFuture = asyncio.get_running_loop().create_future()
                        return await self._pendingDequeueFuture
                    failoverGatherObserved.set()
                    return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        result=opnet_substrate_pb2.OpNetSubstrateResult(
                            code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
                            message="empty",
                        )
                    )
                if self._redirectTarget is not None:
                    return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        redirect=opnet_substrate_pb2.RedirectMessage(
                            target=self._redirectTarget,
                        ),
                    )
                return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    result=opnet_substrate_pb2.OpNetSubstrateResult(
                        code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                    )
                )

            async def async_close(self, *, reason: str) -> None:
                self._closed = True
                if (
                    self._pendingDequeueFuture is not None and
                    not self._pendingDequeueFuture.done()
                ):
                    if reason.startswith("target switch to "):
                        error: Exception = _RetryableSessionRecycleError(
                            f"substrate DataPlaneStream session recycled: {reason}"
                        )
                    else:
                        error = RuntimeError("connection lost")
                    self._pendingDequeueFuture.set_exception(error)

        sessionByTarget = {
            "tcp://127.0.0.1:30062": _FakeSession(
                target="tcp://127.0.0.1:30062",
                redirectTarget="tcp://127.0.0.1:30063",
            ),
            "tcp://127.0.0.1:30063": _FakeSession(target="tcp://127.0.0.1:30063"),
        }

        def _fakeSessionFactory(
            *,
            target: str,
            caCertPath: str,
            closeTimeoutSeconds: float,
            inFlightStallRecycleSeconds: float,
            idleRecycleSeconds: float,
            connectDeadlineSeconds: float,
            openLatencyRecorder: _StreamOpenLatencyRecorder,
        ) -> _FakeSession:
            del caCertPath, closeTimeoutSeconds, inFlightStallRecycleSeconds, idleRecycleSeconds
            del connectDeadlineSeconds, openLatencyRecorder
            return sessionByTarget[target]

        with (
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client._DataPlaneStreamSession",
                side_effect=_fakeSessionFactory,
            )
        ):
            try:
                await client._async_ensureWorkerStarted()
                await asyncio.wait_for(gatherStarted.wait(), timeout=1.0)

                response = await client._async_dataPlaneCallWithRedirects(
                    request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                        request_id="ack-1",
                        ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                            connection_id="consumer-1",
                            message_id="message-1",
                        ),
                    ),
                    operationName="ack",
                )
                self.assertEqual(
                    response.result.code,
                    opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                )

                await asyncio.wait_for(failoverGatherObserved.wait(), timeout=1.0)

                self.assertIsNotNone(client._workerTask)
                self.assertFalse(client._workerTask.done())
            finally:
                await client.async_close()

    async def test_redirectSessionRecycleDoesNotLogWarning(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tls://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        class _FakeSession:
            def __init__(
                self,
                *,
                target: str,
                redirectTarget: str | None = None,
            ) -> None:
                self._target = target
                self._redirectTarget = redirectTarget
                self._closed = False

            @property
            def target(self) -> str:
                return self._target

            def isClosed(self) -> bool:
                return self._closed

            async def async_request(
                self,
                *,
                request,
                rpcTimeoutMs: int,
                canonicalReachableAddress: str,
            ):
                del request, rpcTimeoutMs, canonicalReachableAddress
                if self._redirectTarget is not None:
                    return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        redirect=opnet_substrate_pb2.RedirectMessage(
                            target=self._redirectTarget,
                        ),
                    )
                return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    result=opnet_substrate_pb2.OpNetSubstrateResult(
                        code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                    )
                )

            async def async_close(self, *, reason: str) -> None:
                self._closed = True

        sessionByTarget = {
            "tls://127.0.0.1:30062": _FakeSession(
                target="tls://127.0.0.1:30062",
                redirectTarget="tls://127.0.0.1:30063",
            ),
            "tls://127.0.0.1:30063": _FakeSession(target="tls://127.0.0.1:30063"),
        }

        def _fakeSessionFactory(
            *,
            target: str,
            caCertPath: str,
            closeTimeoutSeconds: float,
            inFlightStallRecycleSeconds: float,
            idleRecycleSeconds: float,
            connectDeadlineSeconds: float,
            openLatencyRecorder: _StreamOpenLatencyRecorder,
        ) -> _FakeSession:
            del caCertPath, closeTimeoutSeconds, inFlightStallRecycleSeconds, idleRecycleSeconds
            del connectDeadlineSeconds, openLatencyRecorder
            return sessionByTarget[target]

        with (
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client._DataPlaneStreamSession",
                side_effect=_fakeSessionFactory,
            ),
            self.assertNoLogs(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client",
                level="WARNING",
            ),
        ):
            response = await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="scatter-1",
                    scatter=opnet_substrate_pb2.OpNetSubstrateScatterRequest(
                        connection_id="producer-1",
                    ),
                ),
                operationName="scatter",
            )

        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )

    async def test_redirectClosedSessionDoesNotLogWarning(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tls://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )

        class _FakeSession:
            def __init__(
                self,
                *,
                target: str,
                redirectTarget: str | None = None,
            ) -> None:
                self._target = target
                self._redirectTarget = redirectTarget
                self._closed = False
                self._requestCount = 0

            @property
            def target(self) -> str:
                return self._target

            def isClosed(self) -> bool:
                return self._closed

            async def async_request(
                self,
                *,
                request,
                rpcTimeoutMs: int,
                canonicalReachableAddress: str,
            ):
                del request, rpcTimeoutMs, canonicalReachableAddress
                self._requestCount += 1
                if self._redirectTarget is not None and self._requestCount == 1:
                    self._closed = True
                    return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        redirect=opnet_substrate_pb2.RedirectMessage(
                            target=self._redirectTarget,
                        ),
                    )
                if self._closed:
                    raise RuntimeError("substrate DataPlaneStream session is closed")
                return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    result=opnet_substrate_pb2.OpNetSubstrateResult(
                        code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                    )
                )

            async def async_close(self, *, reason: str) -> None:
                del reason
                self._closed = True

        originalSession = _FakeSession(
            target="tls://127.0.0.1:30062",
            redirectTarget="tls://127.0.0.1:30063",
        )
        replacementSession = _FakeSession(target="tls://127.0.0.1:30063")
        sessionByTarget = {
            "tls://127.0.0.1:30062": originalSession,
            "tls://127.0.0.1:30063": replacementSession,
        }

        def _fakeSessionFactory(
            *,
            target: str,
            caCertPath: str,
            closeTimeoutSeconds: float,
            inFlightStallRecycleSeconds: float,
            idleRecycleSeconds: float,
            connectDeadlineSeconds: float,
            openLatencyRecorder: _StreamOpenLatencyRecorder,
        ) -> _FakeSession:
            del caCertPath, closeTimeoutSeconds, inFlightStallRecycleSeconds, idleRecycleSeconds
            del connectDeadlineSeconds, openLatencyRecorder
            return sessionByTarget[target]

        with (
            mock.patch(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client._DataPlaneStreamSession",
                side_effect=_fakeSessionFactory,
            ),
            self.assertNoLogs(
                "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client",
                level="WARNING",
            ),
        ):
            firstResponse = await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="scatter-1",
                    scatter=opnet_substrate_pb2.OpNetSubstrateScatterRequest(
                        connection_id="producer-1",
                    ),
                ),
                operationName="scatter",
            )
            secondResponse = await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="scatter-2",
                    scatter=opnet_substrate_pb2.OpNetSubstrateScatterRequest(
                        connection_id="producer-1",
                    ),
                ),
                operationName="scatter",
            )

        self.assertEqual(
            firstResponse.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(
            secondResponse.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )


class OpNetSubstrateSyncClientAmbiguousRetryTest(unittest.IsolatedAsyncioTestCase):
    """Completing ambiguous retries idempotently.

    An attempt that fails after its request reached the wire leaves an unknown
    outcome: the server may already have applied it. Because the retry loop
    reuses one request object, a later ALREADY_EXISTS for that same identity is
    the delayed answer to the earlier attempt rather than a caller collision.
    """

    @staticmethod
    def _buildClient(*, maxRedirectHops: int = 4) -> OpNetSubstrateSyncClient:
        return OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                maxRedirectHops=maxRedirectHops,
            )
        )

    @staticmethod
    def _buildResult(code: int, message: str = ""):
        return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
            result=opnet_substrate_pb2.OpNetSubstrateResult(code=code, message=message)
        )

    async def test_lostSuccessResponseThenDuplicateCompletesTheCall(self) -> None:
        client = self._buildClient()
        observedRequestIds: list[str] = []
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            observedRequestIds.append(request.request_id)
            if callCount == 1:
                # The scatter reached the server and committed, but the response was
                # lost on the way back.
                raise _AmbiguousTransportError(
                    "substrate DataPlaneStream timed out after 1000ms"
                )
            return self._buildResult(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                "message_id already exists",
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-1"),
            operationName="scatter",
            duplicateConfirmsCommit=True,
        )

        self.assertEqual(
            response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
        )
        self.assertEqual(callCount, 2)
        # Request IDs are stable across the retry, which is what makes the
        # duplicate attributable to this caller's own earlier attempt.
        self.assertEqual(observedRequestIds, ["req-1", "req-1"])

    async def test_firstAttemptDuplicateStaysVisible(self) -> None:
        client = self._buildClient()

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            return self._buildResult(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                "message_id already exists",
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-2"),
            operationName="scatter",
            duplicateConfirmsCommit=True,
        )

        # No ambiguous attempt preceded this, so the collision is real and must
        # not be rewritten into success.
        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
        )

    async def test_duplicateAfterUnambiguousFailureStaysVisible(self) -> None:
        client = self._buildClient()
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            if callCount == 1:
                # Connection refused: the request never reached the wire, so this
                # attempt cannot have committed anything.
                raise ConnectionRefusedError(111, "Connect call failed")
            return self._buildResult(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                "message_id already exists",
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-3"),
            operationName="scatter",
            duplicateConfirmsCommit=True,
        )

        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
        )
        self.assertEqual(callCount, 2)

    async def test_duplicateIsNotRewrittenForOperationsThatDidNotOptIn(self) -> None:
        client = self._buildClient()
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            if callCount == 1:
                raise _AmbiguousTransportError("substrate DataPlaneStream transport error")
            return self._buildResult(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                "already exists",
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-4"),
            operationName="ack",
        )

        # ack carries no commit information in a duplicate, so it is left alone.
        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
        )

    async def test_ambiguousFailuresKeepRetryingWithinBudget(self) -> None:
        client = self._buildClient(maxRedirectHops=4)
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            if callCount < 3:
                raise _AmbiguousTransportError("substrate DataPlaneStream timed out after 1000ms")
            return self._buildResult(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-5"),
            operationName="scatter",
            duplicateConfirmsCommit=True,
        )

        self.assertEqual(
            response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
        )
        self.assertEqual(callCount, 3)

    async def test_exhaustedBudgetAfterAmbiguityRaisesOutcomeUnknown(self) -> None:
        client = self._buildClient(maxRedirectHops=2)

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            raise _AmbiguousTransportError("substrate DataPlaneStream timed out after 1000ms")

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        with self.assertRaises(OutcomeUnknownError) as raised:
            await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-6"),
                operationName="scatter",
                duplicateConfirmsCommit=True,
            )
        self.assertIn("outcome unknown", str(raised.exception))
        self.assertIn("req-6", str(raised.exception))

    async def test_exhaustedBudgetWithoutAmbiguityKeepsRetryableError(self) -> None:
        client = self._buildClient(maxRedirectHops=2)

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            raise ConnectionRefusedError(111, "Connect call failed")

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        # Nothing ever reached the wire, so this is a known failure, not an
        # unknown outcome. The pre-existing error contract is unchanged.
        with self.assertRaises(_RetryableTransportError) as raised:
            await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-7"),
                operationName="scatter",
                duplicateConfirmsCommit=True,
            )
        self.assertNotIsInstance(raised.exception, OutcomeUnknownError)

    async def test_exhaustedBudgetOfUnavailableResultsRaisesRetryableTransportError(self) -> None:
        """A fenced refusal (substrate design section 14.1) on every hop of an
        unkeyed call ends as exactly the retryable transport error, which the
        gateway answers 503, not as an unresolved redirect."""
        client = self._buildClient(maxRedirectHops=2)
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            return self._buildResult(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
                _MUTATION_FENCED_MESSAGE,
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        with self.assertRaises(RetryableTransportError) as raised:
            await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-u1"),
                operationName="enqueue",
            )
        self.assertIs(type(raised.exception), RetryableTransportError)
        self.assertIn(_MUTATION_FENCED_MESSAGE, str(raised.exception))
        self.assertEqual(callCount, 2)

    async def test_exhaustedBudgetOfUnavailableResultsAfterAmbiguityRaisesOutcomeUnknown(self) -> None:
        client = self._buildClient(maxRedirectHops=2)
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            if callCount == 1:
                raise _AmbiguousTransportError("substrate DataPlaneStream closed after send")
            return self._buildResult(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
                _MUTATION_FENCED_MESSAGE,
            )

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        with self.assertRaises(OutcomeUnknownError) as raised:
            await client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-u2"),
                operationName="enqueue",
            )
        self.assertIs(type(raised.exception), OutcomeUnknownError)
        self.assertEqual(callCount, 2)

    async def test_redirectPreservesRequestIdAndLeaderCorrection(self) -> None:
        client = self._buildClient()
        observed: list[tuple[str, str]] = []

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del rpcTimeoutMs
            observed.append((target, request.request_id))
            if len(observed) == 1:
                return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    redirect=opnet_substrate_pb2.RedirectMessage(
                        target="tcp://127.0.0.1:30072"
                    )
                )
            return self._buildResult(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-8"),
            operationName="scatter",
            duplicateConfirmsCommit=True,
        )

        self.assertEqual(
            response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
        )
        # The stale-leader correction still happens, and the request identity is
        # untouched by it.
        self.assertEqual([requestId for _target, requestId in observed], ["req-8", "req-8"])
        self.assertEqual(observed[1][0], "tcp://127.0.0.1:30072")
        self.assertEqual(client.getLeaderHint(), "tcp://127.0.0.1:30072")

    async def test_postSendFailureIsClassifiedAmbiguous(self) -> None:
        # A failure raised after the request bytes are handed to the stream must
        # be reported as ambiguous, and one raised before must not.
        self.assertTrue(
            OpNetSubstrateSyncClient._isAmbiguousTransportException(
                _AmbiguousTransportError("post-send")
            )
        )
        self.assertFalse(
            OpNetSubstrateSyncClient._isAmbiguousTransportException(
                _RetryableTransportError("pre-send")
            )
        )
        # Ambiguous failures remain retryable, so the budget still applies.
        self.assertTrue(
            OpNetSubstrateSyncClient._isRetryableTransportException(
                _AmbiguousTransportError("post-send")
            )
        )

    async def test_closedSessionFailureIsRetryable(self) -> None:
        # Regression: the retryable-message heuristic tested for the literal
        # "SESSION CLOSED" while the raised message reads "session is closed",
        # so a recycled session was classified non-retryable. Under Raft fault
        # injection that surfaced to callers as
        # "scatter non-retryable transport failure ... session is closed" and killed
        # the gather worker, taking every pending call with it. The guard is a
        # pre-send check, so the request never reached the server and retrying is
        # unambiguously safe.
        closedSessionError = _RetryableSessionRecycleError(
            "substrate DataPlaneStream session is closed"
        )
        self.assertTrue(
            OpNetSubstrateSyncClient._isRetryableTransportException(closedSessionError)
        )
        # Not ambiguous: nothing was sent, so a later duplicate is a real
        # collision rather than commit confirmation.
        self.assertFalse(
            OpNetSubstrateSyncClient._isAmbiguousTransportException(closedSessionError)
        )
        # The message heuristic also matches now, so an equivalent error raised
        # as a plain RuntimeError elsewhere is still classified correctly.
        self.assertTrue(
            OpNetSubstrateSyncClient._isRetryableTransportException(
                RuntimeError("substrate DataPlaneStream session is closed")
            )
        )

    async def test_closedSessionIsRetriedRatherThanSurfaced(self) -> None:
        client = self._buildClient()
        callCount = 0

        async def _async_fakeDataPlaneCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del target, request, rpcTimeoutMs
            nonlocal callCount
            callCount += 1
            if callCount == 1:
                raise _RetryableSessionRecycleError(
                    "substrate DataPlaneStream session is closed"
                )
            return self._buildResult(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

        client._async_dataPlaneCallOnce = _async_fakeDataPlaneCallOnce  # type: ignore[assignment]
        response = await client._async_dataPlaneCallWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(request_id="req-9"),
            operationName="scatter",
            duplicateConfirmsCommit=True,
        )
        self.assertEqual(
            response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
        )
        self.assertEqual(callCount, 2)


    async def test_scatterOptsIntoDuplicateConfirmation(self) -> None:
        client = self._buildClient()
        observedFlags: list[bool] = []

        async def _async_fakeCallWithRedirects(
            *,
            request,
            operationName,
            duplicateConfirmsCommit=False,
            deadlineTsUnixMs=0,
        ):  # type: ignore[no-untyped-def]
            del request
            self.assertEqual(deadlineTsUnixMs, 1000)
            observedFlags.append(duplicateConfirmsCommit)
            self.assertEqual(operationName, "scatter")
            return self._buildResult(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

        client._async_dataPlaneCallWithRedirects = _async_fakeCallWithRedirects  # type: ignore[assignment]
        await client._async_scatter(
            childQueueMessage=queue_common_pb2.QueueMessage(
                message_id=str(uuid.uuid4()), payload=b"child", trace_id=str(uuid.uuid4())
            ),
            masterContextMessage=queue_common_pb2.QueueMessage(
                message_id=str(uuid.uuid4()), payload=b"master", trace_id=str(uuid.uuid4())
            ),
            subportName="sync",
            timeoutMillisOverride=1000,
            deadlineTsUnixMs=1000,
        )
        self.assertEqual(observedFlags, [True])

    async def test_scatterReceiptDuplicateCompletesSuccessfully(self) -> None:
        client = self._buildClient()

        async def _async_fakeCallWithRedirects(
            *,
            request,
            operationName,
            duplicateConfirmsCommit=False,
            deadlineTsUnixMs=0,
        ):  # type: ignore[no-untyped-def]
            del request
            self.assertEqual(operationName, "scatter")
            self.assertTrue(duplicateConfirmsCommit)
            self.assertEqual(deadlineTsUnixMs, 1000)
            return self._buildResult(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                "scatter already accepted for scatterer_key=job-1:scatterer-1 "
                "master_message_id=master-1",
            )

        client._async_dataPlaneCallWithRedirects = (  # type: ignore[method-assign]
            _async_fakeCallWithRedirects
        )

        await client._async_scatter(
            childQueueMessage=queue_common_pb2.QueueMessage(
                message_id="child-1", payload=b"child", trace_id="trace-1"
            ),
            masterContextMessage=queue_common_pb2.QueueMessage(
                message_id="master-1", payload=b"master", trace_id="trace-1"
            ),
            subportName="sync",
            timeoutMillisOverride=1000,
            deadlineTsUnixMs=1000,
        )


class _UnansweringSubstrateNode(opnet_substrate_grpc.OpNetSubstrateNodeServiceBase):
    """A substrate node whose DataPlaneStream accepts the hello, then receives
    one request and never answers it.

    With `dropAfterRequest` the handler returns right after receiving the
    request, so the client's reader sees the stream end without a response;
    with `failAfterRequest` the handler raises that gRPC error instead, which
    terminates the stream;
    otherwise it holds the stream open until the test releases it.
    """

    def __init__(
        self,
        *,
        dropAfterRequest: bool,
        failAfterRequest: GRPCError | None = None,
    ) -> None:
        self._dropAfterRequest = dropAfterRequest
        self._failAfterRequest = failAfterRequest
        self.receivedRequestIds: list[str] = []
        self.requestReceived = asyncio.Event()
        self.release = asyncio.Event()

    async def DataPlaneStream(self, stream) -> None:  # type: ignore[no-untyped-def]
        hello = await stream.recv_message()
        await stream.send_message(
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                request_id=hello.request_id,
                hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloResponse(),
            )
        )
        request = await stream.recv_message()
        if request is None:
            return
        self.receivedRequestIds.append(request.request_id)
        self.requestReceived.set()
        if self._failAfterRequest is not None:
            raise self._failAfterRequest
        if self._dropAfterRequest:
            return
        await self.release.wait()

    async def _async_unimplemented(self, stream) -> None:  # type: ignore[no-untyped-def]
        del stream
        raise GRPCError(Status.UNIMPLEMENTED, "not served by this test node")

    async def AddProducer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AddConsumer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AddScatterer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AddGatherer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def DeleteConnection(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AttachKv(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def CheckpointReplica(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def GetReplicaStatus(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)


class DataPlaneStreamCloseAfterSendTest(unittest.IsolatedAsyncioTestCase):
    """A session closed under a request that already reached the wire.

    The server may have applied that request, so the attempt's outcome is
    unknown. Every close path fails the pending future through
    `_async_failPending`; these tests drive a real grpclib DataPlaneStream over
    UDS and check that the failure the caller sees is ambiguous, while a request
    refused before it was sent (by `_async_ensureStarted`'s closed check, or by
    the closed check taken under the send lock) stays a known, non-ambiguous
    failure.
    """

    async def asyncSetUp(self) -> None:
        self._servers: list[Server] = []
        self._socketPaths: list[str] = []
        self._sessions: list[_DataPlaneStreamSession] = []
        self._clients: list[OpNetSubstrateSyncClient] = []

    async def asyncTearDown(self) -> None:
        for client in self._clients:
            await client.async_close()
        for session in self._sessions:
            await session.async_close(reason="test cleanup")
        for server in self._servers:
            server.close()
            await server.wait_closed()
        for path in self._socketPaths:
            if os.path.exists(path):
                os.unlink(path)

    async def _async_serve(self, node: _UnansweringSubstrateNode) -> str:
        path = os.path.join(tempfile.gettempdir(), f"sync-client-{uuid.uuid4().hex}.sock")
        server = Server([node])
        await NetTarget.parseTarget(f"unix://{path}").withUdsMode(0o600).async_bindGrpclibServer(server)
        self._servers.append(server)
        self._socketPaths.append(path)
        return f"unix://{path}"

    def _buildSession(self, target: str) -> _DataPlaneStreamSession:
        session = _DataPlaneStreamSession(
            target=target,
            caCertPath="",
            closeTimeoutSeconds=1.0,
            inFlightStallRecycleSeconds=30.0,
            idleRecycleSeconds=0.0,
        )
        self._sessions.append(session)
        return session

    @staticmethod
    def _buildRequest(requestId: str) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest:
        return opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
            request_id=requestId,
            ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                connection_id="consumer-1",
                message_id="message-1",
            ),
        )

    async def test_readerFailureAfterSendRaisesAmbiguousTransportError(self) -> None:
        node = _UnansweringSubstrateNode(dropAfterRequest=True)
        target = await self._async_serve(node)
        session = self._buildSession(target)

        with self.assertRaises(_AmbiguousTransportError) as raised:
            await session.async_request(
                request=self._buildRequest("sent-then-dropped-1"),
                rpcTimeoutMs=60_000,
                canonicalReachableAddress=target,
            )

        self.assertEqual(node.receivedRequestIds, ["sent-then-dropped-1"])
        self.assertIn("sent-then-dropped-1", str(raised.exception))
        self.assertTrue(session.isClosed())

    async def test_recycleAfterSendRaisesAmbiguousTransportError(self) -> None:
        # A target switch recycles the session with a reason that
        # `_errorForCloseReason` maps to `_RetryableSessionRecycleError`; for a
        # request already on the wire that must still read as ambiguous.
        node = _UnansweringSubstrateNode(dropAfterRequest=False)
        target = await self._async_serve(node)
        session = self._buildSession(target)

        requestTask = asyncio.create_task(
            session.async_request(
                request=self._buildRequest("sent-then-recycled-1"),
                rpcTimeoutMs=60_000,
                canonicalReachableAddress=target,
            )
        )
        await asyncio.wait_for(node.requestReceived.wait(), timeout=60.0)
        await session.async_close(reason="target switch to unix:///elsewhere.sock")
        node.release.set()

        with self.assertRaises(_AmbiguousTransportError) as raised:
            await requestTask
        self.assertTrue(
            OpNetSubstrateSyncClient._isRetryableSessionRecycleException(raised.exception)
        )

    async def test_closedSessionBeforeSendStaysUnambiguous(self) -> None:
        """A request on an already-closed session is refused by
        `_async_ensureStarted`'s closed check, before `async_request` reaches
        the send lock. The in-lock refusal is covered by
        `test_closeWhileWaitingForSendLockStaysUnambiguous`."""
        node = _UnansweringSubstrateNode(dropAfterRequest=False)
        target = await self._async_serve(node)
        session = self._buildSession(target)
        await session._async_ensureStarted(timeoutSeconds=60.0, canonicalReachableAddress=target)
        await session.async_close(reason="target switch to unix:///elsewhere.sock")
        node.release.set()

        with self.assertRaises(_RetryableSessionRecycleError) as raised:
            await session.async_request(
                request=self._buildRequest("never-sent-1"),
                rpcTimeoutMs=60_000,
                canonicalReachableAddress=target,
            )

        self.assertFalse(
            OpNetSubstrateSyncClient._isAmbiguousTransportException(raised.exception)
        )
        self.assertEqual(node.receivedRequestIds, [])

    async def test_closeWhileWaitingForSendLockStaysUnambiguous(self) -> None:
        """The session closes after `_async_ensureStarted` passed but before the
        request took the send lock; the closed check under the lock refuses it
        unsent."""
        node = _UnansweringSubstrateNode(dropAfterRequest=False)
        target = await self._async_serve(node)
        session = self._buildSession(target)
        await session._async_ensureStarted(timeoutSeconds=60.0, canonicalReachableAddress=target)

        async with session._sendLock:
            requestTask = asyncio.create_task(
                session.async_request(
                    request=self._buildRequest("never-sent-2"),
                    rpcTimeoutMs=60_000,
                    canonicalReachableAddress=target,
                )
            )
            # Let the task pass `_async_ensureStarted` and block on the lock.
            for _ in range(3):
                await asyncio.sleep(0)
            self.assertFalse(requestTask.done())
            await session.async_close(reason="target switch to unix:///elsewhere.sock")
        node.release.set()

        with self.assertRaises(_RetryableSessionRecycleError) as raised:
            await requestTask

        self.assertFalse(
            OpNetSubstrateSyncClient._isAmbiguousTransportException(raised.exception)
        )
        self.assertEqual(node.receivedRequestIds, [])

    async def test_nonRetryableReaderFailureAfterSendRaisesAmbiguousTransportError(self) -> None:
        # The server's handler fails with a non-retryable status after the
        # request arrived, terminating the stream. The reader wraps that failure
        # into a plain RuntimeError, which is not retryable, yet the server may
        # have applied the request.
        node = _UnansweringSubstrateNode(
            dropAfterRequest=False,
            failAfterRequest=GRPCError(Status.FAILED_PRECONDITION, "rejected after receipt"),
        )
        target = await self._async_serve(node)
        session = self._buildSession(target)

        with self.assertRaises(_AmbiguousTransportError) as raised:
            await session.async_request(
                request=self._buildRequest("sent-then-failed-1"),
                rpcTimeoutMs=60_000,
                canonicalReachableAddress=target,
            )

        self.assertEqual(node.receivedRequestIds, ["sent-then-failed-1"])
        cause = raised.exception.__cause__
        self.assertIs(type(cause), RuntimeError)
        self.assertFalse(OpNetSubstrateSyncClient._isRetryableTransportException(cause))
        self.assertIn("reader failure", str(cause))

    async def test_clientCloseUnderSentScatterRaisesOutcomeUnknown(self) -> None:
        # The client is closed while a scatter is on the wire: the pending request
        # fails as ambiguous, and the next attempt is refused because the client
        # is closed. That refusal does not make the scatter's outcome known.
        node = _UnansweringSubstrateNode(dropAfterRequest=False)
        target = await self._async_serve(node)
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=target,
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                maxRedirectHops=3,
            )
        )
        self._clients.append(client)

        scatterTask = asyncio.create_task(
            client._async_scatter(
                childQueueMessage=queue_common_pb2.QueueMessage(
                    message_id="child-1",
                    trace_id="trace-1",
                ),
                masterContextMessage=queue_common_pb2.QueueMessage(
                    message_id="master-1",
                    trace_id="trace-1",
                ),
                subportName="sync",
                timeoutMillisOverride=60_000,
                deadlineTsUnixMs=int(time.time() * 1000) + 60_000,
            )
        )
        await asyncio.wait_for(node.requestReceived.wait(), timeout=60.0)
        await client.async_close()
        node.release.set()

        with self.assertRaises(OutcomeUnknownError) as raised:
            await scatterTask
        self.assertIn("non-retryable", str(raised.exception))
        self.assertEqual(len(node.receivedRequestIds), 1)

    async def test_exhaustedBudgetAfterDroppedStreamsRaisesOutcomeUnknown(self) -> None:
        node = _UnansweringSubstrateNode(dropAfterRequest=True)
        target = await self._async_serve(node)
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=target,
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                maxRedirectHops=2,
            )
        )
        self._clients.append(client)

        with self.assertRaises(OutcomeUnknownError) as raised:
            await client._async_dataPlaneCallWithRedirects(
                request=self._buildRequest("scatter-dropped-1"),
                operationName="scatter",
                duplicateConfirmsCommit=True,
            )

        # Both attempts reached the server, so neither is a known failure.
        self.assertEqual(node.receivedRequestIds, ["scatter-dropped-1", "scatter-dropped-1"])
        self.assertIn("scatter-dropped-1", str(raised.exception))


class _AnsweringSubstrateNode(opnet_substrate_grpc.OpNetSubstrateNodeServiceBase):
    """A substrate node whose DataPlaneStream accepts the hello, then answers
    every request with OK. It records how many streams were opened and the ack
    message IDs it received, so a test can tell a recycle and a resend apart
    from one request on one stream."""

    def __init__(self) -> None:
        self.streamsOpened = 0
        self.receivedAckMessageIds: list[str] = []

    async def DataPlaneStream(self, stream) -> None:  # type: ignore[no-untyped-def]
        self.streamsOpened += 1
        hello = await stream.recv_message()
        await stream.send_message(
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                request_id=hello.request_id,
                hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloResponse(),
            )
        )
        while True:
            request = await stream.recv_message()
            if request is None:
                return
            self.receivedAckMessageIds.append(request.ack.message_id)
            await stream.send_message(
                opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    request_id=request.request_id,
                    result=opnet_substrate_pb2.OpNetSubstrateResult(
                        code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                    ),
                )
            )

    async def _async_unimplemented(self, stream) -> None:  # type: ignore[no-untyped-def]
        del stream
        raise GRPCError(Status.UNIMPLEMENTED, "not served by this test node")

    async def AddProducer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AddConsumer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AddScatterer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AddGatherer(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def DeleteConnection(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def AttachKv(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def CheckpointReplica(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)

    async def GetReplicaStatus(self, stream) -> None:  # type: ignore[no-untyped-def]
        await self._async_unimplemented(stream)


class _HeldSendStream:
    """Wraps a real grpclib DataPlaneStream and holds the first outgoing message
    until the test releases it, so the test can act while that send is in
    progress. Later messages and every other stream operation go to the real
    stream unchanged."""

    def __init__(self, *, stream) -> None:  # type: ignore[no-untyped-def]
        self._stream = stream
        self._held = False
        self.sendHeld = asyncio.Event()
        self.releaseSend = asyncio.Event()

    async def send_message(self, message, **kwargs):  # type: ignore[no-untyped-def]
        if not self._held:
            self._held = True
            self.sendHeld.set()
            await self.releaseSend.wait()
        return await self._stream.send_message(message, **kwargs)

    def __getattr__(self, name: str):  # type: ignore[no-untyped-def]
        return getattr(self._stream, name)


class DataPlaneStreamStallWatchdogTest(unittest.IsolatedAsyncioTestCase):
    """The in-flight stall watchdog measures from when work starts.

    On an idle session the last progress is the last response. A request sent
    after an idle gap longer than the stall threshold must not be read as
    stalled while its send is still in progress; recycling there makes the
    request's outcome unknown and resends it. These tests drive the real client
    and its real session, reader and watchdog over a real grpclib server on UDS.
    """

    # Far above anything the held send and the UDS answer take, so a loaded
    # runner cannot reach it with the fix in place.
    _STALL_THRESHOLD_SECONDS = 60.0
    # How far the session's last progress is moved back: past the threshold,
    # standing in for an idle gap that long without waiting it out.
    _IDLE_AGE_SECONDS = 2 * _STALL_THRESHOLD_SECONDS
    # Keeps the send held across several watchdog polls (0.25 s each), so a
    # watchdog that read the idle gap as a stall would recycle during it.
    _HOLD_SECONDS = 1.0
    # Bounds each wait so a regression that hangs fails the test rather than
    # the target timeout.
    _CALL_TIMEOUT_SECONDS = 60.0

    async def asyncSetUp(self) -> None:
        self._servers: list[Server] = []
        self._socketPaths: list[str] = []
        self._clients: list[OpNetSubstrateSyncClient] = []

    async def asyncTearDown(self) -> None:
        for client in self._clients:
            await client.async_close()
        for server in self._servers:
            server.close()
            await server.wait_closed()
        for path in self._socketPaths:
            if os.path.exists(path):
                os.unlink(path)

    async def _async_serve(self, node: _AnsweringSubstrateNode) -> str:
        path = os.path.join(tempfile.gettempdir(), f"sync-client-{uuid.uuid4().hex}.sock")
        server = Server([node])
        await NetTarget.parseTarget(f"unix://{path}").withUdsMode(0o600).async_bindGrpclibServer(server)
        self._servers.append(server)
        self._socketPaths.append(path)
        return f"unix://{path}"

    async def test_slowSendAfterIdleGapIsNotRecycledAsStall(self) -> None:
        node = _AnsweringSubstrateNode()
        target = await self._async_serve(node)
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=target,
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                inFlightStallRecycleSeconds=self._STALL_THRESHOLD_SECONDS,
            )
        )
        self._clients.append(client)

        await client._async_ackMessage(messageId="message-before-idle")
        session = client._dataPlaneSession
        self.assertIsNotNone(session)
        assert session is not None

        # Idle past the stall threshold: the session's last progress, the
        # warm-up response, is now older than the threshold. Idle recycle is
        # off by default, so the idle session itself stays open.
        session._lastProgressMono -= self._IDLE_AGE_SECONDS
        heldStream = _HeldSendStream(stream=session._stream)
        session._stream = heldStream

        call = asyncio.create_task(
            client._async_ackMessage(messageId="message-after-idle")
        )
        await asyncio.wait_for(heldStream.sendHeld.wait(), timeout=self._CALL_TIMEOUT_SECONDS)
        # Several watchdog polls run while the request is in flight and its
        # send is held.
        await asyncio.sleep(self._HOLD_SECONDS)
        heldStream.releaseSend.set()
        await asyncio.wait_for(call, timeout=self._CALL_TIMEOUT_SECONDS)

        self.assertIs(client._dataPlaneSession, session)
        self.assertFalse(session.isClosed())
        self.assertEqual(node.streamsOpened, 1)
        self.assertEqual(
            node.receivedAckMessageIds,
            ["message-before-idle", "message-after-idle"],
        )


class DataPlaneStreamClosedDuringSendTest(unittest.IsolatedAsyncioTestCase):
    """A session closed while a request's send is in progress ends the stream
    under that send. The send then fails with grpclib's "Stream is ended"; the
    request never reached the server, so the call retries it on a fresh stream
    instead of failing. Drives the real client, session, reader and watchdog
    over a real grpclib server on UDS."""

    # Bounds the whole call so a regression that hangs fails the test rather
    # than the target timeout.
    _CALL_TIMEOUT_SECONDS = 60.0

    async def asyncSetUp(self) -> None:
        self._servers: list[Server] = []
        self._socketPaths: list[str] = []
        self._clients: list[OpNetSubstrateSyncClient] = []

    async def asyncTearDown(self) -> None:
        for client in self._clients:
            await client.async_close()
        for server in self._servers:
            server.close()
            await server.wait_closed()
        for path in self._socketPaths:
            if os.path.exists(path):
                os.unlink(path)

    async def _async_serve(self, node: _AnsweringSubstrateNode) -> str:
        path = os.path.join(tempfile.gettempdir(), f"sync-client-{uuid.uuid4().hex}.sock")
        server = Server([node])
        await NetTarget.parseTarget(f"unix://{path}").withUdsMode(0o600).async_bindGrpclibServer(server)
        self._servers.append(server)
        self._socketPaths.append(path)
        return f"unix://{path}"

    async def test_sessionClosedDuringSendRetriesOnNewStream(self) -> None:
        node = _AnsweringSubstrateNode()
        target = await self._async_serve(node)
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=target,
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        self._clients.append(client)

        await client._async_ackMessage(messageId="message-warm-up")
        session = client._dataPlaneSession
        self.assertIsNotNone(session)
        assert session is not None
        heldStream = _HeldSendStream(stream=session._stream)
        session._stream = heldStream

        call = asyncio.create_task(
            client._async_ackMessage(messageId="message-during-close")
        )
        await asyncio.wait_for(heldStream.sendHeld.wait(), timeout=self._CALL_TIMEOUT_SECONDS)
        # The watchdog's recycle, run while the send is held.
        await session.async_close(reason="in-flight stall")
        heldStream.releaseSend.set()
        await asyncio.wait_for(call, timeout=self._CALL_TIMEOUT_SECONDS)

        self.assertTrue(session.isClosed())
        self.assertIsNot(client._dataPlaneSession, session)
        self.assertEqual(node.streamsOpened, 2)
        self.assertEqual(
            node.receivedAckMessageIds,
            ["message-warm-up", "message-during-close"],
        )


class _DeadReplicaEndpoint:
    """A replica that is gone: its address still accepts a connection and
    drops it at once, before any HTTP/2 exchange, as a deleted leader pod's
    address can while its endpoint lingers. `connectionsAccepted` counts how
    often a client tried it."""

    def __init__(self, *, recoveredNode: "_AnsweringSubstrateNode | None" = None) -> None:
        """With `recoveredNode`, the replica comes back after its first dropped
        connection: that node serves its address from then on. The swap is
        done before the drop is seen, so no later attempt can race it."""

        self.connectionsAccepted = 0
        self._recoveredNode = recoveredNode
        self._server: asyncio.AbstractServer | None = None
        self._recoveredServer: Server | None = None

    async def async_start(self, path: str) -> None:
        async def _async_dropConnection(reader, writer) -> None:  # type: ignore[no-untyped-def]
            del reader
            self.connectionsAccepted += 1
            if self._recoveredNode is not None and self._recoveredServer is None:
                assert self._server is not None
                self._server.close()
                if os.path.exists(path):
                    os.unlink(path)
                self._recoveredServer = Server([self._recoveredNode])
                await NetTarget.parseTarget(f"unix://{path}").withUdsMode(
                    0o600
                ).async_bindGrpclibServer(self._recoveredServer)
            writer.close()

        self._server = await asyncio.start_unix_server(_async_dropConnection, path=path)

    async def async_close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        if self._recoveredServer is not None:
            self._recoveredServer.close()
            await self._recoveredServer.wait_closed()


class _RedirectingSubstrateNode(_AnsweringSubstrateNode):
    """A follower that answers the hello, then redirects every request to
    `redirectTarget`, as a replica still replaying after a leader change can
    name the leader that just died."""

    def __init__(self, *, redirectTarget: str, answerAfterRedirects: int | None = None) -> None:
        """With `answerAfterRedirects`, the follower becomes the leader after
        that many redirects and answers OK from then on."""

        super().__init__()
        self._redirectTarget = redirectTarget
        self._answerAfterRedirects = answerAfterRedirects
        self.redirectedRequestIds: list[str] = []

    async def DataPlaneStream(self, stream) -> None:  # type: ignore[no-untyped-def]
        self.streamsOpened += 1
        hello = await stream.recv_message()
        await stream.send_message(
            opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                request_id=hello.request_id,
                hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloResponse(),
            )
        )
        while True:
            request = await stream.recv_message()
            if request is None:
                return
            if (
                self._answerAfterRedirects is not None
                and len(self.redirectedRequestIds) >= self._answerAfterRedirects
            ):
                self.receivedAckMessageIds.append(request.ack.message_id)
                await stream.send_message(
                    opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                        request_id=request.request_id,
                        result=opnet_substrate_pb2.OpNetSubstrateResult(
                            code=opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                        ),
                    )
                )
                continue
            self.redirectedRequestIds.append(request.request_id)
            await stream.send_message(
                opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
                    request_id=request.request_id,
                    redirect=opnet_substrate_pb2.RedirectMessage(
                        target=self._redirectTarget,
                    ),
                )
            )


class _BlackholeListener:
    """A UDS address that accepts connections and never says a word.

    The stand-in for a dead replica's Service address, which on GKE drops the
    SYN: a client that dials it waits until its own deadline. It counts the
    connections it accepted, so a test can tell whether a client dialled it.
    """

    def __init__(self, path: str) -> None:
        self._path = path
        self._server: asyncio.AbstractServer | None = None
        self._release = asyncio.Event()
        self.connectionsAccepted = 0

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(self._async_handle, path=self._path)

    async def _async_handle(self, reader, writer) -> None:  # type: ignore[no-untyped-def]
        del reader
        self.connectionsAccepted += 1
        await self._release.wait()
        writer.close()

    async def async_close(self) -> None:
        self._release.set()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()


class _KillableSubstrateNode(_AnsweringSubstrateNode):
    """An answering node whose open streams all end when it is killed, as a
    replica's do when its process exits."""

    def __init__(self) -> None:
        super().__init__()
        self.killed = asyncio.Event()

    async def DataPlaneStream(self, stream) -> None:  # type: ignore[no-untyped-def]
        serving = asyncio.ensure_future(super().DataPlaneStream(stream))
        killed = asyncio.ensure_future(self.killed.wait())
        try:
            await asyncio.wait({serving, killed}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (serving, killed):
                if not task.done():
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
        if self.killed.is_set():
            raise GRPCError(Status.UNAVAILABLE, "replica process exited")


class DataPlaneLeaderFailoverTest(unittest.IsolatedAsyncioTestCase):
    """After a leader dies, calls find the new leader and stay there.

    Real UDS endpoints stand in for the replicas: one is gone (it drops every
    connection), one is a follower that redirects to
    the dead one, and one is the new leader that answers. Each test drives the
    client's real data-plane path (`_async_ackMessage` through
    `_async_dataPlaneCallWithRedirects` and the real stream session).
    """

    # A hang guard for each call, not a timing assertion: every call here
    # completes in milliseconds when it works.
    _CALL_HANG_GUARD_SECONDS = 60.0

    async def asyncSetUp(self) -> None:
        self._servers: list[Server] = []
        self._deadEndpoints: list[_DeadReplicaEndpoint] = []
        self._blackholes: list[_BlackholeListener] = []
        self._serverByPath: dict[str, Server] = {}
        self._socketPaths: list[str] = []
        self._clients: list[OpNetSubstrateSyncClient] = []

    async def asyncTearDown(self) -> None:
        for client in self._clients:
            await client.async_close()
        for server in self._servers:
            server.close()
            await server.wait_closed()
        for endpoint in self._deadEndpoints:
            await endpoint.async_close()
        for blackhole in self._blackholes:
            await blackhole.async_close()
        for path in self._socketPaths:
            if os.path.exists(path):
                os.unlink(path)

    async def _async_serveDeadAt(
        self, path: str, *, recoveredNode: _AnsweringSubstrateNode | None = None
    ) -> _DeadReplicaEndpoint:
        endpoint = _DeadReplicaEndpoint(recoveredNode=recoveredNode)
        await endpoint.async_start(path)
        self._deadEndpoints.append(endpoint)
        self._socketPaths.append(path)
        return endpoint

    def _reserveTarget(self) -> tuple[str, str]:
        path = os.path.join(tempfile.gettempdir(), f"sync-client-{uuid.uuid4().hex}.sock")
        return path, f"unix://{path}"

    async def _async_serveAt(self, node: _AnsweringSubstrateNode, path: str) -> None:
        server = Server([node])
        await NetTarget.parseTarget(f"unix://{path}").withUdsMode(0o600).async_bindGrpclibServer(server)
        self._servers.append(server)
        self._serverByPath[path] = server
        self._socketPaths.append(path)

    async def _async_kill(
        self,
        *,
        node: _KillableSubstrateNode,
        path: str,
        client: OpNetSubstrateSyncClient,
    ) -> _BlackholeListener:
        """Kills the replica serving `path` and leaves a blackhole on its address.

        Its open streams end first, and the client's session to it sees that,
        as a client's does when the replica's process exits; then its address
        swallows every connection, as a deleted pod's Service address does.
        """

        node.killed.set()
        target = f"unix://{path}"

        async def _async_waitSessionClosed() -> None:
            while True:
                session = client._dataPlaneSession
                if session is None or session.target != target or session.isClosed():
                    return
                await asyncio.sleep(0.01)

        await asyncio.wait_for(_async_waitSessionClosed(), timeout=self._CALL_HANG_GUARD_SECONDS)
        server = self._serverByPath.pop(path)
        self._servers.remove(server)
        server.close()
        await server.wait_closed()
        if os.path.exists(path):
            os.unlink(path)
        blackhole = _BlackholeListener(path)
        await blackhole.async_start()
        self._blackholes.append(blackhole)
        return blackhole

    def _buildClient(self, *, nodeTargets: tuple[str, ...], **configFields) -> OpNetSubstrateSyncClient:  # type: ignore[no-untyped-def]
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=nodeTargets[0],
                nodeTargets=nodeTargets,
                producerHandle=str(uuid.uuid4()),
                returnConsumerHandle=str(uuid.uuid4()),
                returnQueueLinkRef="job-1/gatherer-1/sync",
                **configFields,
            )
        )
        self._clients.append(client)
        return client

    @staticmethod
    def _countRetryWaits(client: OpNetSubstrateSyncClient) -> list[int]:
        """Record the hop of every retry wait; the real wait still runs."""

        waitHops: list[int] = []
        realWait = client._async_waitForRetry

        async def _async_countedWait(*, hop: int, deadlineTsUnixMs: int) -> bool:
            waitHops.append(hop)
            return await realWait(hop=hop, deadlineTsUnixMs=deadlineTsUnixMs)

        client._async_waitForRetry = _async_countedWait  # type: ignore[assignment]
        return waitHops

    async def _async_ack(self, client: OpNetSubstrateSyncClient, messageId: str) -> None:
        await asyncio.wait_for(
            client._async_ackMessage(messageId=messageId),
            timeout=self._CALL_HANG_GUARD_SECONDS,
        )

    # The stream open deadline a live replica gets in these tests: one a loaded
    # CI host cannot run out of. Only a blackhole's open keeps the client's.
    _LIVE_REPLICA_OPEN_SECONDS = 60.0

    def _recordStreamOpens(
        self, client: OpNetSubstrateSyncClient
    ) -> tuple[list[tuple[str, float]], set[str]]:
        """Record the deadline each of `client`'s stream opens got, by target.

        The client builds its sessions as a subclass of the real one whose
        open records the deadline and then runs for real. An open of a target
        in the returned set (a blackhole) keeps the deadline the client gave
        it; any other open runs with `_LIVE_REPLICA_OPEN_SECONDS`, so a
        stalled host cannot time out a live replica's open.
        """

        opens: list[tuple[str, float]] = []
        blackholeTargets: set[str] = set()
        liveReplicaOpenSeconds = self._LIVE_REPLICA_OPEN_SECONDS

        class _RecordingSession(_DataPlaneStreamSession):
            async def _async_ensureStarted(  # type: ignore[no-untyped-def]
                self, *, timeoutSeconds: float, canonicalReachableAddress: str
            ):
                if not self._started and not self.isClosed():
                    opens.append((self.target, timeoutSeconds))
                    if self.target not in blackholeTargets:
                        timeoutSeconds = liveReplicaOpenSeconds
                return await super()._async_ensureStarted(
                    timeoutSeconds=timeoutSeconds,
                    canonicalReachableAddress=canonicalReachableAddress,
                )

        client._sessionFactory = _RecordingSession
        return opens, blackholeTargets

    async def test_deadLeaderCostsOneConnectDeadlineAndIsTriedLast(self) -> None:
        pathA, targetA = self._reserveTarget()
        pathB, targetB = self._reserveTarget()
        pathC, targetC = self._reserveTarget()
        nodeA = _KillableSubstrateNode()
        nodeB = _KillableSubstrateNode()
        nodeC = _KillableSubstrateNode()
        await self._async_serveAt(nodeA, pathA)
        await self._async_serveAt(nodeB, pathB)
        await self._async_serveAt(nodeC, pathC)
        # The default deadline, 1 s, against the 5 s operation timeout.
        client = self._buildClient(
            nodeTargets=(targetA, targetB, targetC), reconnectAttemptDeadlineMs=1_000
        )
        opens, blackholeTargets = self._recordStreamOpens(client)

        # A leads and answers.
        await self._async_ack(client, "before-a-died")
        self.assertEqual(nodeA.receivedAckMessageIds, ["before-a-died"])
        self.assertEqual(client.getLeaderHint(), targetA)

        # A dies. The next call's first attempt still goes to A, the leader
        # hint, and its open gets the connect deadline (1 s), not the 5 s
        # operation timeout it used to wait out; then B answers.
        blackholeA = await self._async_kill(node=nodeA, path=pathA, client=client)
        blackholeTargets.add(targetA)
        opens.clear()
        await self._async_ack(client, "after-a-died")
        self.assertEqual(opens[0], (targetA, 1.0))
        self.assertEqual([target for target, _ in opens], [targetA, targetB])
        self.assertEqual(blackholeA.connectionsAccepted, 1)
        self.assertEqual(nodeB.receivedAckMessageIds, ["after-a-died"])
        self.assertEqual(client.getLeaderHint(), targetB)

        # B dies too. Its call goes to B (the hint) first, then to C, not to
        # A: a replica that failed a moment ago is tried after every other.
        blackholeB = await self._async_kill(node=nodeB, path=pathB, client=client)
        blackholeTargets.add(targetB)
        opens.clear()
        await self._async_ack(client, "after-b-died")
        self.assertEqual(opens, [(targetB, 1.0), (targetC, 1.0)])
        self.assertEqual(blackholeB.connectionsAccepted, 1)
        self.assertEqual(blackholeA.connectionsAccepted, 1)
        self.assertEqual(nodeC.receivedAckMessageIds, ["after-b-died"])
        self.assertEqual(client.getLeaderHint(), targetC)

    async def test_failedTargetStaysLastLongerThanAnElection(self) -> None:
        # The default cool-down, 5 s for every shape, outlasts an election
        # (2.3-3.5 s measured on GKE): a replica that failed 3.5 s ago is
        # still tried after the others, and one that failed 5 s ago is not.
        targets = ("tcp://127.0.0.1:30062", "tcp://127.0.0.1:30063", "tcp://127.0.0.1:30064")
        client = self._buildClient(nodeTargets=targets)
        self.assertEqual(client._config.failedTargetCooldownMs, 5_000)
        now = [1_000.0]

        class FakeTime:
            @staticmethod
            def monotonic() -> float:
                return now[0]

        # Replaces the client module's own `time` name, not the process-wide
        # `time.monotonic` the running event loop reads too.
        with mock.patch(f"{OpNetSubstrateSyncClient.__module__}.time", FakeTime):
            client._noteTargetFailed(target=targets[0])
            self.assertEqual(client._orderedTargetsForAttempt(), (targets[1], targets[2], targets[0]))
            now[0] += 3.5
            self.assertEqual(client._orderedTargetsForAttempt(), (targets[1], targets[2], targets[0]))
            now[0] += 1.5
            self.assertEqual(client._orderedTargetsForAttempt(), targets)

    async def test_leaderHintIsDroppedWhenItsTargetFails(self) -> None:
        pathA, targetA = self._reserveTarget()
        pathB, targetB = self._reserveTarget()
        nodeA = _KillableSubstrateNode()
        nodeB = _KillableSubstrateNode()
        await self._async_serveAt(nodeA, pathA)
        await self._async_serveAt(nodeB, pathB)
        client = self._buildClient(nodeTargets=(targetA, targetB))
        await self._async_ack(client, "first")
        await self._async_kill(node=nodeA, path=pathA, client=client)

        hintsSeen: list[str] = []
        realCallOnce = client._async_dataPlaneCallOnce

        async def _async_recordingCallOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            hintsSeen.append(client.getLeaderHint())
            return await realCallOnce(target=target, request=request, rpcTimeoutMs=rpcTimeoutMs)

        client._async_dataPlaneCallOnce = _async_recordingCallOnce  # type: ignore[method-assign]
        await self._async_ack(client, "second")
        # The attempt on A ran under A's hint; the one after it ran with no
        # hint, A's having been dropped the moment A failed.
        self.assertEqual(hintsSeen, [targetA, ""])
        self.assertEqual(client.getLeaderHint(), targetB)

    async def test_answeringReplicaBecomesLeaderHintForLaterCalls(self) -> None:
        deadPath, deadTarget = self._reserveTarget()
        leaderPath, leaderTarget = self._reserveTarget()
        deadNode = await self._async_serveDeadAt(deadPath)
        leaderNode = _AnsweringSubstrateNode()
        await self._async_serveAt(leaderNode, leaderPath)
        # The hint starts at the replica that is gone, as it does for a client
        # whose leader was just killed.
        client = self._buildClient(nodeTargets=(deadTarget, leaderTarget))

        firstMessageId = str(uuid.uuid4())
        await self._async_ack(client, firstMessageId)
        self.assertEqual(deadNode.connectionsAccepted, 1)
        self.assertEqual(client.getLeaderHint(), leaderTarget)

        secondMessageId = str(uuid.uuid4())
        await self._async_ack(client, secondMessageId)
        # The second call starts at the replica that answered and never goes
        # back to the dead one.
        self.assertEqual(deadNode.connectionsAccepted, 1)
        self.assertEqual(
            leaderNode.receivedAckMessageIds, [firstMessageId, secondMessageId]
        )

    async def test_redirectBackToFailedTargetTriesTheOtherReplicaFirst(self) -> None:
        deadPath, deadTarget = self._reserveTarget()
        followerPath, followerTarget = self._reserveTarget()
        leaderPath, leaderTarget = self._reserveTarget()
        deadNode = await self._async_serveDeadAt(deadPath)
        followerNode = _RedirectingSubstrateNode(redirectTarget=deadTarget)
        leaderNode = _AnsweringSubstrateNode()
        await self._async_serveAt(followerNode, followerPath)
        await self._async_serveAt(leaderNode, leaderPath)
        client = self._buildClient(nodeTargets=(deadTarget, followerTarget, leaderTarget))

        messageId = str(uuid.uuid4())
        await self._async_ack(client, messageId)

        # The dead replica failed once; the follower's redirect back to it was
        # not followed, and the leader answered the same call.
        self.assertEqual(deadNode.connectionsAccepted, 1)
        self.assertEqual(len(followerNode.redirectedRequestIds), 1)
        self.assertEqual(leaderNode.receivedAckMessageIds, [messageId])
        self.assertEqual(client.getLeaderHint(), leaderTarget)

    async def test_followersConvergingOnTheDeadLeaderBackOffUntilOneLeads(self) -> None:
        deadPath, deadTarget = self._reserveTarget()
        firstFollowerPath, firstFollowerTarget = self._reserveTarget()
        secondFollowerPath, secondFollowerTarget = self._reserveTarget()
        deadNode = await self._async_serveDeadAt(deadPath)
        # F1 still names the dead leader once, then wins the election.
        firstFollower = _RedirectingSubstrateNode(
            redirectTarget=deadTarget, answerAfterRedirects=1
        )
        # F2 already names F1.
        secondFollower = _RedirectingSubstrateNode(redirectTarget=firstFollowerTarget)
        await self._async_serveAt(firstFollower, firstFollowerPath)
        await self._async_serveAt(secondFollower, secondFollowerPath)
        client = self._buildClient(
            nodeTargets=(deadTarget, firstFollowerTarget, secondFollowerTarget)
        )
        waitHops = self._countRetryWaits(client)

        messageId = str(uuid.uuid4())
        await self._async_ack(client, messageId)

        self.assertEqual(deadNode.connectionsAccepted, 1)
        self.assertEqual(len(firstFollower.redirectedRequestIds), 1)
        self.assertEqual(len(secondFollower.redirectedRequestIds), 1)
        self.assertEqual(firstFollower.receivedAckMessageIds, [messageId])
        self.assertEqual(client.getLeaderHint(), firstFollowerTarget)
        # Hop 0: D fails in transport. Hop 1: F1's redirect back to D is not
        # followed, and the call backs off before trying F2. Hop 2: F2 names
        # F1, already visited, so the cycle path backs off before F1 answers.
        self.assertEqual(waitHops, [0, 1, 2])

    async def test_failedTargetIsFollowedOnceEveryOtherReplicaPointsBack(self) -> None:
        deadPath, deadTarget = self._reserveTarget()
        followerPath, followerTarget = self._reserveTarget()
        # The "dead" leader was only restarting: after one dropped connection it
        # serves again.
        recoveredLeader = _AnsweringSubstrateNode()
        deadNode = await self._async_serveDeadAt(deadPath, recoveredNode=recoveredLeader)
        followerNode = _RedirectingSubstrateNode(redirectTarget=deadTarget)
        await self._async_serveAt(followerNode, followerPath)
        client = self._buildClient(nodeTargets=(deadTarget, followerTarget))

        messageId = str(uuid.uuid4())
        await self._async_ack(client, messageId)

        # The only other replica points back at the failed one, so the call
        # follows it and the recovered leader answers.
        self.assertEqual(deadNode.connectionsAccepted, 1)
        self.assertEqual(len(followerNode.redirectedRequestIds), 1)
        self.assertEqual(recoveredLeader.receivedAckMessageIds, [messageId])
        self.assertEqual(client.getLeaderHint(), deadTarget)


_KEYED_JOB_ID = "6f1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
_KEYED_MASTER_ID = "0b5c2a8e-7d6f-4e3a-9b1c-2d4e6f8a0b1c"
# The cross-language vector `state_machine:deterministic_capability_id_test`
# asserts in C++ for the same job and master id.
_KEYED_ROOT_ID = "316bfffb-0869-5042-b2d3-267323b68005"
_CALLEE_NAMESPACE_ID = "2f6b8c1a-3d4e-4f5a-9b6c-7d8e9f0a1b2c"
_CALL_QUEUE_ID = "4aa918e3-201e-5bfa-8def-e32e00027b43"
_KEYED_HANG_GUARD_SECONDS = 60.0
_KEYED_REPLY = SyncReply(
    payload=b"keyed-reply",
    payloadTypeUrl="type.googleapis.com/test.KeyedReply",
    payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
)


def _promiseResponse(**fields):  # type: ignore[no-untyped-def]
    return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
        promise=multi_queue_result_pb2.MultiQueuePromiseResult(**fields)
    )


def _resultResponse(code: int, message: str = ""):  # type: ignore[no-untyped-def]
    return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
        result=opnet_substrate_pb2.OpNetSubstrateResult(code=code, message=message)
    )


def _replyDelivery(*, masterMessageId: str, traceId: str, reply: SyncReply, gatherMessageId: str):  # type: ignore[no-untyped-def]
    """A gather delivery as the substrate hands the job's reply to the gateway."""
    return opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse(
        gather_delivery=opnet_substrate_pb2.OpNetSubstrateGatherDelivery(
            gather_message_id=gatherMessageId,
            master_message_context=queue_common_pb2.QueueMessage(
                message_id=masterMessageId,
                trace_id=traceId,
                payload=b"master",
            ),
            subport_messages=[
                opnet_substrate_pb2.OpNetSubstrateGatheredSubportMessage(
                    subport_name="sync",
                    message=queue_common_pb2.QueueMessage(
                        message_id=f"reply-{gatherMessageId}",
                        trace_id=traceId,
                        payload=opnet_types_pb2.OpNetMessage(
                            payload_type=opnet_types_pb2.OpNetPayloadType(
                                serialization_format=reply.payloadSerializationFormat,
                                type_url=reply.payloadTypeUrl,
                            ),
                            payload=reply.payload,
                        ).SerializeToString(),
                    ),
                )
            ],
        )
    )


class _FakeGatherSubstrate:
    """A return consumer's queue as the substrate's replicas share it.

    `ready` deliveries wait for a gather; a gather hands one out into
    `pending` until its ack. `nack_all` returns every pending delivery to
    ready. The dead target hands out the first ready delivery to a gather and
    loses the answer with its stream, as a leader killed between the commit
    and the answer does; after that it refuses every connection. The live
    target long-polls a gather until a delivery is ready, as the leader does
    while a hand-out sits under its lease.
    """

    def __init__(self, *, deadTarget: str) -> None:
        self._deadTarget = deadTarget
        self.ready: list[opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse] = []
        self.pending: dict[str, opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse] = {}
        self.operations: list[tuple[str, str, str]] = []
        self._changed = asyncio.Condition()
        self.ackGates: dict[str, asyncio.Event] = {}
        self.ackArrived: dict[str, asyncio.Event] = {}
        self.liveGathersByClient: dict[str, int] = {}
        self.liveGatherArrived = asyncio.Event()

    def bind(self, client: OpNetSubstrateSyncClient, *, name: str) -> None:
        async def _async_callOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            return await self._async_callOnce(
                clientName=name, target=target, request=request, rpcTimeoutMs=rpcTimeoutMs
            )

        client._async_dataPlaneCallOnce = _async_callOnce  # type: ignore[method-assign]

    async def _async_handOut(self) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse:
        delivery = self.ready.pop(0)
        self.pending[delivery.gather_delivery.gather_message_id] = delivery
        return delivery

    async def _async_callOnce(  # type: ignore[no-untyped-def]
        self, *, clientName: str, target: str, request, rpcTimeoutMs: int
    ):
        operation = request.WhichOneof("operation")
        self.operations.append((clientName, target, operation))
        if target == self._deadTarget:
            if operation == "gather" and self.ready:
                await self._async_handOut()
                raise _AmbiguousTransportError(
                    f"substrate DataPlaneStream closed after send request_id={request.request_id}: "
                    "connection lost"
                )
            raise _RetryableTransportError("substrate DataPlaneStream transport error: connection refused")
        if operation == "gather":
            self.liveGathersByClient[clientName] = self.liveGathersByClient.get(clientName, 0) + 1
            self.liveGatherArrived.set()
            async with self._changed:
                try:
                    await asyncio.wait_for(
                        self._changed.wait_for(lambda: bool(self.ready)), rpcTimeoutMs / 1000.0
                    )
                except TimeoutError:
                    return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND)
                return await self._async_handOut()
        if operation == "ack":
            messageId = request.ack.message_id
            self.ackArrived.setdefault(messageId, asyncio.Event()).set()
            gate = self.ackGates.get(messageId)
            if gate is not None:
                await gate.wait()
            self.pending.pop(messageId, None)
        elif operation == "nack_all":
            async with self._changed:
                self.ready.extend(self.pending.values())
                self.pending.clear()
                self._changed.notify_all()
        return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

    def release(self, delivery) -> None:  # type: ignore[no-untyped-def]
        self.ready.append(delivery)


class SyncClientFailoverRoutingTest(unittest.IsolatedAsyncioTestCase):
    """What a failed attempt does to the client's routing, and the open latency summary."""

    _TARGET_A = "tcp://127.0.0.1:30062"
    _TARGET_B = "tcp://127.0.0.1:30063"

    def _buildClient(self) -> OpNetSubstrateSyncClient:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=self._TARGET_A,
                nodeTargets=(self._TARGET_A, self._TARGET_B),
                producerHandle="producer-1",
                returnConsumerHandle=str(uuid.uuid4()),
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        self.addAsyncCleanup(client.async_close)
        return client

    async def _async_hintsAfterAnswerTimeoutOnA(
        self, *, deadlineTsUnixMs: int
    ) -> tuple[list[str], OpNetSubstrateSyncClient]:
        """A times out waiting for the answer; B answers. The hint each attempt saw."""

        client = self._buildClient()
        hintsSeen: list[str] = []

        async def _async_callOnce(*, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
            del request
            hintsSeen.append(client.getLeaderHint())
            if target == self._TARGET_A:
                raise _tagTimeoutPhase(
                    _AmbiguousTransportError(f"substrate DataPlaneStream timed out after {rpcTimeoutMs}ms"),
                    "answer",
                )
            return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

        client._async_dataPlaneCallOnce = _async_callOnce  # type: ignore[method-assign]
        await asyncio.wait_for(
            client._async_dataPlaneCallWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id="gather-1",
                    gather=opnet_substrate_pb2.OpNetSubstrateGatherRequest(connection_id="c"),
                ),
                operationName="gather",
                deadlineTsUnixMs=deadlineTsUnixMs,
            ),
            timeout=60.0,
        )
        return hintsSeen, client

    async def test_timeoutCutShortByTheCallersDeadlineKeepsTheHintAndStartsNoCoolDown(self) -> None:
        # The gather's own answer timeout is 35 s; this call has at most 30 s
        # left, so A's timeout says nothing about A.
        deadlineTsUnixMs = int(time.time() * 1000) + 30_000
        hintsSeen, client = await self._async_hintsAfterAnswerTimeoutOnA(
            deadlineTsUnixMs=deadlineTsUnixMs
        )
        self.assertEqual(hintsSeen, [self._TARGET_A, self._TARGET_A])
        self.assertFalse(client._isCoolingDown(target=self._TARGET_A))

    async def test_timeoutWithTheFullDeadlineDropsTheHintAndCoolsTheTargetDown(self) -> None:
        hintsSeen, client = await self._async_hintsAfterAnswerTimeoutOnA(deadlineTsUnixMs=0)
        self.assertEqual(hintsSeen, [self._TARGET_A, ""])
        self.assertTrue(client._isCoolingDown(target=self._TARGET_A))

    def test_aTimeoutCountsAgainstTheTargetOnlyWhenItsPhaseHadItsOwnDeadline(self) -> None:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=self._TARGET_A,
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                reconnectAttemptDeadlineMs=1_000,
            )
        )

        def _clipped(phase: str, rpcTimeoutMs: int, fullMs: int) -> bool:
            return client._isTimeoutCutShortByCallerDeadline(
                error=_tagTimeoutPhase(RuntimeError("timed out"), phase),
                rpcTimeoutMs=rpcTimeoutMs,
                fullAttemptRpcTimeoutMs=fullMs,
            )

        # The open's own deadline is the reconnect attempt deadline.
        self.assertTrue(_clipped("open", 400, 5_000))
        self.assertFalse(_clipped("open", 1_000, 5_000))
        self.assertFalse(_clipped("open", 4_000, 5_000))
        # The send's is the operation timeout, the answer's the attempt's own.
        self.assertTrue(_clipped("send", 4_000, 35_000))
        self.assertFalse(_clipped("send", 30_000, 35_000))
        self.assertTrue(_clipped("answer", 30_000, 35_000))
        self.assertFalse(_clipped("answer", 35_000, 35_000))
        # A failure that is not a timeout always counts.
        self.assertFalse(
            client._isTimeoutCutShortByCallerDeadline(
                error=RuntimeError("connection refused"), rpcTimeoutMs=10, fullAttemptRpcTimeoutMs=5_000
            )
        )

    def test_openLatencySummaryIsLoggedOncePerWindow(self) -> None:
        now = [100.0]
        recorder = _StreamOpenLatencyRecorder(deadlineMs=1_000, windowSeconds=60.0, clock=lambda: now[0])
        loggerName = "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client"
        with self.assertLogs(loggerName, level=logging.INFO) as captured:
            for elapsedMs in range(1, 101):
                recorder.recordOpen(elapsedSeconds=elapsedMs / 1000.0, succeeded=True)
            recorder.recordOpen(elapsedSeconds=3.0, succeeded=False)
            # Nothing before the window ends.
            logger = logging.getLogger(loggerName)
            logger.info("marker")
            now[0] += 60.0
            recorder.maybeFlush()
            # An empty window logs nothing; the close flushes a partial one.
            now[0] += 60.0
            recorder.maybeFlush()
            recorder.recordOpen(elapsedSeconds=0.2, succeeded=True)
            recorder.flush()
        lines = [line for line in captured.output if "open latency" in line or "marker" in line]
        self.assertEqual(len(lines), 3, lines)
        self.assertIn("marker", lines[0])
        self.assertIn(
            "opened=100 failed=1 p50_ms=50 p90_ms=90 p99_ms=99 max_ms=100 deadline_ms=1000", lines[1]
        )
        self.assertIn("opened=1 failed=0 p50_ms=200", lines[2])


class GatherReleaseAfterLostHandOutTest(unittest.IsolatedAsyncioTestCase):
    """A gather hand-out lost with a dead leader's stream comes back at once."""

    _DEAD = "tcp://127.0.0.1:30062"
    _LEADER = "tcp://127.0.0.1:30063"
    # A hang guard, not a timing assertion: with the release the reply arrives
    # in milliseconds; without it the hand-out waits for its lease and the
    # live gather long-polls 35 s.
    _HANG_GUARD_SECONDS = 30.0

    def _buildClient(self, *, consumerHandle: str, nodeTargets: tuple[str, ...]) -> OpNetSubstrateSyncClient:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=nodeTargets[0],
                nodeTargets=nodeTargets,
                producerHandle="producer-1",
                returnConsumerHandle=consumerHandle,
                returnQueueLinkRef="job-1/gatherer-1/sync",
            )
        )
        self.addAsyncCleanup(client.async_close)
        return client

    @staticmethod
    async def _async_awaitReply(client: OpNetSubstrateSyncClient, traceId: str) -> _PendingCall:
        pending = _PendingCall(event=asyncio.Event(), result=None, error=None, deadlineTsUnixMs=0)
        async with client._pendingLock:
            client._pendingByTraceId[traceId] = pending
        return pending

    @staticmethod
    def _delivery(traceId: str, gatherMessageId: str):  # type: ignore[no-untyped-def]
        return _replyDelivery(
            masterMessageId=f"master-{traceId}",
            traceId=traceId,
            reply=SyncReply(payload=traceId.encode(), payloadTypeUrl="type/x", payloadSerializationFormat=1),
            gatherMessageId=gatherMessageId,
        )

    async def test_handOutLostOnTheDeadLeaderIsRedeliveredRightAfterTheReconnect(self) -> None:
        substrate = _FakeGatherSubstrate(deadTarget=self._DEAD)
        client = self._buildClient(consumerHandle=str(uuid.uuid4()), nodeTargets=(self._DEAD, self._LEADER))
        substrate.bind(client, name="gateway")
        pending = await self._async_awaitReply(client, "trace-1")
        substrate.release(self._delivery("trace-1", "gather-1"))

        await client._async_ensureWorkerStarted()
        await asyncio.wait_for(pending.event.wait(), timeout=self._HANG_GUARD_SECONDS)
        await asyncio.wait_for(
            substrate.ackArrived.setdefault("gather-1", asyncio.Event()).wait(),
            timeout=self._HANG_GUARD_SECONDS,
        )

        self.assertIsNone(pending.error)
        assert pending.result is not None
        self.assertEqual(pending.result.payload, b"trace-1")
        # The hand-out was lost on the dead leader, the consumer released on
        # the new one before the next gather, which got it back; then acked.
        liveOperations = [op for _, target, op in substrate.operations if target == self._LEADER]
        self.assertEqual(liveOperations[:3], ["nack_all", "gather", "ack"])
        self.assertEqual(substrate.pending, {})

    async def test_noReleaseWhileAnotherGatherOnTheConsumerIsHeld(self) -> None:
        consumerHandle = str(uuid.uuid4())
        substrate = _FakeGatherSubstrate(deadTarget=self._DEAD)
        # The holder: its delivery is received and its ack has not completed.
        holder = self._buildClient(consumerHandle=consumerHandle, nodeTargets=(self._LEADER,))
        substrate.bind(holder, name="holder")
        substrate.ackGates["gather-held"] = asyncio.Event()
        heldPending = await self._async_awaitReply(holder, "trace-held")
        substrate.release(self._delivery("trace-held", "gather-held"))
        await holder._async_ensureWorkerStarted()
        await asyncio.wait_for(
            substrate.ackArrived.setdefault("gather-held", asyncio.Event()).wait(),
            timeout=self._HANG_GUARD_SECONDS,
        )
        self.assertEqual(_RETURN_CONSUMER_ACTIVITY.activeCount(consumerHandle), 1)

        # The other client of the consumer loses a hand-out on the dead leader.
        gateway = self._buildClient(consumerHandle=consumerHandle, nodeTargets=(self._DEAD, self._LEADER))
        substrate.bind(gateway, name="gateway")
        await self._async_awaitReply(gateway, "trace-lost")
        substrate.release(self._delivery("trace-lost", "gather-lost"))
        substrate.liveGatherArrived.clear()
        await gateway._async_ensureWorkerStarted()

        async def _async_gatewayGathersOnTheLeader() -> None:
            while substrate.liveGathersByClient.get("gateway", 0) == 0:
                substrate.liveGatherArrived.clear()
                await substrate.liveGatherArrived.wait()

        await asyncio.wait_for(_async_gatewayGathersOnTheLeader(), timeout=self._HANG_GUARD_SECONDS)
        # It gathered again without releasing: a release would have handed
        # the held delivery out a second time.
        self.assertIn(("gateway", self._DEAD, "gather"), substrate.operations)
        self.assertNotIn("nack_all", [op for _, _, op in substrate.operations])
        self.assertIn("gather-held", substrate.pending)
        self.assertTrue(gateway._gatherReleasePending)
        substrate.ackGates["gather-held"].set()
        await asyncio.wait_for(heldPending.event.wait(), timeout=self._HANG_GUARD_SECONDS)


class _FakeKeyedSubstrate:
    """The substrate leader's data-plane answers for keyed calls.

    It keeps what the state machine keeps for them: task-less Promise roots by
    the derived id (pending, a value, or an error, with their deadline), the
    scatter receipts by master id, and the gatherer's deliveries. Each answer
    follows Promise state design section 5: a replayed create reports the
    stored deadline, a fulfil over `inlineLimit` is `INVALID_ARGUMENT`, a
    completion of a terminal root is replayed, a root never created is
    `NOT_FOUND`. `AwaitFuture` long-polls like the leader: it returns when the
    root is settled or its timeout passes.

    `overrides` replaces the answer to one operation (`create_promise`, `scatter`,
    `await_future`, `fulfill_promise`, `fail_promise`) with a function of the
    request that returns a response or raises, the way a transport fault or an
    unusual answer reaches the client.
    """

    def __init__(self, *, jobId: str = _KEYED_JOB_ID) -> None:
        self.jobId = jobId
        self.requests: list[opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest] = []
        self.roots: dict[str, dict] = {}
        self.obsoleteRootIds: set[str] = set()
        self.mappedMasterIds: list[str] = []
        self.ackedMessageIds: list[str] = []
        self.deliveries: asyncio.Queue = asyncio.Queue()
        self.overrides: dict = {}
        self.inlineLimit = 4096
        # When set, a scatter that carries the call makes the job answer with it.
        self.replyForScatter: SyncReply | None = None
        # When set, AwaitFuture answers not-ready at the end of every slice
        # even for a settled root, so only the local wake can end the call.
        self.awaitNeverReady = False
        self._rootChanged = asyncio.Condition()

    def operations(self) -> list[str]:
        return [str(request.WhichOneof("operation")) for request in self.requests]

    def seedRoot(self, *, masterMessageId: str, deadlineUnixMicros: int, value: bytes | None = None) -> str:
        rootId = _keyedRootId(jobId=self.jobId, masterMessageId=masterMessageId)
        self.roots[rootId] = {
            "state": "pending" if value is None else "value",
            "data": b"" if value is None else value,
            "deadline": deadlineUnixMicros,
        }
        return rootId

    async def async_dataPlaneCallOnce(self, *, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
        del target
        operation = request.WhichOneof("operation")
        self.requests.append(request)
        override = self.overrides.get(operation)
        if override is not None:
            answer = override(request)
            if asyncio.iscoroutine(answer):
                answer = await answer
            return answer
        if operation == "create_promise":
            return self._create(request.create_promise)
        if operation == "scatter":
            return await self._scatter(request.scatter)
        if operation == "await_future":
            return await self._await(request.await_future)
        if operation == "fulfill_promise":
            return await self._complete(request.fulfill_promise.root_id, "value", request.fulfill_promise.value)
        if operation == "fail_promise":
            return await self._complete(request.fail_promise.root_id, "error", request.fail_promise.error)
        if operation == "gather":
            try:
                return await asyncio.wait_for(self.deliveries.get(), timeout=rpcTimeoutMs / 1000.0)
            except TimeoutError:
                return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND)
        if operation == "ack":
            self.ackedMessageIds.append(request.ack.message_id)
            return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        raise AssertionError(f"unexpected data-plane operation {operation}")

    def _create(self, create):  # type: ignore[no-untyped-def]
        rootId = _keyedRootId(jobId=self.jobId, masterMessageId=create.activation_id)
        if rootId in self.obsoleteRootIds:
            return _promiseResponse(root_id=rootId, obsolete=True)
        existing = self.roots.get(rootId)
        if existing is not None:
            return _promiseResponse(root_id=rootId, replayed=True, deadline_unix_micros=existing["deadline"])
        self.roots[rootId] = {"state": "pending", "data": b"", "deadline": create.deadline_unix_micros}
        return _promiseResponse(root_id=rootId, deadline_unix_micros=create.deadline_unix_micros)

    async def _scatter(self, scatterRequest):  # type: ignore[no-untyped-def]
        masterId = scatterRequest.master_message_context.message_id
        if masterId in self.mappedMasterIds:
            return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS)
        self.mappedMasterIds.append(masterId)
        if self.replyForScatter is not None:
            child = scatterRequest.subport_messages[0].message
            await self.deliveries.put(
                _replyDelivery(
                    masterMessageId=masterId,
                    traceId=child.trace_id,
                    reply=self.replyForScatter,
                    gatherMessageId=f"gather-{len(self.mappedMasterIds)}",
                )
            )
        return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

    def _readRoot(self, rootId: str):  # type: ignore[no-untyped-def]
        if rootId in self.obsoleteRootIds:
            return _promiseResponse(root_id=rootId, obsolete=True)
        root = self.roots.get(rootId)
        if root is None:
            return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND, "root does not exist")
        if root["state"] == "pending" or self.awaitNeverReady:
            return _promiseResponse(root_id=rootId, ready=False)
        state = (
            multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE
            if root["state"] == "value"
            else multi_queue_common_pb2.MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR
        )
        return _promiseResponse(
            root_id=rootId,
            ready=True,
            node_state=state,
            outcome=multi_queue_common_pb2.MultiQueuePromiseOutcome(inline_bytes=root["data"]),
        )

    async def _await(self, awaitRequest):  # type: ignore[no-untyped-def]
        loop = asyncio.get_running_loop()
        endsAt = loop.time() + awaitRequest.timeout_millis / 1000.0
        async with self._rootChanged:
            while True:
                answer = self._readRoot(awaitRequest.root_id)
                settled = answer.WhichOneof("outcome") == "result" or answer.promise.ready or answer.promise.obsolete
                remaining = endsAt - loop.time()
                if settled or remaining <= 0:
                    return answer
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._rootChanged.wait(), timeout=remaining)

    async def _complete(self, rootId: str, state: str, outcome):  # type: ignore[no-untyped-def]
        if rootId in self.obsoleteRootIds:
            return _promiseResponse(root_id=rootId, obsolete=True)
        root = self.roots.get(rootId)
        if root is None:
            return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND, "root does not exist")
        if len(outcome.inline_bytes) > self.inlineLimit:
            return _resultResponse(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT,
                "inline outcome exceeds max_inline_outcome_bytes",
            )
        if root["state"] != "pending":
            return _promiseResponse(root_id=rootId, replayed=True)
        root["state"] = state
        root["data"] = outcome.inline_bytes
        async with self._rootChanged:
            self._rootChanged.notify_all()
        return _promiseResponse(root_id=rootId, accepted=True)


class OpNetSubstrateSyncClientKeyedTest(unittest.IsolatedAsyncioTestCase):
    """Keyed calls (boundary design section 11) against a fake substrate leader.

    The client is real: its retry loop, its gather worker and its keyed path
    run as in production; only the data-plane transport answers from
    `_FakeKeyedSubstrate`.
    """

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    async def asyncSetUp(self) -> None:
        self.substrate = _FakeKeyedSubstrate()
        self.client = self._buildClient(jobId=_KEYED_JOB_ID)

    async def asyncTearDown(self) -> None:
        await self.client.async_close()

    def _buildClient(self, *, jobId: str) -> OpNetSubstrateSyncClient:
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget="tcp://127.0.0.1:30062",
                producerHandle="producer-1",
                returnConsumerHandle="consumer-1",
                returnQueueLinkRef="job-1/gatherer-1/sync",
                maxRedirectHops=3,
                substrateJobId=jobId,
            )
        )
        client._async_dataPlaneCallOnce = self.substrate.async_dataPlaneCallOnce  # type: ignore[assignment]
        return client

    async def _async_callKeyed(
        self, *, deadlineTsUnixMs: int | None = None, awaitUntilMs: int | None = None
    ) -> SyncReply:
        return await asyncio.wait_for(
            self.client.async_callKeyed(
                payload=b"request",
                payloadTypeUrl="type.googleapis.com/test.KeyedRequest",
                payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                deadlineTsUnixMs=(
                    int(time.time() * 1000) + 120_000 if deadlineTsUnixMs is None else deadlineTsUnixMs
                ),
                masterMessageId=_KEYED_MASTER_ID,
                traceId="trace-keyed-1",
                awaitUntilMs=awaitUntilMs,
            ),
            timeout=_KEYED_HANG_GUARD_SECONDS,
        )

    def _awaitReads(self) -> list:  # type: ignore[type-arg]
        return [
            request.await_future
            for request in self.substrate.requests
            if request.WhichOneof("operation") == "await_future"
        ]

    async def _async_runWorkerOver(self, deliveries: list) -> None:  # type: ignore[type-arg]
        """Runs the gather worker over these deliveries, then stops it."""
        pendingDeliveries = list(deliveries)

        async def _async_gatherOnce():  # type: ignore[no-untyped-def]
            if not pendingDeliveries:
                self.client._closed = True
                return None
            return pendingDeliveries.pop(0)

        self.client._async_gatherOnce = _async_gatherOnce  # type: ignore[assignment]
        await asyncio.wait_for(self.client._async_runGatherWorker(), timeout=_KEYED_HANG_GUARD_SECONDS)

    def _delivery(self, gatherMessageId: str = "gather-1", reply: SyncReply = _KEYED_REPLY):  # type: ignore[no-untyped-def]
        return _replyDelivery(
            masterMessageId=_KEYED_MASTER_ID,
            traceId="trace-keyed-1",
            reply=reply,
            gatherMessageId=gatherMessageId,
        )

    def _keyedOperations(self) -> list[str]:
        """The operations sent, without the gather worker's long polls."""
        return [operation for operation in self.substrate.operations() if operation != "gather"]

    def _firstRead(self):
        """The first await_future request sent, ignoring the gather worker's polls."""
        return next(
            request.await_future
            for request in self.substrate.requests
            if request.WhichOneof("operation") == "await_future"
        )

    def test_keyedRootIdMatchesTheSubstrateVector(self) -> None:
        self.assertEqual(
            _keyedRootId(jobId=_KEYED_JOB_ID, masterMessageId=_KEYED_MASTER_ID),
            _KEYED_ROOT_ID,
        )
        # Any spelling of the job id names the same namespace and root.
        self.assertEqual(
            _keyedRootId(jobId=_KEYED_JOB_ID.upper(), masterMessageId=_KEYED_MASTER_ID),
            _KEYED_ROOT_ID,
        )

    def test_callQueueIdMatchesTheSubstrateVector(self) -> None:
        # The vector `state_machine:deterministic_capability_id_test` asserts in
        # C++ for the same payload (Promise state design §6).
        self.assertEqual(
            callQueueId(jobId=_KEYED_JOB_ID, calleeNamespaceId=_CALLEE_NAMESPACE_ID, servicePort="serve"),
            _CALL_QUEUE_ID,
        )
        # Any spelling of the ids names the same queue.
        self.assertEqual(
            callQueueId(
                jobId=_KEYED_JOB_ID.upper(), calleeNamespaceId=_CALLEE_NAMESPACE_ID.upper(), servicePort="serve"
            ),
            _CALL_QUEUE_ID,
        )

    async def test_keyedCallReturnsTheReplyItsGatherWorkerStoredBeforeAcking(self) -> None:
        self.substrate.replyForScatter = _KEYED_REPLY

        reply = await self._async_callKeyed()

        self.assertEqual(reply, _KEYED_REPLY)
        operations = [op for op in self.substrate.operations() if op not in ("gather", "await_future")]
        self.assertEqual(operations[:4], ["create_promise", "scatter", "fulfill_promise", "ack"])
        create = self.substrate.requests[0].create_promise
        self.assertEqual(create.connection_id, "producer-1")
        self.assertEqual(create.activation_id, _KEYED_MASTER_ID)
        self.assertEqual(create.ordinal, 0)
        self.assertEqual(create.task_spec, b"")
        scatterRequest = next(r.scatter for r in self.substrate.requests if r.WhichOneof("operation") == "scatter")
        self.assertEqual(scatterRequest.master_message_context.message_id, _KEYED_MASTER_ID)
        self.assertEqual(scatterRequest.subport_messages[0].message.trace_id, "trace-keyed-1")
        fulfil = next(
            r.fulfill_promise for r in self.substrate.requests if r.WhichOneof("operation") == "fulfill_promise"
        )
        self.assertEqual((fulfil.root_id, fulfil.index, fulfil.epoch), (_KEYED_ROOT_ID, 0, 0))
        self.assertEqual(self.substrate.ackedMessageIds, ["gather-1"])
        # The call registered nothing a reply could be matched to by trace.
        self.assertEqual(self.client._pendingByTraceId, {})
        self.assertEqual(self.client._keyedWaitersByMasterId, {})

    async def test_fulfilAcceptedIsAckedAfterTheFulfil(self) -> None:
        rootId = self.substrate.seedRoot(masterMessageId=_KEYED_MASTER_ID, deadlineUnixMicros=0)

        await self._async_runWorkerOver([self._delivery()])

        self.assertEqual(self.substrate.operations(), ["fulfill_promise", "ack"])
        self.assertEqual(self.substrate.roots[rootId]["state"], "value")
        self.assertEqual(
            _decodeKeyedReply(self.substrate.roots[rootId]["data"]),
            _KEYED_REPLY,
        )

    async def test_fulfilNotFoundAcksTheUnkeyedOrphan(self) -> None:
        loggerName = "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client"
        with self.assertLogs(loggerName, level=logging.INFO) as captured:
            await self._async_runWorkerOver([self._delivery()])

        self.assertEqual(self.substrate.operations(), ["fulfill_promise", "ack"])
        self.assertEqual(self.substrate.ackedMessageIds, ["gather-1"])
        # The orphan line the two-consumer regression in
        # `cluster_api:sync_integration_test` reads.
        self.assertTrue(
            any(
                re.search(r"unknown trace_id=trace-keyed-1 .*acking orphaned delivery", line)
                for line in captured.output
            ),
            captured.output,
        )

    async def test_fulfilObsoleteAcks(self) -> None:
        self.substrate.obsoleteRootIds.add(_KEYED_ROOT_ID)

        await self._async_runWorkerOver([self._delivery()])

        self.assertEqual(self.substrate.operations(), ["fulfill_promise", "ack"])
        self.assertEqual(self.substrate.ackedMessageIds, ["gather-1"])

    async def test_fulfilOverTheInlineLimitFailsTheRootWithTheMarkerThenAcks(self) -> None:
        rootId = self.substrate.seedRoot(masterMessageId=_KEYED_MASTER_ID, deadlineUnixMicros=0)
        bigReply = SyncReply(
            payload=b"x" * 5000,
            payloadTypeUrl=_KEYED_REPLY.payloadTypeUrl,
            payloadSerializationFormat=_KEYED_REPLY.payloadSerializationFormat,
        )

        await self._async_runWorkerOver([self._delivery(reply=bigReply)])

        self.assertEqual(self.substrate.operations(), ["fulfill_promise", "fail_promise", "ack"])
        failed = self.substrate.requests[1].fail_promise
        self.assertEqual((failed.root_id, failed.index, failed.epoch), (rootId, 0, 0))
        self.assertEqual(failed.error.inline_bytes, KEYED_REPLY_TOO_LARGE_MARKER)
        self.assertEqual(failed.error.error_kind, multi_queue_common_pb2.APPLICATION)
        self.assertEqual(self.substrate.roots[rootId]["state"], "error")

    async def test_fulfilWithoutAnAnswerLeavesTheDeliveryUnacked(self) -> None:
        self.substrate.seedRoot(masterMessageId=_KEYED_MASTER_ID, deadlineUnixMicros=0)

        def _dropped(request):  # type: ignore[no-untyped-def]
            raise _AmbiguousTransportError("substrate DataPlaneStream closed after send")

        self.substrate.overrides["fulfill_promise"] = _dropped

        await self._async_runWorkerOver([self._delivery("gather-1"), self._delivery("gather-2")])

        # Both deliveries were tried (the worker kept going) and neither acked.
        self.assertEqual(set(self.substrate.operations()), {"fulfill_promise"})
        self.assertEqual(self.substrate.ackedMessageIds, [])

    async def test_fulfilReplayedOverASettledRootIsAcked(self) -> None:
        # A redelivery after the first fulfil committed but before its ack.
        storedReply = _encodeKeyedReply(
            SyncReply(
                payload=b"first stored",
                payloadTypeUrl=_KEYED_REPLY.payloadTypeUrl,
                payloadSerializationFormat=_KEYED_REPLY.payloadSerializationFormat,
            )
        )
        rootId = self.substrate.seedRoot(masterMessageId=_KEYED_MASTER_ID, deadlineUnixMicros=0, value=storedReply)

        await self._async_runWorkerOver([self._delivery()])

        self.assertEqual(self.substrate.operations(), ["fulfill_promise", "ack"])
        self.assertEqual(self.substrate.ackedMessageIds, ["gather-1"])
        self.assertEqual(self.substrate.roots[rootId]["data"], storedReply)

    async def test_failReplayedOverAStoredTooLargeErrorIsAcked(self) -> None:
        rootId = self.substrate.seedRoot(masterMessageId=_KEYED_MASTER_ID, deadlineUnixMicros=0)
        self.substrate.roots[rootId].update(state="error", data=KEYED_REPLY_TOO_LARGE_MARKER)
        bigReply = SyncReply(
            payload=b"x" * 5000,
            payloadTypeUrl=_KEYED_REPLY.payloadTypeUrl,
            payloadSerializationFormat=_KEYED_REPLY.payloadSerializationFormat,
        )

        await self._async_runWorkerOver([self._delivery(reply=bigReply)])

        self.assertEqual(self.substrate.operations(), ["fulfill_promise", "fail_promise", "ack"])
        self.assertEqual(self.substrate.ackedMessageIds, ["gather-1"])

    async def test_failWithoutAnAnswerLeavesTheDeliveryUnacked(self) -> None:
        self.substrate.seedRoot(masterMessageId=_KEYED_MASTER_ID, deadlineUnixMicros=0)
        bigReply = SyncReply(
            payload=b"x" * 5000,
            payloadTypeUrl=_KEYED_REPLY.payloadTypeUrl,
            payloadSerializationFormat=_KEYED_REPLY.payloadSerializationFormat,
        )

        def _dropped(request):  # type: ignore[no-untyped-def]
            raise _AmbiguousTransportError("substrate DataPlaneStream closed after send")

        self.substrate.overrides["fail_promise"] = _dropped

        await self._async_runWorkerOver([self._delivery(reply=bigReply)])

        self.assertEqual(self.substrate.operations()[0], "fulfill_promise")
        self.assertEqual(set(self.substrate.operations()[1:]), {"fail_promise"})
        self.assertEqual(self.substrate.ackedMessageIds, [])

    async def test_withoutAJobIdAnOrphanIsAckedAsBefore(self) -> None:
        await self.client.async_close()
        self.client = self._buildClient(jobId="")

        await self._async_runWorkerOver([self._delivery()])

        self.assertEqual(self.substrate.operations(), ["ack"])

    async def test_keyedCallWithoutAJobIdIsRefused(self) -> None:
        await self.client.async_close()
        self.client = self._buildClient(jobId="")

        with self.assertRaises(ValueError):
            await self._async_callKeyed()
        self.assertEqual(self.substrate.operations(), [])

    async def test_createObsoleteRaisesWindowClosedAndScattersNothing(self) -> None:
        self.substrate.obsoleteRootIds.add(_KEYED_ROOT_ID)

        with self.assertRaises(KeyedCallWindowClosedError):
            await self._async_callKeyed()
        self.assertNotIn("scatter", self.substrate.operations())

    async def test_createResourceExhaustedRaisesQuotaExceededAndScattersNothing(self) -> None:
        self.substrate.overrides["create_promise"] = lambda request: _resultResponse(
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_RESOURCE_EXHAUSTED,
            "live roots at braft_opnet_state_machine_promise_max_live_roots_per_namespace",
        )

        with self.assertRaises(KeyedCallQuotaExceededError):
            await self._async_callKeyed()
        self.assertNotIn("scatter", self.substrate.operations())

    async def test_replayedSettledRootAnswersWithoutAScatter(self) -> None:
        # An earlier request with the key created the root, scattered the call
        # and had its reply stored. Its scatter receipt is not needed: the root
        # answers before any scatter is sent.
        self.substrate.seedRoot(
            masterMessageId=_KEYED_MASTER_ID,
            deadlineUnixMicros=(int(time.time()) + 600) * 1_000_000,
            value=_encodeKeyedReply(_KEYED_REPLY),
        )

        reply = await self._async_callKeyed()

        self.assertEqual(reply, _KEYED_REPLY)
        self.assertEqual(self._keyedOperations(), ["create_promise", "await_future"])
        self.assertEqual(self._firstRead().timeout_millis, 0)
        self.assertEqual(self.substrate.mappedMasterIds, [])

    async def test_replayedPendingRootScattersAndAwaits(self) -> None:
        # A gateway that died between create and scatter: the root is pending
        # and nothing was scattered, so the repeat carries the call.
        self.substrate.seedRoot(
            masterMessageId=_KEYED_MASTER_ID,
            deadlineUnixMicros=(int(time.time()) + 600) * 1_000_000,
        )
        self.substrate.replyForScatter = _KEYED_REPLY

        reply = await self._async_callKeyed()

        self.assertEqual(reply, _KEYED_REPLY)
        operations = self.substrate.operations()
        self.assertEqual(operations[:3], ["create_promise", "await_future", "scatter"])
        self.assertEqual(self._firstRead().timeout_millis, 0)
        self.assertEqual(self.substrate.mappedMasterIds, [_KEYED_MASTER_ID])

    async def test_replayedScatterAnsweredFailedPreconditionAwaitsTheCall(self) -> None:
        # The first scatter's receipt is forgotten while its gatherer ticket is
        # still open: the scatter answers FAILED_PRECONDITION, and the first
        # scatter's reply still arrives.
        self.substrate.seedRoot(
            masterMessageId=_KEYED_MASTER_ID,
            deadlineUnixMicros=(int(time.time()) + 600) * 1_000_000,
        )

        async def _ticketStillOpen(request):  # type: ignore[no-untyped-def]
            await self.substrate.deliveries.put(self._delivery("gather-first-scatter"))
            return _resultResponse(
                opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION,
                "parent ticket already exists with different config for gatherer_key=job-1:gatherer-1 "
                f"master_message_id={_KEYED_MASTER_ID}",
            )

        self.substrate.overrides["scatter"] = _ticketStillOpen

        reply = await self._async_callKeyed()

        self.assertEqual(reply, _KEYED_REPLY)
        self.assertEqual(self.substrate.operations().count("scatter"), 1)
        self.assertEqual(self.substrate.ackedMessageIds, ["gather-first-scatter"])

    async def test_newRootScatterAnsweredFailedPreconditionFails(self) -> None:
        # After a new create no earlier scatter exists: FAILED_PRECONDITION is a
        # missing scatterer or gatherer, not a call already scattered.
        self.substrate.overrides["scatter"] = lambda request: _resultResponse(
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION,
            "scatterer_key=job-1:scatterer-1 does not exist",
        )

        with self.assertRaisesRegex(RuntimeError, "keyed scatter failed") as raised:
            await self._async_callKeyed()
        self.assertIs(type(raised.exception), RuntimeError)
        self.assertNotIn("await_future", self.substrate.operations())

    async def test_awaitPastTheDeadlineRaisesOutcomeUnknown(self) -> None:
        clockOffsetMs = [0]
        self.client._nowUnixMs = lambda: int(time.time() * 1000) + clockOffsetMs[0]  # type: ignore[method-assign]

        def _stillPendingThenTheDeadlinePasses(request):  # type: ignore[no-untyped-def]
            clockOffsetMs[0] = 600_000
            return _promiseResponse(root_id=request.await_future.root_id, ready=False)

        self.substrate.overrides["await_future"] = _stillPendingThenTheDeadlinePasses

        with self.assertRaises(OutcomeUnknownError):
            await self._async_callKeyed()
        self.assertEqual(self.substrate.operations().count("await_future"), 1)

    async def test_awaitNotFoundRaisesOutcomeUnknown(self) -> None:
        self.substrate.overrides["await_future"] = lambda request: _resultResponse(
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND, "root does not exist"
        )

        with self.assertRaises(OutcomeUnknownError):
            await self._async_callKeyed()

    async def test_scatterWithoutAnAnswerPastTheDeadlineRaisesOutcomeUnknown(self) -> None:
        clockOffsetMs = [0]
        self.client._nowUnixMs = lambda: int(time.time() * 1000) + clockOffsetMs[0]  # type: ignore[method-assign]

        def _refusedWhileTheDeadlinePasses(request):  # type: ignore[no-untyped-def]
            clockOffsetMs[0] = 600_000
            raise _RetryableTransportError("substrate DataPlaneStream transport error: connection refused")

        self.substrate.overrides["scatter"] = _refusedWhileTheDeadlinePasses

        with self.assertRaises(OutcomeUnknownError) as raised:
            await self._async_callKeyed()
        self.assertIs(type(raised.exception), OutcomeUnknownError)

    async def test_scatterDroppedAfterSendPastTheDeadlineRaisesOutcomeUnknown(self) -> None:
        clockOffsetMs = [0]
        self.client._nowUnixMs = lambda: int(time.time() * 1000) + clockOffsetMs[0]  # type: ignore[method-assign]

        def _droppedWhileTheDeadlinePasses(request):  # type: ignore[no-untyped-def]
            clockOffsetMs[0] = 600_000
            raise _AmbiguousTransportError("substrate DataPlaneStream closed after send")

        self.substrate.overrides["scatter"] = _droppedWhileTheDeadlinePasses

        with self.assertRaises(OutcomeUnknownError) as raised:
            await self._async_callKeyed()
        self.assertIs(type(raised.exception), OutcomeUnknownError)

    async def test_anAwaitBoundEndsTheAwaitWithTheCallStillRunningAndKeepsItsDeadline(self) -> None:
        # The request's ceiling (boundary design section 9): it bounds only
        # this request's await, not the call, whose root keeps its deadline.
        clockOffsetMs = [0]
        self.client._nowUnixMs = lambda: int(time.time() * 1000) + clockOffsetMs[0]  # type: ignore[method-assign]
        nowMs = int(time.time() * 1000)
        deadlineMs = nowMs + 300_000
        awaitUntilMs = nowMs + 90_000

        def _stillPendingThenTheBoundPasses(request):  # type: ignore[no-untyped-def]
            clockOffsetMs[0] = 100_000
            return _promiseResponse(root_id=request.await_future.root_id, ready=False)

        self.substrate.overrides["await_future"] = _stillPendingThenTheBoundPasses

        with self.assertRaises(KeyedCallStillRunningError) as raised:
            await self._async_callKeyed(deadlineTsUnixMs=deadlineMs, awaitUntilMs=awaitUntilMs)
        self.assertIs(type(raised.exception), KeyedCallStillRunningError)
        self.assertNotIsInstance(raised.exception, (OutcomeUnknownError, RetryableTransportError))
        # One slice while the bound was ahead, then one last read of the root
        # (timeout 0) once it had passed.
        self.assertEqual([read.timeout_millis for read in self._awaitReads()], [1000, 0])
        create = next(
            r.create_promise for r in self.substrate.requests if r.WhichOneof("operation") == "create_promise"
        )
        scatter = next(r.scatter for r in self.substrate.requests if r.WhichOneof("operation") == "scatter")
        self.assertEqual(create.deadline_unix_micros, deadlineMs * 1000)
        self.assertEqual(scatter.master_message_context.deadline_unix_micros, deadlineMs * 1000)
        self.assertEqual(self.client._keyedWaitersByMasterId, {})

    async def test_anAwaitBoundAlreadyPassedStillReadsTheRootOnceAndAnswersItsReply(self) -> None:
        clockOffsetMs = [0]
        self.client._nowUnixMs = lambda: int(time.time() * 1000) + clockOffsetMs[0]  # type: ignore[method-assign]
        nowMs = int(time.time() * 1000)
        rootId = _keyedRootId(jobId=_KEYED_JOB_ID, masterMessageId=_KEYED_MASTER_ID)

        def _settledWhileTheBoundPasses(request):  # type: ignore[no-untyped-def]
            # The job answered and its reply was stored as the scatter
            # returned; by then the request's bound had passed.
            self.substrate.roots[rootId].update(state="value", data=_encodeKeyedReply(_KEYED_REPLY))
            clockOffsetMs[0] = 100_000
            return _resultResponse(opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

        self.substrate.overrides["scatter"] = _settledWhileTheBoundPasses

        reply = await self._async_callKeyed(
            deadlineTsUnixMs=nowMs + 300_000, awaitUntilMs=nowMs + 90_000
        )

        self.assertEqual(reply, _KEYED_REPLY)
        self.assertEqual([read.timeout_millis for read in self._awaitReads()], [0])

    async def test_theDeadlineWinsATieWithTheAwaitBound(self) -> None:
        clockOffsetMs = [0]
        self.client._nowUnixMs = lambda: int(time.time() * 1000) + clockOffsetMs[0]  # type: ignore[method-assign]
        deadlineMs = int(time.time() * 1000) + 90_000

        def _stillPendingThenBothPass(request):  # type: ignore[no-untyped-def]
            clockOffsetMs[0] = 100_000
            return _promiseResponse(root_id=request.await_future.root_id, ready=False)

        self.substrate.overrides["await_future"] = _stillPendingThenBothPass

        with self.assertRaises(OutcomeUnknownError) as raised:
            await self._async_callKeyed(deadlineTsUnixMs=deadlineMs, awaitUntilMs=deadlineMs)
        self.assertIs(type(raised.exception), OutcomeUnknownError)

    async def test_tooLargeRootRaisesReplyTooLarge(self) -> None:
        rootId = self.substrate.seedRoot(
            masterMessageId=_KEYED_MASTER_ID,
            deadlineUnixMicros=(int(time.time()) + 600) * 1_000_000,
        )
        self.substrate.roots[rootId].update(state="error", data=KEYED_REPLY_TOO_LARGE_MARKER)

        with self.assertRaises(KeyedReplyTooLargeError):
            await self._async_callKeyed()
        self.assertNotIn("scatter", self.substrate.operations())

    async def test_awaitObsoleteRaisesOutcomeUnknown(self) -> None:
        self.substrate.overrides["await_future"] = lambda request: _promiseResponse(
            root_id=request.await_future.root_id, obsolete=True
        )

        with self.assertRaises(OutcomeUnknownError):
            await self._async_callKeyed()

    async def test_storedDeadlineClampsTheCall(self) -> None:
        # A repeat sending a later deadline: the root's stored one has passed.
        self.substrate.seedRoot(
            masterMessageId=_KEYED_MASTER_ID,
            deadlineUnixMicros=(int(time.time()) - 5) * 1_000_000,
        )

        with self.assertRaises(OutcomeUnknownError):
            await self._async_callKeyed(deadlineTsUnixMs=int(time.time() * 1000) + 120_000)
        # The root was read once, found pending, and nothing was scattered.
        self.assertEqual(self._keyedOperations(), ["create_promise", "await_future"])
        self.assertEqual(self._firstRead().timeout_millis, 0)

    async def test_storedDeadlinePassedStillAnswersASettledRoot(self) -> None:
        self.substrate.seedRoot(
            masterMessageId=_KEYED_MASTER_ID,
            deadlineUnixMicros=(int(time.time()) - 5) * 1_000_000,
            value=_encodeKeyedReply(_KEYED_REPLY),
        )

        reply = await self._async_callKeyed(deadlineTsUnixMs=int(time.time() * 1000) + 120_000)

        self.assertEqual(reply, _KEYED_REPLY)
        self.assertEqual(self._keyedOperations(), ["create_promise", "await_future"])

    async def test_storedDeadlineClampsTheScatterDeadline(self) -> None:
        storedDeadlineMs = int(time.time() * 1000) + 90_000
        self.substrate.seedRoot(masterMessageId=_KEYED_MASTER_ID, deadlineUnixMicros=storedDeadlineMs * 1000)
        self.substrate.replyForScatter = _KEYED_REPLY

        await self._async_callKeyed(deadlineTsUnixMs=storedDeadlineMs + 600_000)

        scatterRequest = next(r.scatter for r in self.substrate.requests if r.WhichOneof("operation") == "scatter")
        self.assertEqual(scatterRequest.master_message_context.deadline_unix_micros, storedDeadlineMs * 1000)

    async def test_scatterFailingAfterSendRaisesExactlyRetryableTransportError(self) -> None:
        def _dropped(request):  # type: ignore[no-untyped-def]
            raise _AmbiguousTransportError("substrate DataPlaneStream closed after send")

        self.substrate.overrides["scatter"] = _dropped

        with self.assertRaises(RetryableTransportError) as raised:
            await self._async_callKeyed()
        self.assertIs(type(raised.exception), RetryableTransportError)
        self.assertEqual(self.substrate.operations().count("scatter"), 3)

    async def test_awaitStreamDropRaisesExactlyRetryableTransportError(self) -> None:
        def _dropped(request):  # type: ignore[no-untyped-def]
            raise _AmbiguousTransportError("substrate DataPlaneStream reader failure after send")

        self.substrate.overrides["await_future"] = _dropped

        with self.assertRaises(RetryableTransportError) as raised:
            await self._async_callKeyed()
        self.assertIs(type(raised.exception), RetryableTransportError)

    async def test_createWithoutAnAnswerRaisesExactlyRetryableTransportError(self) -> None:
        def _refused(request):  # type: ignore[no-untyped-def]
            raise _RetryableTransportError("substrate DataPlaneStream transport error: connection refused")

        self.substrate.overrides["create_promise"] = _refused

        with self.assertRaises(RetryableTransportError) as raised:
            await self._async_callKeyed()
        self.assertIs(type(raised.exception), RetryableTransportError)
        self.assertNotIn("scatter", self.substrate.operations())

    async def test_localWaiterWakesTheCallWithTheStoredOutcome(self) -> None:
        # The leader's long poll never reports the root ready, so only the
        # gather worker's local wake can end the call before its deadline.
        self.substrate.awaitNeverReady = True
        self.substrate.replyForScatter = _KEYED_REPLY

        reply = await self._async_callKeyed()

        self.assertEqual(reply, _KEYED_REPLY)

    async def test_localWaiterGetsTheRootOutcomeNotTheRawReply(self) -> None:
        self.substrate.awaitNeverReady = True
        # Room for the marker, not for the encoded reply.
        self.substrate.inlineLimit = len(KEYED_REPLY_TOO_LARGE_MARKER)
        self.assertGreater(len(_encodeKeyedReply(_KEYED_REPLY)), self.substrate.inlineLimit)
        self.substrate.replyForScatter = _KEYED_REPLY

        with self.assertRaises(KeyedReplyTooLargeError):
            await self._async_callKeyed()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
