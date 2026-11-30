from contextlib import contextmanager
import logging
import os
import unittest
from unittest import IsolatedAsyncioTestCase

from grpclib import GRPCError
from grpclib.const import Status
from python.runfiles import Runfiles

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.config_query_server import config_query_server_pb2
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server import ClusterConfigService
from lumecode.actgraph.runtime.v1.config_query_server.snapshot_builder import buildSnapshotFromManifestBundle


def _fixturePath(name: str) -> str:
    relpath = (
        "_main/lumecode/actgraph/runtime/v1/config_query_server/tests/testdata/"
        f"{name}"
    )
    runfiles = Runfiles.Create()
    if runfiles is not None:
        resolved = runfiles.Rlocation(relpath)
        if resolved and os.path.exists(resolved):
            return resolved

    testSrcDir = os.environ.get("TEST_SRCDIR")
    testWorkspace = os.environ.get("TEST_WORKSPACE", "_main")
    if testSrcDir:
        candidate = os.path.join(
            testSrcDir,
            testWorkspace,
            "lumecode/actgraph/runtime/v1/config_query_server/tests/testdata",
            name,
        )
        if os.path.exists(candidate):
            return candidate

    raise RuntimeError(f"Could not resolve fixture: {name}")


class _DummyUnaryStream:
    def __init__(self, request) -> None:
        self._request = request
        self.responses = []

    async def async_recvMessage(self):
        return self._request

    async def async_sendMessage(self, response) -> None:
        self.responses.append(response)

    recv_message = async_recvMessage
    send_message = async_sendMessage


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _captureConfigQueryServerLogs(level: int = logging.INFO):
    targetLogger = logging.getLogger(
        "lumecode.actgraph.runtime.v1.config_query_server.config_query_server"
    )
    handler = _CaptureHandler()
    previousLevel = targetLogger.level
    previousPropagate = targetLogger.propagate
    targetLogger.addHandler(handler)
    targetLogger.setLevel(level)
    targetLogger.propagate = False
    try:
        yield handler
    finally:
        targetLogger.removeHandler(handler)
        targetLogger.setLevel(previousLevel)
        targetLogger.propagate = previousPropagate


class ClusterConfigServiceTests(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )

    async def asyncSetUp(self) -> None:
        self.service = ClusterConfigService(
            snapshot=buildSnapshotFromManifestBundle(_fixturePath("valid_manifest_bundle.yaml"))
        )

    async def test_getConfigReturnsKnownKey(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="cluster.id")
        )

        await self.service.GetConfig(stream)

        self.assertEqual(len(stream.responses), 1)
        response = stream.responses[0]
        self.assertEqual(response.entry.key, "cluster.id")
        self.assertEqual(response.entry.value.string_value, "11111111-1111-1111-1111-111111111111")
        self.assertEqual(response.entry.metadata.owner_component, "cluster-manager")

    async def test_getConfigLogsStructuredFields(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="cluster.id")
        )

        with _captureConfigQueryServerLogs() as captureHandler:
            await self.service.GetConfig(stream)

        completedRecord = next(
            record
            for record in captureHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == "lumeflow.config_query_server.get_config.completed"
        )
        self.assertEqual(completedRecord.__dict__[lumesof_logging.RPC_METHOD], "GetConfig")
        self.assertEqual(completedRecord.__dict__["config_key"], "cluster.id")

    async def test_getConfigReturnsPublicKeyWithExpectedVisibility(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="opnet.operator_target")
        )

        await self.service.GetConfig(stream)

        response = stream.responses[0]
        self.assertEqual(
            response.entry.value.string_value,
            "tcp://opnet.example.internal:30052",
        )
        self.assertEqual(response.entry.metadata.visibility, "public")

    async def test_getConfigReturnsOperatorLogLevel(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="otel.operator_log_level")
        )

        await self.service.GetConfig(stream)

        response = stream.responses[0]
        self.assertEqual(response.entry.value.string_value, "INFO")
        self.assertEqual(response.entry.metadata.visibility, "internal")

    async def test_getConfigReturnsOpnetOperatorTarget(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="opnet.operator_target")
        )

        await self.service.GetConfig(stream)

        response = stream.responses[0]
        self.assertEqual(
            response.entry.value.string_value,
            "tcp://opnet.example.internal:30052",
        )
        self.assertEqual(response.entry.metadata.visibility, "public")

    async def test_getConfigRejectsBlankKey(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="  ")
        )

        with self.assertRaises(GRPCError) as raised:
            await self.service.GetConfig(stream)

        self.assertEqual(raised.exception.status, Status.INVALID_ARGUMENT)

    async def test_getConfigUnknownKeyReturnsNotFound(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="missing.key")
        )

        with self.assertRaises(GRPCError) as raised:
            await self.service.GetConfig(stream)

        self.assertEqual(raised.exception.status, Status.NOT_FOUND)

    async def test_batchGetConfigPreservesRequestOrder(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.BatchGetConfigRequest(
                keys=["cluster.id", "cluster.config_service.url", "rpc_bridge.grpc_replicas"]
            )
        )

        await self.service.BatchGetConfig(stream)

        response = stream.responses[0]
        self.assertEqual(
            [result.key for result in response.results],
            ["cluster.id", "cluster.config_service.url", "rpc_bridge.grpc_replicas"],
        )
        self.assertEqual(response.results[0].entry.value.string_value, "11111111-1111-1111-1111-111111111111")
        self.assertEqual(
            response.results[1].entry.value.string_value,
            "tcp://config-service.example:30074",
        )
        self.assertEqual(len(response.results[2].entry.value.list_value.values), 2)

    async def test_batchGetConfigSupportsDuplicateRequestedKeys(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.BatchGetConfigRequest(
                keys=["cluster.id", "cluster.id", "cluster.config_service.url"]
            )
        )

        await self.service.BatchGetConfig(stream)

        response = stream.responses[0]
        self.assertEqual(
            [result.key for result in response.results],
            ["cluster.id", "cluster.id", "cluster.config_service.url"],
        )
        self.assertTrue(response.results[0].found)
        self.assertTrue(response.results[1].found)
        self.assertEqual(response.results[0].entry.value.string_value, "11111111-1111-1111-1111-111111111111")
        self.assertEqual(response.results[1].entry.value.string_value, "11111111-1111-1111-1111-111111111111")

    async def test_batchGetConfigReturnsMixedFoundAndMissingResults(self) -> None:
        stream = _DummyUnaryStream(
            config_query_server_pb2.BatchGetConfigRequest(
                keys=["cluster.id", "missing.key", "cluster.config_service.url"]
            )
        )

        await self.service.BatchGetConfig(stream)

        response = stream.responses[0]
        self.assertTrue(response.results[0].found)
        self.assertFalse(response.results[1].found)
        self.assertFalse(response.results[1].HasField("entry"))
        self.assertTrue(response.results[2].found)

    async def test_listKeysReturnsMetadataInStableOrder(self) -> None:
        stream = _DummyUnaryStream(config_query_server_pb2.ListKeysRequest())

        await self.service.ListKeys(stream)

        response = stream.responses[0]
        self.assertEqual(
            [key.key for key in response.keys],
            [
                "cluster.config_service.url",
                "cluster.id",
                "executor.type",
                "opnet.operator_target",
                "otel.operator_log_level",
                "rpc_bridge.grpc_replicas",
            ],
        )
        urlKey = response.keys[0]
        self.assertFalse(urlKey.deprecated)
        self.assertEqual(urlKey.visibility, "public")
        self.assertEqual(urlKey.owner_component, "cluster-manager")
        # Indexed by name rather than position so this keeps asserting the same
        # key's visibility when the exported set changes shape again.
        operatorTargetKey = response.keys[
            [key.key for key in response.keys].index("opnet.operator_target")
        ]
        self.assertEqual(operatorTargetKey.visibility, "public")

    async def test_getConfigSupportsStructuredAndScalarValues(self) -> None:
        listStream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="rpc_bridge.grpc_replicas")
        )
        objectStream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="otel.operator_log_level")
        )
        boolStream = _DummyUnaryStream(
            config_query_server_pb2.GetConfigRequest(key="cluster.id")
        )

        await self.service.GetConfig(listStream)
        await self.service.GetConfig(objectStream)
        await self.service.GetConfig(boolStream)

        listResponse = listStream.responses[0]
        objectResponse = objectStream.responses[0]
        boolResponse = boolStream.responses[0]

        self.assertEqual(len(listResponse.entry.value.list_value.values), 2)
        self.assertEqual(
            listResponse.entry.value.list_value.values[0].struct_value.fields["replica_id"].string_value,
            "shard-0-replica-0",
        )
        self.assertEqual(
            listResponse.entry.value.list_value.values[0].struct_value.fields["shard_index"].number_value,
            0.0,
        )
        self.assertEqual(
            objectResponse.entry.value.string_value,
            "INFO",
        )
        self.assertEqual(
            boolResponse.entry.value.string_value,
            "11111111-1111-1111-1111-111111111111",
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
