import logging
import os
import unittest
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from google.protobuf import struct_pb2
from grpclib import GRPCError
from grpclib.const import Status
from grpclib.testing import ChannelFor
from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.config_query_server import config_query_server_pb2
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server import ClusterConfigService
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client import (
    ConfigKeyNotFoundError,
    ConfigQueryClientError,
    async_getRequiredStringListConfigValue,
    async_getRequiredStringConfigValue,
)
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


class _NonClosingChannel:
    """ChannelFor's channel, with close() neutered.

    The client owns and closes the channel it builds, which is correct in
    production. Handing it ChannelFor's channel means that close() runs against
    the test harness's channel, and ChannelFor's teardown then asserts on a
    protocol that is already gone.
    """

    def __init__(self, channel) -> None:
        self._channel = channel

    def __getattr__(self, name):
        return getattr(self._channel, name)

    def close(self) -> None:
        return None


class _FakeChannel:
    def __init__(self) -> None:
        self.closeCalls = 0

    def close(self) -> None:
        self.closeCalls += 1


class _FakeStub:
    def __init__(self, response=None, error: Exception | None = None) -> None:
        self._response = response
        self._error = error
        self.requests = []

    async def GetConfig(self, request):
        self.requests.append(request)
        if self._error is not None:
            raise self._error
        return self._response


class ConfigQueryServerClientTests(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )

    async def test_getRequiredStringConfigValueReturnsStringFromService(self) -> None:
        service = ClusterConfigService(
            snapshot=buildSnapshotFromManifestBundle(_fixturePath("valid_manifest_bundle.yaml"))
        )

        async with ChannelFor([service]) as channel:
            with patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=_NonClosingChannel(channel),
            ):
                value = await async_getRequiredStringConfigValue(
                    configServiceTarget="tcp://unused:1",
                    key="opnet.operator_target",
                )

        self.assertEqual(value, "tcp://opnet.example.internal:30052")

    async def test_unknownKeyFromTheRealServiceRaisesConfigKeyNotFound(self) -> None:
        # The service answers an unqualified key with NOT_FOUND `Unknown config
        # key`, not with an entry-less response, so absence has to be typed
        # rather than matched on message text.
        service = ClusterConfigService(
            snapshot=buildSnapshotFromManifestBundle(_fixturePath("valid_manifest_bundle.yaml"))
        )

        async with ChannelFor([service]) as channel:
            with patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=_NonClosingChannel(channel),
            ):
                with self.assertRaises(ConfigKeyNotFoundError):
                    await async_getRequiredStringListConfigValue(
                        configServiceTarget="tcp://unused:1",
                        key="opnet.substrate.data_plane_targets",
                    )

    async def test_configKeyNotFoundIsAConfigQueryClientError(self) -> None:
        # Callers with no fallback keep catching what they caught before.
        self.assertTrue(issubclass(ConfigKeyNotFoundError, ConfigQueryClientError))

    async def test_notFoundStatusRaisesConfigKeyNotFoundRatherThanAPlainError(self) -> None:
        fakeChannel = _FakeChannel()
        fakeStub = _FakeStub(
            error=GRPCError(Status.NOT_FOUND, "Unknown config key: opnet.substrate.data_plane_targets")
        )

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaises(ConfigKeyNotFoundError):
                await async_getRequiredStringListConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.substrate.data_plane_targets",
                )

        self.assertEqual(fakeChannel.closeCalls, 1)

    async def test_nonNotFoundStatusStaysAPlainConfigQueryClientError(self) -> None:
        # A transport or server failure must not be mistaken for absence, or a
        # caller's fallback would paper over a broken config service.
        fakeChannel = _FakeChannel()
        fakeStub = _FakeStub(error=GRPCError(Status.UNAVAILABLE, "config service is down"))

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaises(ConfigQueryClientError) as caught:
                await async_getRequiredStringListConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.substrate.data_plane_targets",
                )
            self.assertNotIsInstance(caught.exception, ConfigKeyNotFoundError)

    async def test_getRequiredStringConfigValueRejectsResponseWithoutEntry(self) -> None:
        fakeChannel = _FakeChannel()
        fakeStub = _FakeStub(response=config_query_server_pb2.GetConfigResponse())

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaisesRegex(ConfigQueryClientError, "returned no entry"):
                await async_getRequiredStringConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.operator_target",
                )

        self.assertEqual(fakeChannel.closeCalls, 1)

    async def test_getRequiredStringConfigValueRejectsNonStringValue(self) -> None:
        fakeChannel = _FakeChannel()
        fakeResponse = config_query_server_pb2.GetConfigResponse(
            entry=config_query_server_pb2.ConfigEntry(
                key="opnet.operator_target",
                value=struct_pb2.Value(number_value=4317),
            )
        )
        fakeStub = _FakeStub(response=fakeResponse)

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaisesRegex(ConfigQueryClientError, "must be a string value"):
                await async_getRequiredStringConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.operator_target",
                )

        self.assertEqual(fakeChannel.closeCalls, 1)

    async def test_getRequiredStringConfigValueRejectsBlankStringValue(self) -> None:
        fakeChannel = _FakeChannel()
        fakeResponse = config_query_server_pb2.GetConfigResponse(
            entry=config_query_server_pb2.ConfigEntry(
                key="opnet.operator_target",
                value=struct_pb2.Value(string_value="   "),
            )
        )
        fakeStub = _FakeStub(response=fakeResponse)

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaisesRegex(ConfigQueryClientError, "non-empty string"):
                await async_getRequiredStringConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.operator_target",
                )

        self.assertEqual(fakeChannel.closeCalls, 1)

    async def test_getRequiredStringConfigValueWrapsGrpcFailure(self) -> None:
        fakeChannel = _FakeChannel()
        fakeStub = _FakeStub(error=GRPCError(Status.UNAVAILABLE, "down"))

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaisesRegex(ConfigQueryClientError, "Failed to fetch config key"):
                await async_getRequiredStringConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.operator_target",
                )

        self.assertEqual(fakeChannel.closeCalls, 1)

    async def test_getRequiredStringConfigValueRejectsInvalidTarget(self) -> None:
        with self.assertRaisesRegex(ConfigQueryClientError, "Failed to open config service channel"):
            await async_getRequiredStringConfigValue(
                configServiceTarget="tcp://127.0.0.1",
                key="opnet.operator_target",
            )

    async def test_getRequiredStringListConfigValueReturnsListFromService(self) -> None:
        fakeChannel = _FakeChannel()
        fakeResponse = config_query_server_pb2.GetConfigResponse(
            entry=config_query_server_pb2.ConfigEntry(
                key="opnet.substrate.data_plane_targets",
                value=struct_pb2.Value(
                    list_value=struct_pb2.ListValue(
                        values=[
                            struct_pb2.Value(string_value="tcp://10.0.0.5:30062"),
                            struct_pb2.Value(string_value="tcp://10.0.0.5:30063"),
                        ]
                    )
                ),
            )
        )
        fakeStub = _FakeStub(response=fakeResponse)

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            value = await async_getRequiredStringListConfigValue(
                configServiceTarget="tcp://config-service.example:50074",
                key="opnet.substrate.data_plane_targets",
            )

        self.assertEqual(
            value,
            ["tcp://10.0.0.5:30062", "tcp://10.0.0.5:30063"],
        )
        self.assertEqual(fakeChannel.closeCalls, 1)

    async def test_getRequiredStringListConfigValueRejectsNonListValue(self) -> None:
        fakeChannel = _FakeChannel()
        fakeResponse = config_query_server_pb2.GetConfigResponse(
            entry=config_query_server_pb2.ConfigEntry(
                key="opnet.substrate.data_plane_targets",
                value=struct_pb2.Value(string_value="tcp://10.0.0.5:30062"),
            )
        )
        fakeStub = _FakeStub(response=fakeResponse)

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaisesRegex(ConfigQueryClientError, "must be a list value"):
                await async_getRequiredStringListConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.substrate.data_plane_targets",
                )

        self.assertEqual(fakeChannel.closeCalls, 1)

    async def test_getRequiredStringListConfigValueRejectsBlankStringItem(self) -> None:
        fakeChannel = _FakeChannel()
        fakeResponse = config_query_server_pb2.GetConfigResponse(
            entry=config_query_server_pb2.ConfigEntry(
                key="opnet.substrate.data_plane_targets",
                value=struct_pb2.Value(
                    list_value=struct_pb2.ListValue(
                        values=[struct_pb2.Value(string_value="   ")]
                    )
                ),
            )
        )
        fakeStub = _FakeStub(response=fakeResponse)

        with (
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.buildChannelForTarget",
                return_value=fakeChannel,
            ),
            patch(
                "lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client.config_query_server_grpc.ClusterConfigServiceStub",
                return_value=fakeStub,
            ),
        ):
            with self.assertRaisesRegex(ConfigQueryClientError, "item 0 must be a non-empty string"):
                await async_getRequiredStringListConfigValue(
                    configServiceTarget="tcp://config-service.example:50074",
                    key="opnet.substrate.data_plane_targets",
                )

        self.assertEqual(fakeChannel.closeCalls, 1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
