import unittest
from unittest.mock import AsyncMock, patch

from grpclib import GRPCError
from grpclib.const import Status

from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server import flow_server_grpc
from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import (
    FlowServerClient,
    FlowServerClientConfigError,
    FlowServerClientRpcError,
    FlowServerClientTransportError,
)


class _FakeChannel:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class FlowServerClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_asyncDeleteJobCallsDeleteJobRpc(self) -> None:
        client = FlowServerClient(target="unix:///tmp/flow-server.sock")
        request = flow_server_pb2.DeleteJobRequest(job_id="job-123")
        expected = flow_server_pb2.DeleteJobResponse(job_id="job-123")

        with patch.object(client, "_async_callUnary", AsyncMock(return_value=expected)) as mock_call:
            response = await client.async_deleteJob(request)

        mock_call.assert_awaited_once_with("DeleteJob", request)
        self.assertEqual(response, expected)

    async def test_asyncDeleteJobRejectsInvalidTarget(self) -> None:
        client = FlowServerClient(target="not-a-target")

        with self.assertRaises(FlowServerClientConfigError) as caught:
            await client.async_deleteJob(flow_server_pb2.DeleteJobRequest(job_id="job-123"))

        self.assertEqual(caught.exception.target, "not-a-target")

    async def test_asyncDeleteJobMapsGrpcError(self) -> None:
        client = FlowServerClient(target="unix:///tmp/flow-server.sock")
        request = flow_server_pb2.DeleteJobRequest(job_id="job-123")
        channel = _FakeChannel()
        stub = type("_Stub", (), {})()
        stub.DeleteJob = AsyncMock(side_effect=GRPCError(Status.NOT_FOUND, "missing"))

        with patch.object(client, "_buildChannel", return_value=channel):
            with patch.object(flow_server_grpc, "FlowServerStub", return_value=stub):
                with self.assertRaises(FlowServerClientRpcError) as caught:
                    await client.async_deleteJob(request)

        self.assertEqual(caught.exception.rpcName, "DeleteJob")
        self.assertEqual(caught.exception.status, str(Status.NOT_FOUND))
        self.assertEqual(caught.exception.message, "missing")
        self.assertTrue(channel.closed)

    async def test_asyncDeleteJobMapsTransportError(self) -> None:
        client = FlowServerClient(target="unix:///tmp/flow-server.sock")
        request = flow_server_pb2.DeleteJobRequest(job_id="job-123")
        channel = _FakeChannel()
        stub = type("_Stub", (), {})()
        stub.DeleteJob = AsyncMock(side_effect=OSError("socket refused"))

        with patch.object(client, "_buildChannel", return_value=channel):
            with patch.object(flow_server_grpc, "FlowServerStub", return_value=stub):
                with self.assertRaises(FlowServerClientTransportError) as caught:
                    await client.async_deleteJob(request)

        self.assertEqual(caught.exception.rpcName, "DeleteJob")
        self.assertEqual(caught.exception.target, "unix:///tmp/flow-server.sock")
        self.assertEqual(caught.exception.message, "socket refused")
        self.assertTrue(channel.closed)


if __name__ == "__main__":
    unittest.main()
