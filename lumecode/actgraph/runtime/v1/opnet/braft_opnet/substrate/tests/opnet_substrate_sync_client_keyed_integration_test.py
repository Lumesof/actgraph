"""Keyed sync calls against a real braft substrate (boundary design section 11).

A keyed call creates a task-less Promise root in the job's ingress namespace,
scatters the call under its master message id, and awaits the root; the gather
worker stores the reply in the root before it acks the delivery. Every request
with the key, first or repeat, on this client or a new one, gets the first
call's reply, and the job sees the call once.

Everything is real except the job itself: one `braft_substrate_main` replica
(raft on loopback TCP, gRPC on UDS), the sync job's queues, scatterer, gatherer and
ingress namespace laid out as OpNet Manager's `CreateLinks` and
`GetOrCreateSyncScatterGatherHandles` lay them out, and the production
`OpNetSubstrateSyncClient`. The job is a responder on its own substrate node: it
consumes the scattered requests from the injector queue and enqueues each reply
on the gatherer's subport through a bridge producer, as an operator sidecar
does. It counts every request it sees, and can be held before it answers.

Where a test must stop a client at one step (before its scatter, or after its
gather worker received a reply and before its fulfil), it wraps that client's
data-plane transport: the wrapper holds the one request until released and
passes every other request through to the real transport unchanged.
"""

import asyncio
import contextlib
import dataclasses
import logging
import os
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
import uuid

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
    queue_common_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    KeyedCallQuotaExceededError,
    KeyedReplyTooLargeError,
    OpNetSubstrateSyncClient,
    SubstrateSyncClientConfig,
    SyncReply,
)
from lumecode.actgraph.runtime.v1.opnet.ingress_promise_namespace import ingressPromiseNamespaceId
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import _channelFromTarget

logger = logging.getLogger(__name__)

_RAFT_GROUP_ID = "opnet-sync-client-keyed-test"
_SUBSTRATE_RUNFILES_PATH = "_main/lumecode/actgraph/runtime/v1/opnet/braft_opnet/braft_substrate_main"
_SYNC_SUBPORT = "sync"
_PENDING_ACK_MAX_DURATION_MILLIS = 60_000
# The gatherer's ack window in the redelivery test: a delivery its first client
# never acked is handed out again once this passes.
_REDELIVERY_ACK_WINDOW_MILLIS = 5_000
_SCATTER_GATHER_DEFAULT_TIMEOUT_MILLIS = 60_000
# Live roots one ingress namespace may hold on this replica, so the quota test
# reaches it with a few creates.
_MAX_LIVE_ROOTS_PER_NAMESPACE = 3
# The substrate's default inline outcome limit; a reply above it is too large.
_DEFAULT_INLINE_LIMIT_BYTES = 4096
# A keyed call's deadline: far enough out that no test reaches it.
_CALL_DEADLINE_SECONDS = 240
# Bounds a wait that only a hang would exceed.
_HANG_GUARD_SECONDS = 120.0
_REPLY_TYPE_URL = "type.googleapis.com/test.KeyedReply"


def _freeTcpPort() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class _SubstrateReplica:
    """One braft substrate replica; raft on loopback TCP, gRPC on UDS."""

    def __init__(self) -> None:
        self.rootDir = tempfile.mkdtemp(prefix="opnet-keyed-sync-substrate-")
        self.managerTarget = f"unix://{os.path.join(self.rootDir, 'manager.sock')}"
        self.nodeTarget = f"unix://{os.path.join(self.rootDir, 'node.sock')}"
        raftPeer = f"127.0.0.1:{_freeTcpPort()}"
        for subdir in ("log", "meta", "snapshot"):
            os.makedirs(os.path.join(self.rootDir, subdir), exist_ok=True)
        binaryPath = Runfiles.Create().Rlocation(_SUBSTRATE_RUNFILES_PATH)
        args = [
            binaryPath,
            "--opnet_substrate_replica_count=1",
            "--opnet_substrate_node_id=30000000-0000-4000-8000-000000000001",
            f"--opnet_substrate_raft_peers={raftPeer}",
            f"--opnet_substrate_manager_target={self.managerTarget}",
            f"--opnet_substrate_node_target={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_1_peers={self.managerTarget}",
            f"--opnet_substrate_redirect_group_2_peers={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_3_peers={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_1_hints={self.managerTarget}",
            f"--opnet_substrate_redirect_group_2_hints={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_3_hints=unix://{os.path.join(self.rootDir, 'hint.sock')}",
            f"--braft_opnet_substrate_raft_group_id={_RAFT_GROUP_ID}",
            f"--braft_opnet_substrate_raft_peer_id={raftPeer}",
            f"--braft_opnet_substrate_raft_listen_address={raftPeer}",
            f"--braft_opnet_substrate_raft_log_uri=local://{os.path.join(self.rootDir, 'log')}",
            f"--braft_opnet_substrate_raft_meta_uri=local://{os.path.join(self.rootDir, 'meta')}",
            f"--braft_opnet_substrate_raft_snapshot_uri=local://{os.path.join(self.rootDir, 'snapshot')}",
            f"--braft_opnet_state_machine_promise_max_live_roots_per_namespace={_MAX_LIVE_ROOTS_PER_NAMESPACE}",
        ]
        env = os.environ.copy()
        env["LUMESOF_LOG_LEVEL"] = "INFO"
        logger.info("Starting substrate replica args=%s", args)
        self.process = subprocess.Popen(args, env=env)

    async def async_waitUntilLeader(self) -> None:
        """Waits until the replica accepts a manager write."""
        deadline = asyncio.get_running_loop().time() + _HANG_GUARD_SECONDS
        while asyncio.get_running_loop().time() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"substrate replica exited with {self.process.returncode}")
            channel = _channelFromTarget(self.managerTarget)
            try:
                response = await opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel).CreateJobId(
                    opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                        job_id=str(uuid.uuid4()),
                        reachable_address=self.managerTarget,
                    )
                )
                if (
                    response.WhichOneof("outcome") == "result"
                    and response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                ):
                    return
            except Exception as exc:  # grpclib raises its own transport errors
                logger.info("Substrate replica not ready yet: %s", exc)
            finally:
                channel.close()
            await asyncio.sleep(0.2)
        raise TimeoutError("substrate replica did not become leader")

    def stop(self) -> None:
        self.process.terminate()
        try:
            self.process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=15)
        shutil.rmtree(self.rootDir, ignore_errors=True)


@dataclasses.dataclass(frozen=True)
class _SyncJob:
    """A sync job's handles, as Flow Server stores them for the gateway."""

    jobId: uuid.UUID
    injectorQueueId: uuid.UUID
    gathererId: uuid.UUID
    producerHandle: str
    returnConsumerHandle: str
    returnQueueLinkRef: str


class _Responder:
    """The job: answers every scattered request with a reply on the gatherer subport.

    It consumes the injector queue on its own node and enqueues each reply
    through a producer on the gatherer subport ref, with the request's trace id
    as the gatherer child token, as an operator sidecar's bridge egress does.
    """

    def __init__(self, *, dataPlane: OpNetSubstrateSyncClient, consumerHandle: str, producerHandle: str) -> None:
        self._dataPlane = dataPlane
        self._consumerHandle = consumerHandle
        self._producerHandle = producerHandle
        self.requests: list[queue_common_pb2.QueueMessage] = []
        self.requestSeen = asyncio.Event()
        # Cleared to hold the job after it has taken a request, before it answers.
        self.release = asyncio.Event()
        self.release.set()
        self.replyPayload = b"keyed-reply"
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._async_run())

    async def async_stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task

    async def _async_call(self, operation: str, **fields):  # type: ignore[no-untyped-def]
        return await self._dataPlane.async_callNodeDataPlaneWithRedirects(
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id=f"responder-{operation}-{uuid.uuid4()}",
                **fields,
            ),
            operationName=operation,
        )

    async def _async_run(self) -> None:
        while True:
            response = await self._async_call(
                "dequeue",
                dequeue=opnet_substrate_pb2.OpNetSubstrateDequeueRequest(connection_id=self._consumerHandle),
            )
            if response.WhichOneof("outcome") != "dequeued_message":
                await asyncio.sleep(0.05)
                continue
            request = response.dequeued_message
            self.requests.append(request)
            self.requestSeen.set()
            logger.info(
                "responder took request message_id=%s trace_id=%s count=%d",
                request.message_id,
                request.trace_id,
                len(self.requests),
            )
            await self.release.wait()
            reply = queue_common_pb2.QueueMessage(
                message_id=str(uuid.uuid4()),
                trace_id=request.trace_id,
                payload=opnet_types_pb2.OpNetMessage(
                    payload_type=opnet_types_pb2.OpNetPayloadType(
                        serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                        type_url=_REPLY_TYPE_URL,
                    ),
                    payload=self.replyPayload,
                ).SerializeToString(),
            )
            enqueued = await self._async_call(
                "enqueue",
                enqueue=opnet_substrate_pb2.OpNetSubstrateEnqueueRequest(
                    connection_id=self._producerHandle, message=reply
                ),
            )
            assert enqueued.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, enqueued
            acked = await self._async_call(
                "ack",
                ack=opnet_substrate_pb2.OpNetSubstrateAckRequest(
                    connection_id=self._consumerHandle, message_id=request.message_id
                ),
            )
            assert acked.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, acked


class _HeldTransport:
    """Holds one kind of data-plane request of a client until released.

    Installed over the client's `_async_dataPlaneCallOnce`. A request of
    `operation` sets `reached` and waits for `release` before it is sent;
    every other request goes through the real transport unchanged.
    """

    def __init__(self, client: OpNetSubstrateSyncClient, *, operation: str) -> None:
        self._realCallOnce = client._async_dataPlaneCallOnce
        self._operation = operation
        self.reached = asyncio.Event()
        self.release = asyncio.Event()
        client._async_dataPlaneCallOnce = self._async_callOnce  # type: ignore[assignment]

    async def _async_callOnce(self, *, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
        if request.WhichOneof("operation") == self._operation:
            logger.info("holding %s request_id=%s", self._operation, request.request_id)
            self.reached.set()
            await self.release.wait()
        return await self._realCallOnce(target=target, request=request, rpcTimeoutMs=rpcTimeoutMs)


class _ScatterReceiptObserver:
    """Sets `receiptSeen` once a scatter of the client is answered `ALREADY_EXISTS`.

    Installed over the client's `_async_dataPlaneCallOnce`; it changes no
    request and no answer.
    """

    def __init__(self, client: OpNetSubstrateSyncClient) -> None:
        self._realCallOnce = client._async_dataPlaneCallOnce
        self.receiptSeen = asyncio.Event()
        client._async_dataPlaneCallOnce = self._async_callOnce  # type: ignore[assignment]

    async def _async_callOnce(self, *, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
        response = await self._realCallOnce(target=target, request=request, rpcTimeoutMs=rpcTimeoutMs)
        if (
            request.WhichOneof("operation") == "scatter"
            and response.WhichOneof("outcome") == "result"
            and response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS
        ):
            self.receiptSeen.set()
        return response


class _OperationRecorder:
    """Records the operation of every data-plane request a client sends.

    Installed over the client's `_async_dataPlaneCallOnce`; it changes no
    request and no answer.
    """

    def __init__(self, client: OpNetSubstrateSyncClient) -> None:
        self._realCallOnce = client._async_dataPlaneCallOnce
        self.operations: list[str] = []
        client._async_dataPlaneCallOnce = self._async_callOnce  # type: ignore[assignment]

    async def _async_callOnce(self, *, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
        self.operations.append(str(request.WhichOneof("operation")))
        return await self._realCallOnce(target=target, request=request, rpcTimeoutMs=rpcTimeoutMs)


class OpNetSubstrateSyncClientKeyedIntegrationTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        cls.substrate = _SubstrateReplica()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.substrate.stop()

    async def asyncSetUp(self) -> None:
        await self.substrate.async_waitUntilLeader()
        self._clients: list[OpNetSubstrateSyncClient] = []
        self._responders: list[_Responder] = []
        self.dataPlane = OpNetSubstrateSyncClient.fromNodeTargetForDataPlane(nodeTarget=self.substrate.nodeTarget)

    async def asyncTearDown(self) -> None:
        for responder in self._responders:
            await responder.async_stop()
        for client in self._clients:
            await client.async_close()
        await self.dataPlane.async_close()

    async def _async_manager(self, rpcName: str, request):  # type: ignore[no-untyped-def]
        request.reachable_address = self.substrate.managerTarget
        channel = _channelFromTarget(self.substrate.managerTarget)
        try:
            stub = opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel)
            response = await getattr(stub, rpcName)(request)
        finally:
            channel.close()
        self.assertEqual(response.WhichOneof("outcome"), "result", response)
        self.assertEqual(
            response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, f"{rpcName}: {response}"
        )
        return response

    async def _async_node(self, rpcName: str, request):  # type: ignore[no-untyped-def]
        request.reachable_address = self.substrate.nodeTarget
        channel = _channelFromTarget(self.substrate.nodeTarget)
        try:
            stub = opnet_substrate_grpc.OpNetSubstrateNodeServiceStub(channel)
            response = await getattr(stub, rpcName)(request)
        finally:
            channel.close()
        self.assertEqual(
            response.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, f"{rpcName}: {response}"
        )
        return response

    async def _async_nodeBindToken(self, *, jobId: uuid.UUID, nodeId: uuid.UUID) -> str:
        response = await self._async_manager(
            "GetNodeBindToken",
            opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenRequest(job_id=str(jobId), node_id=str(nodeId)),
        )
        return response.node_bind_token

    async def _async_createSyncJob(
        self, *, gathererAckWindowMillis: int = _PENDING_ACK_MAX_DURATION_MILLIS
    ) -> tuple[_SyncJob, _Responder]:
        """Lays out one sync job as OpNet Manager does, and starts its responder.

        `CreateLinks`: the injector queue (the scatterer's id and its one child
        queue), the gatherer on the retriever link with the `sync` subport.
        `GetOrCreateSyncScatterGatherHandles`: the controller node (the job id),
        its ingress Promise namespace, the scatterer connection and the gatherer
        consumer on it, and the gatherer subport ref as the return link.
        """
        jobId = uuid.uuid4()
        injectorQueueId = uuid.uuid4()
        gathererId = uuid.uuid4()
        responderNodeId = uuid.uuid4()
        await self._async_manager("CreateJobId", opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(job_id=str(jobId)))
        for nodeId in (jobId, responderNodeId):
            await self._async_manager(
                "CreateNodeId",
                opnet_substrate_pb2.OpNetSubstrateCreateNodeIdRequest(node_id=str(nodeId), job_id=str(jobId)),
            )
        createQueue = opnet_substrate_pb2.OpNetSubstrateCreateQueueRequest(
            pending_ack_max_duration_millis=_PENDING_ACK_MAX_DURATION_MILLIS,
            queue_kind=multi_queue_common_pb2.DETERMINISTIC,
        )
        createQueue.queue_key.job_id = str(jobId)
        createQueue.queue_key.queue_id = str(injectorQueueId)
        await self._async_manager("CreateQueue", createQueue)
        createGatherer = opnet_substrate_pb2.OpNetSubstrateCreateGathererRequest(
            subport_names=[_SYNC_SUBPORT],
            default_timeout_millis=_SCATTER_GATHER_DEFAULT_TIMEOUT_MILLIS,
            pending_ack_max_duration_millis=gathererAckWindowMillis,
        )
        createGatherer.gatherer_key.job_id = str(jobId)
        createGatherer.gatherer_key.gatherer_id = str(gathererId)
        await self._async_manager("CreateGatherer", createGatherer)
        createScatterer = opnet_substrate_pb2.OpNetSubstrateCreateScattererRequest(
            default_timeout_millis=_SCATTER_GATHER_DEFAULT_TIMEOUT_MILLIS,
        )
        createScatterer.scatterer_key.job_id = str(jobId)
        createScatterer.scatterer_key.scatterer_id = str(injectorQueueId)
        createScatterer.gatherer_key.job_id = str(jobId)
        createScatterer.gatherer_key.gatherer_id = str(gathererId)
        createScatterer.subport_bindings.add(subport_name=_SYNC_SUBPORT, child_link_ref=str(injectorQueueId))
        await self._async_manager("CreateScatterer", createScatterer)
        await self._async_manager(
            "CreatePromiseNamespace",
            opnet_substrate_pb2.OpNetSubstrateCreatePromiseNamespaceRequest(
                job_id=str(jobId),
                namespace_id=str(ingressPromiseNamespaceId(jobId)),
                node_ids=[str(jobId)],
                pending_ack_max_duration_millis=_PENDING_ACK_MAX_DURATION_MILLIS,
            ),
        )
        # Substrate design §16: every bind presents the node's bind token.
        controllerBindToken = await self._async_nodeBindToken(jobId=jobId, nodeId=jobId)
        responderBindToken = await self._async_nodeBindToken(jobId=jobId, nodeId=responderNodeId)
        scatterer = await self._async_node(
            "AddScatterer",
            opnet_substrate_pb2.OpNetSubstrateAddScattererRequest(
                node_id=str(jobId),
                job_id=str(jobId),
                scatterer_link_ref=str(injectorQueueId),
                port_name=f"opnet-sync-scatterer-{injectorQueueId}",
                node_bind_token=controllerBindToken,
            ),
        )
        gatherer = await self._async_node(
            "AddGatherer",
            opnet_substrate_pb2.OpNetSubstrateAddGathererRequest(
                node_id=str(jobId),
                job_id=str(jobId),
                gatherer_link_ref=str(gathererId),
                port_name=f"opnet-sync-gatherer-{gathererId}",
                max_concurrency=8,
                node_bind_token=controllerBindToken,
            ),
        )
        returnQueueLinkRef = f"{jobId}/{gathererId}/{_SYNC_SUBPORT}"
        job = _SyncJob(
            jobId=jobId,
            injectorQueueId=injectorQueueId,
            gathererId=gathererId,
            producerHandle=scatterer.connection_id,
            returnConsumerHandle=gatherer.consumer_handle,
            returnQueueLinkRef=returnQueueLinkRef,
        )

        consumer = await self._async_node(
            "AddConsumer",
            opnet_substrate_pb2.OpNetSubstrateAddConsumerRequest(
                node_id=str(responderNodeId),
                job_id=str(jobId),
                link_ref=str(injectorQueueId),
                port_name="in",
                max_concurrency=8,
                node_bind_token=responderBindToken,
            ),
        )
        bridge = await self._async_node(
            "AddProducer",
            opnet_substrate_pb2.OpNetSubstrateAddProducerRequest(
                node_id=str(responderNodeId),
                job_id=str(jobId),
                link_ref=returnQueueLinkRef,
                port_name="bridge",
                node_bind_token=responderBindToken,
            ),
        )
        responder = _Responder(
            dataPlane=self.dataPlane,
            consumerHandle=consumer.consumer_handle,
            producerHandle=bridge.producer_handle,
        )
        responder.start()
        self._responders.append(responder)
        return job, responder

    def _newClient(self, job: _SyncJob) -> OpNetSubstrateSyncClient:
        """A gateway session for the job, as `async_fromFlowServerAndConfigService` builds it."""
        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=self.substrate.nodeTarget,
                nodeTargets=(self.substrate.nodeTarget,),
                producerHandle=job.producerHandle,
                returnConsumerHandle=job.returnConsumerHandle,
                returnQueueLinkRef=job.returnQueueLinkRef,
                substrateJobId=str(job.jobId),
            )
        )
        self._clients.append(client)
        return client

    @staticmethod
    def _deadline() -> int:
        return int(time.time() * 1000) + _CALL_DEADLINE_SECONDS * 1000

    async def _async_callKeyed(
        self, client: OpNetSubstrateSyncClient, *, masterMessageId: str, deadlineTsUnixMs: int
    ) -> SyncReply:
        return await asyncio.wait_for(
            client.async_callKeyed(
                payload=b"transfer 10",
                payloadTypeUrl="type.googleapis.com/test.KeyedRequest",
                payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                deadlineTsUnixMs=deadlineTsUnixMs,
                masterMessageId=masterMessageId,
                traceId=str(uuid.uuid4()),
            ),
            timeout=_HANG_GUARD_SECONDS,
        )

    def _assertTheReply(self, reply: SyncReply, payload: bytes = b"keyed-reply") -> None:
        self.assertEqual(
            reply,
            SyncReply(
                payload=payload,
                payloadTypeUrl=_REPLY_TYPE_URL,
                payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
            ),
        )

    async def test_firstCallAndRepeatAfterCompletionGetOneReplyFromOneRun(self) -> None:
        job, responder = await self._async_createSyncJob()
        client = self._newClient(job)
        recorder = _OperationRecorder(client)
        masterMessageId = str(uuid.uuid4())
        deadline = self._deadline()

        first = await self._async_callKeyed(client, masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)
        self._assertTheReply(first)
        # The job runs a changed reply from now on; a repeat must not reach it.
        responder.replyPayload = b"a second run"
        repeat = await self._async_callKeyed(client, masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)

        self._assertTheReply(repeat)
        self.assertEqual(len(responder.requests), 1)
        # The repeat read the settled root and sent no scatter.
        self.assertEqual(recorder.operations.count("scatter"), 1)
        self.assertEqual(recorder.operations.count("create_promise"), 2)

    async def test_repeatInFlightWaitsForTheFirstCallsReply(self) -> None:
        job, responder = await self._async_createSyncJob()
        responder.release.clear()
        client = self._newClient(job)
        receipts = _ScatterReceiptObserver(client)
        masterMessageId = str(uuid.uuid4())
        deadline = self._deadline()

        first = asyncio.create_task(
            self._async_callKeyed(client, masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)
        )
        await asyncio.wait_for(responder.requestSeen.wait(), timeout=_HANG_GUARD_SECONDS)
        # The job holds the call; the repeat creates (replayed), finds the scatter
        # receipt and waits on the root.
        repeat = asyncio.create_task(
            self._async_callKeyed(client, masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)
        )
        await asyncio.wait_for(receipts.receiptSeen.wait(), timeout=_HANG_GUARD_SECONDS)
        self.assertFalse(first.done())
        self.assertFalse(repeat.done())
        responder.release.set()

        self._assertTheReply(await first)
        self._assertTheReply(await repeat)
        self.assertEqual(len(responder.requests), 1)

    async def test_aNewClientReplaysTheStoredReply(self) -> None:
        job, responder = await self._async_createSyncJob()
        masterMessageId = str(uuid.uuid4())
        deadline = self._deadline()
        first = await self._async_callKeyed(self._newClient(job), masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)
        self._assertTheReply(first)
        await self._clients[0].async_close()

        # A gateway restart: a new session for the same job and handles.
        replayed = await self._async_callKeyed(
            self._newClient(job), masterMessageId=masterMessageId, deadlineTsUnixMs=deadline
        )

        self._assertTheReply(replayed)
        self.assertEqual(len(responder.requests), 1)

    async def test_aReplyItsFirstClientNeverStoredIsRedeliveredAndStored(self) -> None:
        job, responder = await self._async_createSyncJob(gathererAckWindowMillis=_REDELIVERY_ACK_WINDOW_MILLIS)
        masterMessageId = str(uuid.uuid4())
        deadline = self._deadline()
        stoppingClient = self._newClient(job)
        # Its gather worker receives the reply and stops before the fulfil.
        halted = _HeldTransport(stoppingClient, operation="fulfill_promise")
        stoppingCall = asyncio.create_task(
            self._async_callKeyed(stoppingClient, masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)
        )
        await asyncio.wait_for(halted.reached.wait(), timeout=_HANG_GUARD_SECONDS)
        stoppingCall.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stoppingCall
        await stoppingClient.async_close()

        # The next session gets the unacked reply again, stores it, and the
        # repeat returns it.
        replayed = await self._async_callKeyed(
            self._newClient(job), masterMessageId=masterMessageId, deadlineTsUnixMs=deadline
        )

        self._assertTheReply(replayed)
        self.assertEqual(len(responder.requests), 1)

    async def test_aReplyOverTheInlineLimitIsTooLargeForTheFirstCallAndTheRepeat(self) -> None:
        job, responder = await self._async_createSyncJob()
        responder.replyPayload = b"x" * (_DEFAULT_INLINE_LIMIT_BYTES + 1)
        client = self._newClient(job)
        masterMessageId = str(uuid.uuid4())
        deadline = self._deadline()

        with self.assertRaises(KeyedReplyTooLargeError):
            await self._async_callKeyed(client, masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)
        with self.assertRaises(KeyedReplyTooLargeError):
            await self._async_callKeyed(
                self._newClient(job), masterMessageId=masterMessageId, deadlineTsUnixMs=deadline
            )
        self.assertEqual(len(responder.requests), 1)

    async def test_aCallWhoseScatterAnotherRequestLandedFirstWaitsForItsReply(self) -> None:
        job, responder = await self._async_createSyncJob()
        masterMessageId = str(uuid.uuid4())
        deadline = self._deadline()
        slowClient = self._newClient(job)
        # The first request creates the root and stops before its scatter.
        heldScatter = _HeldTransport(slowClient, operation="scatter")
        slowCall = asyncio.create_task(
            self._async_callKeyed(slowClient, masterMessageId=masterMessageId, deadlineTsUnixMs=deadline)
        )
        await asyncio.wait_for(heldScatter.reached.wait(), timeout=_HANG_GUARD_SECONDS)

        # A repeat on another session replays the create, carries the scatter and
        # gets the reply.
        repeat = await self._async_callKeyed(
            self._newClient(job), masterMessageId=masterMessageId, deadlineTsUnixMs=deadline
        )
        self._assertTheReply(repeat)
        # The first request's scatter now finds the receipt; it waits on the root
        # and gets the same reply, with no error.
        heldScatter.release.set()

        self._assertTheReply(await slowCall)
        self.assertEqual(len(responder.requests), 1)

    async def test_aCreateOverTheLiveRootQuotaIsRefusedAndNothingIsScattered(self) -> None:
        job, responder = await self._async_createSyncJob()
        for _ in range(_MAX_LIVE_ROOTS_PER_NAMESPACE):
            created = await self.dataPlane.async_callNodeDataPlaneWithRedirects(
                request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                    request_id=f"fill-{uuid.uuid4()}",
                    create_promise=opnet_substrate_pb2.OpNetSubstrateCreatePromiseRequest(
                        connection_id=job.producerHandle,
                        activation_id=str(uuid.uuid4()),
                        ordinal=0,
                        deadline_unix_micros=self._deadline() * 1000,
                    ),
                ),
                operationName="create_promise",
            )
            self.assertEqual(created.WhichOneof("outcome"), "promise", created)

        with self.assertRaises(KeyedCallQuotaExceededError):
            await self._async_callKeyed(
                self._newClient(job), masterMessageId=str(uuid.uuid4()), deadlineTsUnixMs=self._deadline()
            )

        # Nothing reached the job.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(responder.requestSeen.wait(), timeout=5.0)
        self.assertEqual(responder.requests, [])


if __name__ == "__main__":
    unittest.main()
