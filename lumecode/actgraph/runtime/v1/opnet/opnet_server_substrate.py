# grpclib servicer for OpNet controller RPCs.

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import logging
import re
import uuid
from dataclasses import dataclass
from functools import wraps
from typing import Dict, List, Sequence, Tuple

from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.exceptions import ProtocolError, StreamTerminatedError
from grpclib.server import Stream
from sqlalchemy import select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_grpc, opnet_controller_pb2, opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
    queue_common_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    OpNetSubstrateSyncClient,
    SubstrateSyncClientConfig,
    callQueueId,
    secretFingerprint,
)
from lumecode.actgraph.runtime.v1.opnet.ingress_promise_namespace import ingressPromiseNamespaceId
from lumecode.actgraph.runtime.v1.opnet.kv_store_names import validateKvStoreNames
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import (
    OpNetControllerCollection,
    OpNetNodeStatusSnapshot,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_error import OpNetError, OpNetErrorCode
from lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate import OpNetLinkCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import OpNetNodeCollection, PortInfo
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import (
    SubstrateConfig,
    _channelFromTarget,
)

# The scheme of an explicit link ref. `SubstrateConfig.parseLinkId` accepts
# exactly `braft://<group>/<link id>` or a bare UUID; a handle with this prefix
# is a link ref, anything else a bare handle.
_LINK_REF_SCHEME = "braft://"
# The shape braft's `validateUuidField` accepts: 36 characters, hyphens at
# 8/13/18/23, ASCII hex everywhere else. `uuid.UUID` is looser (it takes
# braces, a `urn:uuid:` prefix, or 32 bare hex digits), so it cannot vouch for
# an id the substrate will store.
_UUID_SHAPE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
from lumecode.crdb.schemas.flow.db_orm_models import (
    TabControllers,
    TabLinks,
    TabPorts,
    t_join_port_link_bindings,
)

logger = logging.getLogger(__name__)
structuredLogger = lumesof_logging.getLogger(__name__)


def _loggableProducerHandle(producerHandle: str, *, groupId: str) -> str:
    """A producer handle as a log may carry it (substrate design §16).

    Verbatim only when it is a link ref exactly as `SubstrateConfig.buildLinkRef`
    makes it for this manager's group: `braft://<groupId>/<link id>`, the link id
    a UUID, all of it single-line printable ASCII, so its length is bounded by
    that shape. Anything else, a `braft://` value with any other content
    included, as a connection ID or a capability would be: only its fingerprint.
    """
    if (
        groupId.isascii()
        and groupId.isprintable()
        and producerHandle.isascii()
        and re.fullmatch(
            rf"{re.escape(_LINK_REF_SCHEME)}{re.escape(groupId)}/{_UUID_SHAPE.pattern}",
            producerHandle,
        )
    ):
        return producerHandle
    return secretFingerprint(producerHandle)


_LINK_CLASS_REGULAR = "REGULAR"
_LINK_CLASS_GATHERER_SUBLINK = "GATHERER_SUBLINK"
# Dataflow model §7.1: a call edge. The OpNet server keeps its row and port
# bindings but creates no queue for it; its call queue is the substrate's.
_LINK_CLASS_CALL = "CALL"
# The `tab_ports.kind` of a call edge's caller and callee ports.
_PORT_KIND_CALL = "CALL"
_PORT_KIND_SERVICE = "SERVICE"
_SCATTER_GATHER_DEFAULT_TIMEOUT_MILLIS = 60000
# Substrate design §8: the prefix of a mutation-fence refusal, an UNAVAILABLE
# result meaning "fenced, retry after resume". It mirrors
# `kMutationFencedPrefix` in the substrate state machine's
# `mutation_fence_message.h`. Such a result is returned at once, not retried.
_MUTATION_FENCED_PREFIX = "MUTATION_FENCED:"
_SYNC_SCATTER_GATHER_SUBPORT_NAME = "sync"
# Substrate design §5.3: a replica's CheckpointReplica waits until it has
# applied F, bounded by this deadline, then snapshots and fsyncs. Under the
# 30-second deadline hibernation design §14.1 gives the RPC.
_REPLICA_CHECKPOINT_TIMEOUT_SECONDS = 20.0
_REPLICA_STATUS_TIMEOUT_SECONDS = 5.0
# Substrate design §5.3: the domain line that starts the checkpoint digest's
# canonical serialization.
_CHECKPOINT_DIGEST_DOMAIN = "opnet-checkpoint-v1"
# The reserved port of a node's Promise task consumer (Promise state design section 6).
PROMISE_TASK_PORT = "__promise_task__"


@dataclass(frozen=True)
class PromiseNamespaceQueueIds:
    """The queues of a node's Promise namespace."""

    task_queue_id: str


@dataclass(frozen=True)
class _ReplicaCheckpointOutcome:
    """One voting replica's answers to CheckpointReplica and GetReplicaStatus."""

    target: str
    checkpoint: opnet_substrate_pb2.OpNetSubstrateCheckpointReplicaResponse | None
    status: opnet_substrate_pb2.OpNetSubstrateGetReplicaStatusResponse | None
    # Empty when the replica's checkpoint is complete.
    failure: str

    def displayName(self) -> str:
        """The replica's node id when its status was read, else its target."""
        if self.status is not None and self.status.node_id:
            return self.status.node_id
        return self.target


def checkpointDigest(
    *,
    fenceIndex: int,
    replicas: Sequence[opnet_controller_pb2.OpNetReplicaCheckpoint],
) -> bytes:
    """SHA-256 over the checkpoint's canonical serialization (substrate design §5.3).

    The serialization is UTF-8 text, one line per item, each ending in "\n":
    the domain line `opnet-checkpoint-v1`, then `fence_index:<F>`, then for each
    replica in ascending order of its node id's UTF-8 bytes
    `replica:<n>:<node_id>:<m>:<claim_name>:<snapshot_index>:<0|1>`, where n and m
    are the UTF-8 byte lengths of the two strings and the last field is
    fsync_complete. Integers are unsigned decimal with no leading zeros. Not a
    protobuf serialization, which is not canonical across languages (hibernation
    design §7.2).
    """
    lines = [_CHECKPOINT_DIGEST_DOMAIN, f"fence_index:{int(fenceIndex)}"]
    for replica in sorted(replicas, key=lambda entry: entry.node_id.encode("utf-8")):
        nodeId = replica.node_id
        claimName = replica.claim_name
        lines.append(
            f"replica:{len(nodeId.encode('utf-8'))}:{nodeId}"
            f":{len(claimName.encode('utf-8'))}:{claimName}"
            f":{int(replica.snapshot_index)}:{1 if replica.fsync_complete else 0}"
        )
    canonical = "".join(f"{line}\n" for line in lines)
    return hashlib.sha256(canonical.encode("utf-8")).digest()


def _rpcExceptionTrap(rpcName: str):
    def _decorator(rpcMethod):
        @wraps(rpcMethod)
        async def _wrapped(self, *args, **kwargs):
            try:
                return await rpcMethod(self, *args, **kwargs)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "OpNet service rpc exception trap service=%s rpc=%s",
                    self.__class__.__name__,
                    rpcName,
                )
                raise

        return _wrapped

    return _decorator

def _grpc_status_from_opnet(code: OpNetErrorCode) -> Status:
    """Convert an OpNet error code into the matching gRPC status."""
    try:
        return Status[code.name]
    except (KeyError, ValueError):  # pragma: no cover - defensive: unknown code values
        return Status.UNKNOWN

def _grpc_status_from_substrate_result_code(code: int) -> Status:
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
        return Status.OK
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT:
        return Status.INVALID_ARGUMENT
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND:
        return Status.NOT_FOUND
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS:
        return Status.ALREADY_EXISTS
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION:
        return Status.FAILED_PRECONDITION
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE:
        return Status.UNAVAILABLE
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_INTERNAL:
        return Status.INTERNAL
    if code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_PERMISSION_DENIED:
        return Status.PERMISSION_DENIED
    return Status.UNKNOWN


class OpNetControllerService(opnet_controller_grpc.OpNetControllerBase):
    """Async grpclib servicer that fronts the OpNet controller collections."""

    def __init__(
        self,
        *,
        controller_collection: OpNetControllerCollection,
        link_collection: OpNetLinkCollection,
        node_session_maker: async_sessionmaker[AsyncSession],
        manager_service: OpNetManagerService,
    ) -> None:
        self._controller_collection = controller_collection
        self._node_collection: OpNetNodeCollection = controller_collection.getNodeCollection()
        self._link_collection = link_collection  # retained for future RPC expansion
        self._node_session_maker = node_session_maker
        # Reaches the substrate manager for the node's Promise namespace.
        self._manager_service = manager_service

    @_rpcExceptionTrap("Connect")
    async def Connect(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetConnectionRequest,
            opnet_controller_pb2.OpNetConnectionResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "Connect")
        node_id = self._parse_uuid(request.node_id, "node_id")
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "Connect",
                lumesof_logging.LUMESOF_NODE_ID: str(node_id),
            }
        ):
            structuredLogger.info(
                "Connect request received",
                event="lumeflow.opnet.connect.received",
            )
            # Before anything is bound or activated: a missing or wrong token
            # returns no binding (substrate design §16).
            await self._async_requireNodeBindToken(
                rpcName="Connect",
                node_id=node_id,
                presentedToken=request.node_bind_token,
            )
            # Read before async_connect activates anything, so a failed read
            # leaves the node unconnected (dataflow model §6.1).
            try:
                kvStores = await self._node_collection.async_getNodeKvStores(
                    session_maker=self._node_session_maker,
                    node_id=node_id,
                )
            except OpNetError as exc:
                self._abort_with_opnet_error(exc)
            result, connections = await self._node_collection.async_connect(
                session_maker=self._node_session_maker,
                node_id=node_id,
                ports=request.ports,
            )
            if not result.ok:
                message = result.message or "Failed to connect node."
                structuredLogger.info(
                    "Connect failed",
                    event="lumeflow.opnet.connect.failed",
                    attrs={"details": message},
                )
                raise GRPCError(Status.FAILED_PRECONDITION, message)

            response = opnet_controller_pb2.OpNetConnectionResponse()
            if connections:
                await self._async_fillCallConnectionLinkRefs(node_id=node_id, connections=connections)
                response.connections.extend(connections)
            response.connections.extend(await self._async_buildPromiseConnections(node_id=node_id))
            response.kv_stores.extend(kvStores)
            response.gatherer_subport_disallow_explicit_link_name = True
            structuredLogger.info(
                "Connect completed",
                event="lumeflow.opnet.connect.completed",
                attrs={"connection_count": len(connections)},
            )
            await stream.send_message(response)

    async def _async_requireNodeBindToken(
        self,
        *,
        rpcName: str,
        node_id: uuid.UUID,
        presentedToken: str,
    ) -> None:
        """Refuse `PERMISSION_DENIED` unless `presentedToken` is the node's
        bind token, which the substrate derives for the node's job. Every
        controller RPC that names a node calls this before any effect
        (substrate design §16).

        The comparison is constant-time. An unknown node with a token is
        refused exactly like a wrong token, so the answer does not reveal
        whether a node id exists. Only fingerprints are logged.
        """
        if not presentedToken:
            structuredLogger.info(
                f"{rpcName} refused: no node bind token",
                event="lumeflow.opnet.controller.bind_token_refused",
                attrs={"rpc": rpcName, "reason": "missing"},
            )
            raise GRPCError(Status.PERMISSION_DENIED, "node_bind_token is required.")
        try:
            expectedToken = await self._manager_service.async_getNodeBindTokenForNode(node_id=node_id)
        except GRPCError as exc:
            if exc.status != Status.NOT_FOUND:
                raise
            structuredLogger.info(
                f"{rpcName} refused: node bind token for an unknown node",
                event="lumeflow.opnet.controller.bind_token_refused",
                attrs={
                    "rpc": rpcName,
                    "reason": "unknown_node",
                    "presented_token_fingerprint": secretFingerprint(presentedToken),
                },
            )
            raise GRPCError(Status.PERMISSION_DENIED, "node_bind_token does not match the node.") from None
        if not hmac.compare_digest(
            presentedToken.encode("utf-8"),
            expectedToken.encode("utf-8"),
        ):
            structuredLogger.info(
                f"{rpcName} refused: wrong node bind token",
                event="lumeflow.opnet.controller.bind_token_refused",
                attrs={
                    "rpc": rpcName,
                    "reason": "mismatch",
                    "presented_token_fingerprint": secretFingerprint(presentedToken),
                    "expected_token_fingerprint": secretFingerprint(expectedToken),
                },
            )
            raise GRPCError(Status.PERMISSION_DENIED, "node_bind_token does not match the node.")

    async def _async_fillCallConnectionLinkRefs(
        self,
        *,
        node_id: uuid.UUID,
        connections: list[opnet_types_pb2.OpNetConnection],
    ) -> None:
        """Point the node's CALL and SERVICE connections at their call queues.

        A CALL port is a producer binding on the call queue of the call link it
        binds to; a SERVICE port is a consumer binding on its own call queue
        (sidecar design §13.1, §13.3). The node collection leaves their link
        refs empty: a call link has no queue of its own.
        """
        callConnections = [
            connection
            for connection in connections
            if connection.port_type in (opnet_types_pb2.OpNetPort.CALL, opnet_types_pb2.OpNetPort.SERVICE)
        ]
        if not callConnections:
            return
        node = self._node_collection.getCachedNode(node_id)
        if node is None:
            node = await self._node_collection.async_getNode(
                session_maker=self._node_session_maker,
                node_id=node_id,
            )
        linkRefsByPort = await self._manager_service.async_getCallQueueLinkRefsForNode(
            controller_id=node.controller_id,
            node_id=node_id,
        )
        for connection in callConnections:
            linkRef = linkRefsByPort.get(connection.port_name)
            if not linkRef:
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Port {connection.port_name} is not bound to a call link.",
                )
            connection.link_ref = linkRef
        structuredLogger.info(
            "Connect bound the call ports to their call queues",
            event="lumeflow.opnet.connect.call_ports_bound",
            attrs={"call_port_count": len(callConnections)},
        )

    async def _async_buildPromiseConnections(
        self,
        *,
        node_id: uuid.UUID,
    ) -> list[opnet_types_pb2.OpNetConnection]:
        """The node's consumer bindings on its Promise namespace queues.

        A node in a Promise namespace gets an ingress port named
        `__promise_task__` on the namespace task queue (Promise state design
        section 6). A node in no namespace gets none.
        """
        node = self._node_collection.getCachedNode(node_id)
        if node is None:
            node = await self._node_collection.async_getNode(
                session_maker=self._node_session_maker,
                node_id=node_id,
            )
        queueIds = await self._manager_service.async_getPromiseNamespaceQueueIds(
            controller_id=node.controller_id,
            node_id=node_id,
        )
        if queueIds is None:
            return []
        return [
            opnet_types_pb2.OpNetConnection(
                port_name=PROMISE_TASK_PORT,
                link_ref=self._manager_service.buildPromiseTaskLinkRef(task_queue_id=queueIds.task_queue_id),
                port_type=opnet_types_pb2.OpNetPort.INGRESS,
            )
        ]

    @_rpcExceptionTrap("DeactivatePort")
    async def DeactivatePort(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetDeactivatePortRequest,
            opnet_controller_pb2.OpNetDeactivateResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "DeactivatePort")
        node_id = self._parse_uuid(request.node_id, "node_id")
        await self._async_requireNodeBindToken(
            rpcName="DeactivatePort",
            node_id=node_id,
            presentedToken=request.node_bind_token,
        )
        closure_reasons = dict(request.closure_reasons)
        if not closure_reasons:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "closure_reasons must include at least one port entry.",
            )

        try:
            result, per_port = await self._node_collection.async_deactivatePorts(
                session_maker=self._node_session_maker,
                node_id=node_id,
                closure_reasons=closure_reasons,
            )
        except OpNetError as exc:
            self._abort_with_opnet_error(exc)

        await stream.send_message(self._build_deactivate_response(result, per_port))

    @_rpcExceptionTrap("DeactivateAll")
    async def DeactivateAll(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetDeactivateAllRequest,
            opnet_controller_pb2.OpNetDeactivateResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "DeactivateAll")
        node_id = self._parse_uuid(request.node_id, "node_id")
        await self._async_requireNodeBindToken(
            rpcName="DeactivateAll",
            node_id=node_id,
            presentedToken=request.node_bind_token,
        )
        try:
            result, per_port = await self._node_collection.async_deactivateAll(
                session_maker=self._node_session_maker,
                node_id=node_id,
                reason=request.reason or None,
            )
        except OpNetError as exc:
            self._abort_with_opnet_error(exc)

        await stream.send_message(self._build_deactivate_response(result, per_port))

    @_rpcExceptionTrap("SendHeartbeat")
    async def SendHeartbeat(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetSendHeatbeatRequest,
            opnet_controller_pb2.OpNetSendHeartbeatResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "SendHeartbeat")
        node_id = self._parse_uuid(request.node_id, "node_id")
        await self._async_requireNodeBindToken(
            rpcName="SendHeartbeat",
            node_id=node_id,
            presentedToken=request.node_bind_token,
        )
        if not request.HasField("hb"):
            raise GRPCError(Status.INVALID_ARGUMENT, "hb must be provided.")
        response_proto = await self._controller_collection.async_captureHeartbeat(
            node_id=node_id,
            heartbeat=request.hb,
        )
        response = opnet_controller_pb2.OpNetSendHeartbeatResponse()
        response.resp.CopyFrom(response_proto)
        await stream.send_message(response)

    async def _recv_request(
        self,
        stream: Stream[object, object],
        rpc_name: str,
    ) -> object:
        request = await stream.recv_message()
        if request is None:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{rpc_name} request missing payload.")
        return request

    def _parse_uuid(
        self,
        raw_value: str,
        field_name: str,
    ) -> uuid.UUID:
        if not raw_value:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{field_name} must be provided.")
        try:
            return uuid.UUID(raw_value)
        except ValueError:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{field_name} must be a valid UUID string.")

    def _abort_with_opnet_error(
        self,
        error: OpNetError,
    ) -> None:
        status = _grpc_status_from_opnet(error.code)
        structuredLogger.info(
            "RPC aborted",
            event="lumeflow.opnet.rpc.aborted",
            attrs={
                "grpc_status": status.name,
                "opnet_error_code": error.code.name,
                "details": error.message,
            },
        )
        raise GRPCError(status, error.message)

    @staticmethod
    def _build_deactivate_response(
        result: opnet_types_pb2.Result,
        per_port: Dict[str, opnet_types_pb2.Result],
    ) -> opnet_controller_pb2.OpNetDeactivateResponse:
        response = opnet_controller_pb2.OpNetDeactivateResponse()
        response.result.CopyFrom(result)
        for port_name, status in per_port.items():
            response.per_connection_status[port_name].CopyFrom(status)
        return response


class OpNetManagerService(opnet_controller_grpc.OpNetManagerServiceBase):
    """Async grpclib servicer for OpNet management RPCs (stubbed)."""

    _SUBSTRATE_UNARY_MAX_ATTEMPTS = 8
    _SUBSTRATE_UNARY_BACKOFF_BASE_SECONDS = 0.05
    _SUBSTRATE_UNARY_BACKOFF_MAX_SECONDS = 0.5

    def __init__(
        self,
        *,
        controller_collection: OpNetControllerCollection,
        controller_session_maker: async_sessionmaker[AsyncSession],
    ) -> None:
        self._controller_collection = controller_collection
        self._controller_session_maker = controller_session_maker
        self._cluster_id = controller_collection._cluster_id
        self._usecase = controller_collection._usecase
        self._link_collection = controller_collection.getLinkCollection()
        self._node_collection = controller_collection.getNodeCollection()
        self._substrateConfig: SubstrateConfig = controller_collection.getSubstrateConfig()
        self._injectorLock = asyncio.Lock()
        self._injectorProducerHandles: dict[tuple[uuid.UUID, uuid.UUID], str] = {}
        self._scattererLock = asyncio.Lock()
        self._scattererHandles: dict[tuple[uuid.UUID, uuid.UUID, str], str] = {}
        self._gathererConsumerLock = asyncio.Lock()
        self._gathererConsumerHandles: dict[tuple[uuid.UUID, uuid.UUID, str, int], str] = {}
        self._syncScatterGatherLock = asyncio.Lock()
        self._syncScatterGatherHandles: dict[
            tuple[uuid.UUID, uuid.UUID, uuid.UUID, str, int],
            tuple[str, str, str],
        ] = {}
        self._preferredSubstrateManagerTarget = (self._substrateConfig.managerTarget or "").strip()
        self._preferredSubstrateNodeTarget = (self._substrateConfig.nodeTarget or "").strip()
        self._substrateManagerRotationIndex = 0
        self._substrateNodeRotationIndex = 0
        self._substrateDataPlaneClient: OpNetSubstrateSyncClient | None = None
        # Operator nodes' bind tokens by (job id, node id), filled on the first
        # successful substrate fetch for a controller RPC so heartbeats do not
        # each cost a substrate call. A token is fixed for its job's lifetime,
        # so entries never expire; they are dropped when the node or the job
        # is deleted. Secrets: never logged.
        self._nodeBindTokenCache: dict[tuple[uuid.UUID, uuid.UUID], str] = {}

    def _getSubstrateManagerTarget(self) -> str:
        targets = self._getSubstrateManagerTargets()
        if len(targets) == 0:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "substrate manager target is not configured.",
            )
        preferredTarget = self._canonicalizeSubstrateSeedTarget(
            target=self._preferredSubstrateManagerTarget,
        )
        if preferredTarget:
            return preferredTarget
        return targets[0]

    def _getSubstrateManagerTargets(self) -> tuple[str, ...]:
        return self._buildSubstrateSeedTargets(
            primaryTarget=self._substrateConfig.managerTarget,
            extraTargets=self._substrateConfig.managerTargets,
        )

    def _setSubstrateManagerTargetHint(
        self,
        *,
        target: str,
    ) -> None:
        cleanedTarget = self._canonicalizeSubstrateSeedTarget(target=target)
        if not cleanedTarget:
            return
        self._preferredSubstrateManagerTarget = cleanedTarget

    def _getSubstrateNodeTarget(self) -> str:
        targets = self._getSubstrateNodeTargets()
        if len(targets) == 0:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "substrate node target is not configured.",
            )
        preferredTarget = self._canonicalizeSubstrateSeedTarget(
            target=self._preferredSubstrateNodeTarget,
        )
        if preferredTarget:
            return preferredTarget
        return targets[0]

    def _getSubstrateNodeTargets(self) -> tuple[str, ...]:
        return self._buildSubstrateSeedTargets(
            primaryTarget=self._substrateConfig.nodeTarget,
            extraTargets=self._substrateConfig.nodeTargets,
        )

    def _setSubstrateNodeTargetHint(
        self,
        *,
        target: str,
    ) -> None:
        cleanedTarget = self._canonicalizeSubstrateSeedTarget(target=target)
        if not cleanedTarget:
            return
        self._preferredSubstrateNodeTarget = cleanedTarget
        substrateDataPlaneClient = self._substrateDataPlaneClient
        if substrateDataPlaneClient is not None:
            substrateDataPlaneClient.setLeaderHint(cleanedTarget)

    def _getSubstrateDataPlaneClient(self) -> OpNetSubstrateSyncClient:
        substrateDataPlaneClient = self._substrateDataPlaneClient
        if substrateDataPlaneClient is None:
            substrateDataPlaneClient = self._buildSubstrateDataPlaneClient()
            self._substrateDataPlaneClient = substrateDataPlaneClient
            return substrateDataPlaneClient
        substrateDataPlaneClient.setLeaderHint(self._getSubstrateNodeTarget())
        return substrateDataPlaneClient

    @staticmethod
    def _canonicalizeSubstrateSeedTarget(*, target: str) -> str:
        cleanedTarget = (target or "").strip()
        if not cleanedTarget:
            return ""
        try:
            parsed = NetTarget.parseTarget(cleanedTarget)
        except ValueError:
            return ""
        path = parsed.getPath()
        if path is not None:
            return f"unix://{path}"
        host = parsed.getHost()
        port = parsed.getPort()
        if host is None or port is None:
            return ""
        targetScheme = "tls" if parsed.isTls() else "tcp"
        return f"{targetScheme}://{host}:{port}"

    @classmethod
    def _buildSubstrateSeedTargets(
        cls,
        *,
        primaryTarget: str,
        extraTargets: Sequence[str],
    ) -> tuple[str, ...]:
        orderedTargets: list[str] = []
        seenTargets: set[str] = set()
        for target in [primaryTarget, *list(extraTargets)]:
            canonicalTarget = cls._canonicalizeSubstrateSeedTarget(target=target)
            if not canonicalTarget or canonicalTarget in seenTargets:
                continue
            orderedTargets.append(canonicalTarget)
            seenTargets.add(canonicalTarget)
        return tuple(orderedTargets)

    @staticmethod
    def _quorumFailureThreshold(seedTargets: Sequence[str]) -> int:
        return (len(seedTargets) // 2) + 1

    @staticmethod
    def _orderedSeedTargets(
        *,
        seedTargets: Sequence[str],
        preferredTarget: str,
        rotationIndex: int,
    ) -> tuple[str, ...]:
        if len(seedTargets) == 0:
            return ()
        preferredCanonical = OpNetManagerService._canonicalizeSubstrateSeedTarget(
            target=preferredTarget,
        )
        rotatedTargets = [
            seedTargets[(rotationIndex + index) % len(seedTargets)]
            for index in range(len(seedTargets))
        ]
        if not preferredCanonical:
            return tuple(rotatedTargets)
        orderedTargets = [preferredCanonical]
        orderedTargets.extend(target for target in rotatedTargets if target != preferredCanonical)
        return tuple(orderedTargets)

    @staticmethod
    def _nextRotationIndex(
        *,
        seedTargets: Sequence[str],
        successfulTarget: str,
    ) -> int:
        if len(seedTargets) == 0:
            return 0
        try:
            successfulIndex = list(seedTargets).index(successfulTarget)
        except ValueError:
            return 0
        return (successfulIndex + 1) % len(seedTargets)

    @staticmethod
    def _nextSeedTargetAfter(
        *,
        seedTargets: Sequence[str],
        currentTarget: str,
    ) -> str:
        if len(seedTargets) == 0:
            return ""
        try:
            currentIndex = list(seedTargets).index(currentTarget)
        except ValueError:
            for target in seedTargets:
                if target != currentTarget:
                    return target
            return ""
        for offset in range(1, len(seedTargets)):
            candidate = seedTargets[(currentIndex + offset) % len(seedTargets)]
            if candidate != currentTarget:
                return candidate
        return ""

    def _buildSubstrateDataPlaneClient(self) -> OpNetSubstrateSyncClient:
        return OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=self._getSubstrateNodeTarget(),
                nodeTargets=self._getSubstrateNodeTargets(),
                producerHandle="",
                returnConsumerHandle="",
                returnQueueLinkRef="",
                caCertPath=self._substrateConfig.caCertPath,
            ),
            requireHandles=False,
        )

    def _getPendingAckMaxDurationMillis(self) -> int:
        pendingAckMaxDurationMillis = int(self._substrateConfig.pendingAckMaxDurationMillis)
        if pendingAckMaxDurationMillis <= 0:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "pending_ack_max_duration_millis must be > 0.",
            )
        return pendingAckMaxDurationMillis

    @classmethod
    def _unaryRetryBackoffSeconds(cls, attempt: int) -> float:
        return min(
            cls._SUBSTRATE_UNARY_BACKOFF_BASE_SECONDS * (2 ** max(attempt, 0)),
            cls._SUBSTRATE_UNARY_BACKOFF_MAX_SECONDS,
        )

    @staticmethod
    def _isRetryableUnaryTransportError(error: Exception) -> bool:
        if isinstance(error, OSError):
            return True
        if isinstance(error, GRPCError):
            return error.status in (Status.UNAVAILABLE, Status.CANCELLED, Status.DEADLINE_EXCEEDED)
        return False

    def _createSubstrateManagerClientForTarget(
        self,
        *,
        target: str,
    ) -> tuple[Channel, opnet_substrate_grpc.OpNetSubstrateManagerServiceStub]:
        cleanedTarget = (target or "").strip()
        if not cleanedTarget:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "substrate manager target is not configured.",
            )
        try:
            channel = _channelFromTarget(
                cleanedTarget,
                caCertPath=self._substrateConfig.caCertPath,
            )
        except ValueError as exc:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"invalid substrate manager target: {exc}",
            ) from exc
        return channel, opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel)

    @staticmethod
    def _resolveSubstrateRedirectTarget(
        *,
        current_target: str,
        redirect_target: str,
    ) -> str | None:
        cleanedRedirectTarget = (redirect_target or "").strip()
        if not cleanedRedirectTarget:
            return None

        if "://" not in cleanedRedirectTarget:
            host = cleanedRedirectTarget.split(":", 1)[0].strip()
            if not host:
                return None
            try:
                parsedCurrentTarget = NetTarget.parseTarget(current_target)
            except ValueError:
                return None
            servicePort = parsedCurrentTarget.getPort()
            if servicePort is None:
                return None
            targetScheme = "tls" if parsedCurrentTarget.isTls() else "tcp"
            return f"{targetScheme}://{host}:{servicePort}"

        try:
            parsedHint = NetTarget.parseTarget(cleanedRedirectTarget)
        except ValueError:
            return None
        if parsedHint.getPath() is not None:
            return f"unix://{parsedHint.getPath()}"
        host = parsedHint.getHost()
        port = parsedHint.getPort()
        if host is None or port is None:
            return None
        targetScheme = "tls" if parsedHint.isTls() else "tcp"
        return f"{targetScheme}://{host}:{port}"

    @staticmethod
    def _canonicalizeSubstrateReachableTarget(*, target: str) -> str:
        cleanedTarget = (target or "").strip()
        if not cleanedTarget:
            raise GRPCError(Status.FAILED_PRECONDITION, "substrate target is not configured.")
        if "://" not in cleanedTarget and ":" in cleanedTarget:
            cleanedTarget = f"tcp://{cleanedTarget}"
        try:
            parsed = NetTarget.parseTarget(cleanedTarget)
        except ValueError as exc:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"invalid substrate target: {exc}",
            ) from exc
        path = parsed.getPath()
        if path is not None:
            return f"unix://{path}"
        host = parsed.getHost()
        port = parsed.getPort()
        if host is None or port is None:
            raise GRPCError(Status.FAILED_PRECONDITION, "invalid substrate target.")
        targetScheme = "tls" if parsed.isTls() else "tcp"
        return f"{targetScheme}://{host}:{port}"

    def _injectSubstrateReachableAddress(
        self,
        *,
        request,
        target: str,
        operation: str,
    ) -> None:
        if request is None:
            raise GRPCError(Status.INTERNAL, f"{operation} request must be provided.")
        if not hasattr(request, "reachable_address"):
            raise GRPCError(
                Status.INTERNAL,
                f"{operation} request does not define reachable_address.",
            )
        request.reachable_address = self._canonicalizeSubstrateReachableTarget(target=target)

    async def _async_callSubstrateManagerWithLeaderRedirect(
        self,
        *,
        operation: str,
        request_factory,
        rpc_name: str,
        max_redirects: int = _SUBSTRATE_UNARY_MAX_ATTEMPTS,
    ):
        seedTargets = self._getSubstrateManagerTargets()
        if len(seedTargets) == 0:
            raise GRPCError(Status.FAILED_PRECONDITION, "substrate manager target is not configured.")
        orderedTargets = list(
            self._orderedSeedTargets(
                seedTargets=seedTargets,
                preferredTarget=self._preferredSubstrateManagerTarget,
                rotationIndex=self._substrateManagerRotationIndex,
            )
        )
        queuedTargets: list[str] = list(orderedTargets)
        visitedTargets: set[str] = set()
        failedSeedTargets: set[str] = set()
        quorumFailureThreshold = self._quorumFailureThreshold(seedTargets)
        for attempt in range(max_redirects):
            if len(queuedTargets) == 0:
                break
            target = queuedTargets.pop(0)
            visitedTargets.add(target)
            channel, substrateManagerClient = self._createSubstrateManagerClientForTarget(target=target)
            try:
                request = request_factory()
                self._injectSubstrateReachableAddress(
                    request=request,
                    target=target,
                    operation=operation,
                )
                response = await getattr(substrateManagerClient, rpc_name)(request)
            except (GRPCError, OSError) as exc:
                if (
                    self._isRetryableUnaryTransportError(exc) and
                    attempt + 1 < max_redirects
                ):
                    if target in seedTargets:
                        failedSeedTargets.add(target)
                    structuredLogger.warning(
                        "Substrate manager unary transient transport failure; retrying",
                        event="lumeflow.opnet.substrate.manager.retry.transport",
                        attrs={
                            "operation": operation,
                            "target": target,
                            "attempt": attempt + 1,
                            "details": str(exc),
                        },
                    )
                    if len(failedSeedTargets) >= quorumFailureThreshold:
                        break
                    await asyncio.sleep(self._unaryRetryBackoffSeconds(attempt))
                    continue
                if isinstance(exc, GRPCError):
                    raise
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"failed to contact substrate manager for {operation}: {exc}",
                ) from exc
            finally:
                channel.close()

            outcomeCase = response.WhichOneof("outcome")
            if outcomeCase == "result":
                if (
                    response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE and
                    not response.result.message.startswith(_MUTATION_FENCED_PREFIX) and
                    attempt + 1 < max_redirects
                ):
                    structuredLogger.warning(
                        "Substrate manager unary transient unavailable result; retrying",
                        event="lumeflow.opnet.substrate.manager.retry.unavailable",
                        attrs={
                            "operation": operation,
                            "target": target,
                            "attempt": attempt + 1,
                            "details": response.result.message,
                        },
                    )
                    await asyncio.sleep(self._unaryRetryBackoffSeconds(attempt))
                    continue
                self._setSubstrateManagerTargetHint(target=target)
                self._substrateManagerRotationIndex = self._nextRotationIndex(
                    seedTargets=seedTargets,
                    successfulTarget=target,
                )
                return response
            if outcomeCase != "redirect":
                raise GRPCError(
                    Status.INTERNAL,
                    f"{operation} returned unexpected outcome: {outcomeCase or 'unset'}",
                )

            redirectTarget = self._resolveSubstrateRedirectTarget(
                current_target=target,
                redirect_target=response.redirect.target,
            )
            if not redirectTarget:
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"{operation} returned redirect without a valid target.",
                )
            if redirectTarget == target:
                alternateTarget = self._nextSeedTargetAfter(
                    seedTargets=seedTargets,
                    currentTarget=target,
                )
                structuredLogger.warning(
                    "Substrate manager self-redirect requested; rotating to alternate target",
                    event="lumeflow.opnet.substrate.manager.redirect.self",
                    attrs={
                        "operation": operation,
                        "target": target,
                        "alternate_target": alternateTarget,
                        "attempt": attempt + 1,
                    },
                )
                if alternateTarget:
                    self._setSubstrateManagerTargetHint(target=alternateTarget)
                    with contextlib.suppress(ValueError):
                        queuedTargets.remove(alternateTarget)
                    queuedTargets.insert(0, alternateTarget)
                await asyncio.sleep(self._unaryRetryBackoffSeconds(attempt))
                continue
            if redirectTarget in visitedTargets:
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"{operation} redirect loop detected for target={redirectTarget}.",
                )

            structuredLogger.info(
                "Substrate manager redirect requested",
                event="lumeflow.opnet.substrate.manager.redirect",
                attrs={
                    "operation": operation,
                    "from_target": target,
                    "to_target": redirectTarget,
                    "details": f"redirect_target={response.redirect.target}",
                },
            )
            self._setSubstrateManagerTargetHint(target=redirectTarget)
            if redirectTarget not in visitedTargets:
                queuedTargets.insert(0, redirectTarget)

        raise GRPCError(Status.UNAVAILABLE, f"substrate manager retries exhausted during {operation}.")

    def _createSubstrateNodeClientForTarget(
        self,
        *,
        target: str,
    ) -> tuple[Channel, opnet_substrate_grpc.OpNetSubstrateNodeServiceStub]:
        cleanedTarget = (target or "").strip()
        if not cleanedTarget:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "substrate node target is not configured.",
            )
        try:
            channel = _channelFromTarget(
                cleanedTarget,
                caCertPath=self._substrateConfig.caCertPath,
            )
        except ValueError as exc:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"invalid substrate node target: {exc}",
            ) from exc
        return channel, opnet_substrate_grpc.OpNetSubstrateNodeServiceStub(channel)

    async def _async_callSubstrateNodeUnaryWithLeaderRedirect(
        self,
        *,
        operation: str,
        request_factory,
        rpc_name: str,
        max_redirects: int = _SUBSTRATE_UNARY_MAX_ATTEMPTS,
    ):
        seedTargets = self._getSubstrateNodeTargets()
        if len(seedTargets) == 0:
            raise GRPCError(Status.FAILED_PRECONDITION, "substrate node target is not configured.")
        orderedTargets = list(
            self._orderedSeedTargets(
                seedTargets=seedTargets,
                preferredTarget=self._preferredSubstrateNodeTarget,
                rotationIndex=self._substrateNodeRotationIndex,
            )
        )
        queuedTargets: list[str] = list(orderedTargets)
        visitedTargets: set[str] = set()
        failedSeedTargets: set[str] = set()
        quorumFailureThreshold = self._quorumFailureThreshold(seedTargets)
        for attempt in range(max_redirects):
            if len(queuedTargets) == 0:
                break
            target = queuedTargets.pop(0)
            visitedTargets.add(target)
            channel, nodeClient = self._createSubstrateNodeClientForTarget(target=target)
            try:
                request = request_factory()
                self._injectSubstrateReachableAddress(
                    request=request,
                    target=target,
                    operation=operation,
                )
                response = await getattr(nodeClient, rpc_name)(request)
            except (GRPCError, OSError) as exc:
                if (
                    self._isRetryableUnaryTransportError(exc) and
                    attempt + 1 < max_redirects
                ):
                    if target in seedTargets:
                        failedSeedTargets.add(target)
                    structuredLogger.warning(
                        "Substrate node unary transient transport failure; retrying",
                        event="lumeflow.opnet.substrate.node.retry.transport",
                        attrs={
                            "operation": operation,
                            "target": target,
                            "attempt": attempt + 1,
                            "details": str(exc),
                        },
                    )
                    if len(failedSeedTargets) >= quorumFailureThreshold:
                        break
                    await asyncio.sleep(self._unaryRetryBackoffSeconds(attempt))
                    continue
                if isinstance(exc, GRPCError):
                    raise
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"failed to contact substrate node for {operation}: {exc}",
                ) from exc
            finally:
                channel.close()

            outcomeCase = response.WhichOneof("outcome")
            if outcomeCase == "result":
                if (
                    response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE and
                    not response.result.message.startswith(_MUTATION_FENCED_PREFIX) and
                    attempt + 1 < max_redirects
                ):
                    structuredLogger.warning(
                        "Substrate node unary transient unavailable result; retrying",
                        event="lumeflow.opnet.substrate.node.retry.unavailable",
                        attrs={
                            "operation": operation,
                            "target": target,
                            "attempt": attempt + 1,
                            "details": response.result.message,
                        },
                    )
                    await asyncio.sleep(self._unaryRetryBackoffSeconds(attempt))
                    continue
                self._setSubstrateNodeTargetHint(target=target)
                self._substrateNodeRotationIndex = self._nextRotationIndex(
                    seedTargets=seedTargets,
                    successfulTarget=target,
                )
                return response
            if outcomeCase != "redirect":
                raise GRPCError(
                    Status.INTERNAL,
                    f"{operation} returned unexpected outcome: {outcomeCase or 'unset'}",
                )

            redirectTarget = self._resolveSubstrateRedirectTarget(
                current_target=target,
                redirect_target=response.redirect.target,
            )
            if not redirectTarget:
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"{operation} returned redirect without a valid target.",
                )
            if redirectTarget == target:
                alternateTarget = self._nextSeedTargetAfter(
                    seedTargets=seedTargets,
                    currentTarget=target,
                )
                structuredLogger.warning(
                    "Substrate node self-redirect requested; rotating to alternate target",
                    event="lumeflow.opnet.substrate.node.redirect.self",
                    attrs={
                        "operation": operation,
                        "target": target,
                        "alternate_target": alternateTarget,
                        "attempt": attempt + 1,
                    },
                )
                if alternateTarget:
                    self._setSubstrateNodeTargetHint(target=alternateTarget)
                    with contextlib.suppress(ValueError):
                        queuedTargets.remove(alternateTarget)
                    queuedTargets.insert(0, alternateTarget)
                await asyncio.sleep(self._unaryRetryBackoffSeconds(attempt))
                continue
            if redirectTarget in visitedTargets:
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"{operation} redirect loop detected for target={redirectTarget}.",
                )

            structuredLogger.info(
                "Substrate node redirect requested",
                event="lumeflow.opnet.substrate.node.redirect",
                attrs={
                    "operation": operation,
                    "from_target": target,
                    "to_target": redirectTarget,
                    "details": f"redirect_target={response.redirect.target}",
                },
            )
            self._setSubstrateNodeTargetHint(target=redirectTarget)
            if redirectTarget not in visitedTargets:
                queuedTargets.insert(0, redirectTarget)

        raise GRPCError(Status.UNAVAILABLE, f"substrate node retries exhausted during {operation}.")

    @staticmethod
    def _getUnaryResultOrRaise(
        *,
        response,
        operation: str,
    ):
        outcomeCase = response.WhichOneof("outcome")
        if outcomeCase == "result":
            return response.result
        if outcomeCase == "redirect":
            raise GRPCError(
                Status.UNAVAILABLE,
                f"{operation} returned redirect outcome without retry handling.",
            )
        raise GRPCError(
            Status.INTERNAL,
            f"{operation} returned unexpected outcome: {outcomeCase or 'unset'}",
        )

    @staticmethod
    def _getDataPlaneResultOrRaise(
        *,
        response: opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse,
        operation: str,
    ) -> opnet_substrate_pb2.OpNetSubstrateResult:
        outcomeCase = response.WhichOneof("outcome")
        if outcomeCase == "result":
            return response.result
        raise GRPCError(
            Status.INTERNAL,
            f"{operation} expected data-plane result outcome but got: {outcomeCase or 'unset'}",
        )

    @staticmethod
    def _ensureSubstrateResultOk(
        *,
        result,
        operation: str,
        allowAlreadyExists: bool = False,
        allowNotFound: bool = False,
    ) -> None:
        resultCode = result.code
        if resultCode == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK:
            return
        if (
            allowAlreadyExists
            and resultCode == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS
        ):
            return
        if allowNotFound and resultCode == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND:
            return

        grpcStatus = _grpc_status_from_substrate_result_code(resultCode)
        message = result.message or f"{operation} failed in substrate manager."
        raise GRPCError(grpcStatus, message)

    @staticmethod
    def _mapQueueKindToSubstrate(
        queue_kind: int,
    ) -> int:
        if (
            queue_kind == opnet_controller_pb2.OPNET_QUEUE_KIND_UNSPECIFIED
            or queue_kind == opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD
        ):
            return multi_queue_common_pb2.DETERMINISTIC
        raise GRPCError(Status.INVALID_ARGUMENT, "queue_kind is not supported.")

    @staticmethod
    def _mapLinkClassToDb(link_class: int) -> str:
        if (
            link_class == opnet_controller_pb2.OPNET_LINK_CLASS_UNSPECIFIED
            or link_class == opnet_controller_pb2.OPNET_LINK_CLASS_REGULAR
        ):
            return _LINK_CLASS_REGULAR
        if link_class == opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK:
            return _LINK_CLASS_GATHERER_SUBLINK
        if link_class == opnet_controller_pb2.OPNET_LINK_CLASS_CALL:
            return _LINK_CLASS_CALL
        raise GRPCError(Status.INVALID_ARGUMENT, "link_class is not supported.")

    @staticmethod
    def _mapDbLinkClassToProto(link_class: str) -> int:
        normalized = (link_class or "").strip().upper()
        if normalized == _LINK_CLASS_GATHERER_SUBLINK:
            return opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK
        if normalized == _LINK_CLASS_CALL:
            return opnet_controller_pb2.OPNET_LINK_CLASS_CALL
        return opnet_controller_pb2.OPNET_LINK_CLASS_REGULAR

    def _buildLinkRef(
        self,
        *,
        link_id: uuid.UUID,
        link_class: str,
        parent_link_id: uuid.UUID | None,
        group_subport: str | None,
    ) -> str:
        normalized_link_class = (link_class or "").strip().upper()
        if normalized_link_class == _LINK_CLASS_GATHERER_SUBLINK:
            normalized_subport = (group_subport or "").strip()
            if parent_link_id is None or not normalized_subport:
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    "gatherer sublink is missing parent link/subport metadata.",
                )
            parent_link_ref = self._substrateConfig.buildLinkRef(link_id=parent_link_id)
            return f"{parent_link_ref}/{normalized_subport}"
        return self._substrateConfig.buildLinkRef(link_id=link_id)

    @staticmethod
    def _validateCreateLinksMetadata(
        *,
        request: opnet_controller_pb2.OpNetCreateLinksRequest,
    ) -> None:
        linkGroupsByName: Dict[str, Dict[str, str]] = {}
        for groupSpec in request.link_groups:
            groupName = (groupSpec.group_name or "").strip()
            if not groupName:
                raise GRPCError(Status.INVALID_ARGUMENT, "link_groups.group_name must be provided.")
            if "/" in groupName:
                raise GRPCError(Status.INVALID_ARGUMENT, "link_groups.group_name must not contain '/'.")
            if groupName in linkGroupsByName:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"link_groups.group_name must be unique: {groupName}",
                )
            anchorPortName = (groupSpec.anchor_port_name or "").strip()
            if not anchorPortName:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"link_groups[{groupName}] anchor_port_name must be provided.",
                )
            if "/" in anchorPortName:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"link_groups[{groupName}] anchor_port_name must not contain '/'.",
                )
            rootLinkName = (groupSpec.root_link_name or "").strip()
            sublinksBySubport: Dict[str, str] = {}
            for sublinkSpec in groupSpec.sublinks:
                subportName = (sublinkSpec.subport or "").strip()
                sublinkName = (sublinkSpec.link_name or "").strip()
                if not subportName or not sublinkName:
                    raise GRPCError(
                        Status.INVALID_ARGUMENT,
                        f"link_groups[{groupName}] sublinks require subport/link_name.",
                    )
                if "/" in subportName:
                    raise GRPCError(
                        Status.INVALID_ARGUMENT,
                        f"link_groups[{groupName}] subport must not contain '/': {subportName}",
                    )
                existingLink = sublinksBySubport.get(subportName)
                if existingLink is not None and existingLink != sublinkName:
                    raise GRPCError(
                        Status.INVALID_ARGUMENT,
                        (
                            f"link_groups[{groupName}] has duplicate subport mapping for "
                            f"{subportName}."
                        ),
                    )
                if rootLinkName and sublinkName != f"{rootLinkName}/{subportName}":
                    raise GRPCError(
                        Status.INVALID_ARGUMENT,
                        (
                            f"link_groups[{groupName}] gatherer sublink must match "
                            f"{rootLinkName}/{subportName}."
                        ),
                    )
                sublinksBySubport[subportName] = sublinkName
            linkGroupsByName[groupName] = sublinksBySubport

        for linkSpec in request.links:
            linkGroup = (linkSpec.link_group or "").strip()
            if not linkGroup:
                continue
            if not linkGroupsByName:
                continue
            groupSublinks = linkGroupsByName.get(linkGroup)
            if groupSublinks is None:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"links.link_group references unknown group: {linkGroup}",
                )
            groupSubport = (linkSpec.group_subport or "").strip()
            if groupSubport:
                mappedLinkName = groupSublinks.get(groupSubport)
                if mappedLinkName is None:
                    raise GRPCError(
                        Status.INVALID_ARGUMENT,
                        (
                            f"links.group_subport {groupSubport} is not declared in "
                            f"link_group {linkGroup}"
                        ),
                    )
                if linkSpec.link_class == opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK:
                    parentLinkName = (linkSpec.parent_link_name or "").strip()
                    if parentLinkName and mappedLinkName != f"{parentLinkName}/{groupSubport}":
                        raise GRPCError(
                            Status.INVALID_ARGUMENT,
                            (
                                "gatherer sublink link_group mapping mismatch for "
                                f"{linkGroup}/{groupSubport}"
                            ),
                        )

        scattererGroupsSeen: set[str] = set()
        gathererGroupsSeen: set[str] = set()
        for bindingSpec in request.scatter_gather_group_bindings:
            scattererGroup = (bindingSpec.scatterer_group or "").strip()
            gathererGroup = (bindingSpec.gatherer_group or "").strip()
            if not scattererGroup or not gathererGroup:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    "scatter_gather_group_bindings require scatterer_group and gatherer_group.",
                )
            if scattererGroup == gathererGroup:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"scatter_gather_group_bindings scatterer/gatherer must differ: {scattererGroup}",
                )
            if scattererGroup in scattererGroupsSeen:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"scatter_gather_group_bindings scatterer_group must be unique: {scattererGroup}",
                )
            if gathererGroup in gathererGroupsSeen:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"scatter_gather_group_bindings gatherer_group must be unique: {gathererGroup}",
                )
            scattererGroupsSeen.add(scattererGroup)
            gathererGroupsSeen.add(gathererGroup)
            scattererSublinks = linkGroupsByName.get(scattererGroup)
            gathererSublinks = linkGroupsByName.get(gathererGroup)
            if scattererSublinks is None or gathererSublinks is None:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    (
                        "scatter_gather_group_bindings reference unknown link_groups: "
                        f"{scattererGroup}->{gathererGroup}"
                    ),
                )
            if len(scattererSublinks) != len(gathererSublinks):
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    (
                        "scatter_gather_group_bindings cardinality mismatch: "
                        f"{scattererGroup}({len(scattererSublinks)}) vs {gathererGroup}({len(gathererSublinks)})"
                    ),
                )
            if set(scattererSublinks.keys()) != set(gathererSublinks.keys()):
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    (
                        "scatter_gather_group_bindings subport mismatch: "
                        f"{scattererGroup} vs {gathererGroup}"
                    ),
                )

    async def _async_findLinkIdByControllerAndName(
        self,
        *,
        controller_id: uuid.UUID,
        link_name: str,
    ) -> uuid.UUID | None:
        async with self._controller_session_maker() as session:
            row = (
                await session.execute(
                    select(TabLinks.id)
                    .where(TabLinks.controller_id == controller_id)
                    .where(TabLinks.link_name == link_name)
                    .limit(1)
                )
            ).one_or_none()
        if row is None:
            return None
        return row[0]

    async def _async_findControllerIdByName(self, *, name: str) -> uuid.UUID | None:
        async with self._controller_session_maker() as session:
            row = (
                await session.execute(
                    select(TabControllers.id)
                    .where(TabControllers.cluster_id == self._cluster_id)
                    .where(TabControllers.usecase == self._usecase)
                    .where(TabControllers.name == name)
                    .limit(1)
                )
            ).one_or_none()
        if row is None:
            return None
        return row[0]

    async def _async_getControllerIdForLink(self, *, link_id: uuid.UUID) -> uuid.UUID:
        async with self._controller_session_maker() as session:
            row = (
                await session.execute(
                    select(TabLinks.controller_id)
                    .join(TabControllers, TabLinks.controller_id == TabControllers.id)
                    .where(
                        (TabLinks.id == link_id)
                        & (TabControllers.cluster_id == self._cluster_id)
                        & (TabControllers.usecase == self._usecase)
                    )
                )
            ).one_or_none()
        if row is None:
            raise GRPCError(Status.NOT_FOUND, "link_id is not found.")
        (controller_id,) = row
        return controller_id

    async def _async_getOrCreateInjectorProducerHandle(
        self,
        *,
        controller_id: uuid.UUID,
        link_id: uuid.UUID,
    ) -> str:
        key = (controller_id, link_id)
        async with self._injectorLock:
            cached = self._injectorProducerHandles.get(key)
            if cached:
                return cached

        node_bind_token = await self._async_getControllerNodeBindToken(controller_id=controller_id)
        response = await self._async_callSubstrateNodeUnaryWithLeaderRedirect(
            operation="AddProducer",
            rpc_name="AddProducer",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateAddProducerRequest(
                node_id=str(controller_id),
                job_id=str(controller_id),
                link_ref=str(link_id),
                port_name=f"opnet-injector-{link_id}",
                node_bind_token=node_bind_token,
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="AddProducer")

        self._ensureSubstrateResultOk(
            result=result,
            operation="AddProducer",
            allowAlreadyExists=True,
        )
        producer_handle = response.producer_handle.strip()
        if not producer_handle:
            raise GRPCError(Status.INTERNAL, "substrate AddProducer missing producer_handle.")
        async with self._injectorLock:
            self._injectorProducerHandles[key] = producer_handle
        return producer_handle

    async def _async_getOrCreateScattererConnection(
        self,
        *,
        controller_id: uuid.UUID,
        link_id: uuid.UUID,
        port_name: str,
    ) -> str:
        key = (controller_id, link_id, port_name)
        async with self._scattererLock:
            cached = self._scattererHandles.get(key)
            if cached:
                return cached

        node_bind_token = await self._async_getControllerNodeBindToken(controller_id=controller_id)
        response = await self._async_callSubstrateNodeUnaryWithLeaderRedirect(
            operation="AddScatterer",
            rpc_name="AddScatterer",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateAddScattererRequest(
                node_id=str(controller_id),
                job_id=str(controller_id),
                scatterer_link_ref=str(link_id),
                port_name=port_name,
                node_bind_token=node_bind_token,
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="AddScatterer")

        self._ensureSubstrateResultOk(
            result=result,
            operation="AddScatterer",
            allowAlreadyExists=True,
        )
        connection_id = response.connection_id.strip()
        if not connection_id:
            raise GRPCError(Status.INTERNAL, "substrate AddScatterer missing connection_id.")
        async with self._scattererLock:
            self._scattererHandles[key] = connection_id
        return connection_id

    async def _async_getOrCreateGathererConsumerHandle(
        self,
        *,
        controller_id: uuid.UUID,
        link_id: uuid.UUID,
        port_name: str,
        max_concurrency: int,
    ) -> str:
        key = (controller_id, link_id, port_name, max_concurrency)
        async with self._gathererConsumerLock:
            cached = self._gathererConsumerHandles.get(key)
            if cached:
                return cached

        node_bind_token = await self._async_getControllerNodeBindToken(controller_id=controller_id)
        response = await self._async_callSubstrateNodeUnaryWithLeaderRedirect(
            operation="AddGatherer",
            rpc_name="AddGatherer",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateAddGathererRequest(
                node_id=str(controller_id),
                job_id=str(controller_id),
                gatherer_link_ref=str(link_id),
                port_name=port_name,
                max_concurrency=max_concurrency,
                node_bind_token=node_bind_token,
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="AddGatherer")

        self._ensureSubstrateResultOk(
            result=result,
            operation="AddGatherer",
            allowAlreadyExists=True,
        )
        consumer_handle = response.consumer_handle.strip()
        if not consumer_handle:
            raise GRPCError(Status.INTERNAL, "substrate AddGatherer missing consumer_handle.")
        async with self._gathererConsumerLock:
            self._gathererConsumerHandles[key] = consumer_handle
        return consumer_handle

    @staticmethod
    def _buildGathererSubportRef(
        *,
        controller_id: uuid.UUID,
        gatherer_link_id: uuid.UUID,
        subport_name: str,
    ) -> str:
        cleaned_subport_name = subport_name.strip()
        if not cleaned_subport_name:
            raise GRPCError(Status.INVALID_ARGUMENT, "subport_name must be provided.")
        return f"{controller_id}/{gatherer_link_id}/{cleaned_subport_name}"

    async def _async_getOrCreateSyncScatterGatherHandles(
        self,
        *,
        controller_id: uuid.UUID,
        injector_link_id: uuid.UUID,
        retriever_link_id: uuid.UUID,
        subport_name: str,
        max_concurrency: int,
    ) -> tuple[str, str, str]:
        key = (
            controller_id,
            injector_link_id,
            retriever_link_id,
            subport_name,
            max_concurrency,
        )
        async with self._syncScatterGatherLock:
            cached = self._syncScatterGatherHandles.get(key)
            if cached:
                return cached

        scatterer_connection_id = await self._async_getOrCreateScattererConnection(
            controller_id=controller_id,
            link_id=injector_link_id,
            port_name=f"opnet-sync-scatterer-{injector_link_id}",
        )
        gatherer_consumer_handle = await self._async_getOrCreateGathererConsumerHandle(
            controller_id=controller_id,
            link_id=retriever_link_id,
            port_name=f"opnet-sync-gatherer-{retriever_link_id}",
            max_concurrency=max_concurrency,
        )
        bridge_link_ref = self._buildGathererSubportRef(
            controller_id=controller_id,
            gatherer_link_id=retriever_link_id,
            subport_name=subport_name,
        )
        result = (
            scatterer_connection_id,
            gatherer_consumer_handle,
            bridge_link_ref,
        )
        async with self._syncScatterGatherLock:
            self._syncScatterGatherHandles[key] = result
        return result

    async def _async_enqueueMessage(
        self,
        *,
        connection_id: str,
        message_id: str,
        opnet_message: opnet_types_pb2.OpNetMessage,
    ) -> None:
        trace_id = ""
        if opnet_message.HasField("message_context"):
            trace_id = opnet_message.message_context.trace_id

        queue_message = queue_common_pb2.QueueMessage(
            message_id=message_id,
            payload=opnet_message.SerializeToString(),
        )
        if trace_id:
            queue_message.trace_id = trace_id

        substrateDataPlaneClient = self._getSubstrateDataPlaneClient()
        # The message id is the caller's, fixed before the first attempt and
        # resent verbatim, so braft's ALREADY_EXISTS after an attempt whose
        # outcome is unknown is that attempt's commit, not a failure. One with
        # no such attempt is an earlier call's commit, answered below.
        response = await substrateDataPlaneClient.async_callNodeDataPlaneWithRedirects(
            operationName="enqueue",
            duplicateConfirmsCommit=True,
            request=opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                request_id=str(uuid.uuid4()),
                enqueue=opnet_substrate_pb2.OpNetSubstrateEnqueueRequest(
                    connection_id=connection_id,
                    message=queue_message,
                ),
            ),
        )
        self._setSubstrateNodeTargetHint(target=substrateDataPlaneClient.getLeaderHint())
        result = self._getDataPlaneResultOrRaise(response=response, operation="Enqueue")
        if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS:
            # The caller chose the id (the gateway, from an idempotency key or
            # once per request; Flow Server, once per InjectMessage), so the
            # substrate already holding it means an earlier call with this id
            # delivered the message: this one is answered as delivered. First
            # write wins; a repeat's payload is dropped.
            structuredLogger.info(
                "Message already enqueued under this id; answering it delivered",
                event="lumeflow.opnet.inject_message.already_enqueued",
                attrs={"message_id": message_id},
            )
            return
        self._ensureSubstrateResultOk(
            result=result,
            operation="Enqueue",
        )

    async def _async_resolveProducerConnectionId(
        self,
        *,
        producer_handle: str,
    ) -> str:
        cleaned_handle = producer_handle.strip()
        if not cleaned_handle:
            raise GRPCError(Status.INVALID_ARGUMENT, "producer_handle must be provided.")

        try:
            link_id = self._substrateConfig.parseLinkId(link_ref=cleaned_handle)
        except ValueError as exc:
            if cleaned_handle.startswith(_LINK_REF_SCHEME):
                # A `braft://` ref this manager cannot parse (another group's,
                # most likely) is configuration drift, not a torn-down link, so
                # it must not fold into `ok=False`.
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    "producer_handle is not a link ref of this OpNet manager",
                ) from exc
            return cleaned_handle

        try:
            controller_id = await self._async_getControllerIdForLink(link_id=link_id)
        except GRPCError as exc:
            if exc.status != Status.NOT_FOUND:
                raise
            if cleaned_handle.startswith(_LINK_REF_SCHEME):
                # An explicit link ref (`braft://<group>/<link id>`) with no
                # link row: the link was removed at teardown. Passing the ref on
                # as a connection id would only earn INVALID_ARGUMENT from the
                # substrate, which rejects any connection id that is not a UUID.
                raise GRPCError(Status.NOT_FOUND, "link no longer exists") from exc
            # A bare UUID that names no link is a substrate connection id (a
            # sync scatterer connection, for one); the substrate resolves it.
            return cleaned_handle
        await self._async_createSubstrateNodeId(
            node_id=controller_id,
            controller_id=controller_id,
        )
        return await self._async_getOrCreateInjectorProducerHandle(
            controller_id=controller_id,
            link_id=link_id,
        )

    async def _async_injectMessageIntoLink(
        self,
        *,
        producer_handle: str,
        message_id: str,
        opnet_message: opnet_types_pb2.OpNetMessage,
    ) -> opnet_types_pb2.Result:
        try:
            producer_connection_id = await self._async_resolveProducerConnectionId(
                producer_handle=producer_handle,
            )
            await self._async_enqueueMessage(
                connection_id=producer_connection_id,
                message_id=message_id,
                opnet_message=opnet_message,
            )
            return opnet_types_pb2.Result(ok=True)
        except GRPCError as exc:
            # Callers read `ok=False` as "the link no longer exists" (Flow
            # Server answers FAILED_PRECONDITION; the gateway evicts its cached
            # injection target). Only NOT_FOUND means that: the link row, the
            # substrate binding or queue, or a gatherer target is gone, all of it
            # teardown. Any other status -- an outage above all -- surfaces as
            # itself, so Flow Server's dependency retry and the gateway's 503
            # mapping see it.
            if exc.status != Status.NOT_FOUND:
                raise
            message = exc.message or "InjectMessageIntoLink failed."
            return opnet_types_pb2.Result(ok=False, message=message)

    async def _async_createSubstrateJobId(self, *, controller_id: uuid.UUID) -> None:
        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="CreateJobId",
            rpc_name="CreateJobId",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                job_id=str(controller_id),
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="CreateJobId")
        self._ensureSubstrateResultOk(
            result=result,
            operation="CreateJobId",
            allowAlreadyExists=True,
        )

    async def _async_deleteSubstrateJobId(self, *, controller_id: uuid.UUID) -> None:
        self._evictNodeBindTokens(job_id=controller_id)
        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="DeleteJobId",
            rpc_name="DeleteJobId",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateDeleteJobIdRequest(
                job_id=str(controller_id),
                cascade=True,
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="DeleteJobId")
        self._ensureSubstrateResultOk(
            result=result,
            operation="DeleteJobId",
            allowNotFound=True,
        )

    async def _async_createSubstrateQueue(
        self,
        *,
        controller_id: uuid.UUID,
        link_id: uuid.UUID,
        queue_kind: int,
    ) -> None:
        def _requestFactory() -> opnet_substrate_pb2.OpNetSubstrateCreateQueueRequest:
            request = opnet_substrate_pb2.OpNetSubstrateCreateQueueRequest(
                pending_ack_max_duration_millis=self._getPendingAckMaxDurationMillis(),
            )
            request.queue_key.job_id = str(controller_id)
            request.queue_key.queue_id = str(link_id)
            request.queue_kind = self._mapQueueKindToSubstrate(queue_kind)
            return request

        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="CreateQueue",
            rpc_name="CreateQueue",
            request_factory=_requestFactory,
        )
        result = self._getUnaryResultOrRaise(response=response, operation="CreateQueue")
        self._ensureSubstrateResultOk(
            result=result,
            operation="CreateQueue",
            allowAlreadyExists=True,
        )

    async def _async_createSubstrateGatherer(
        self,
        *,
        controller_id: uuid.UUID,
        gatherer_link_id: uuid.UUID,
        subport_names: list[str],
    ) -> None:
        if not subport_names:
            raise GRPCError(Status.INVALID_ARGUMENT, "Gatherer subport_names must not be empty.")

        def _requestFactory() -> opnet_substrate_pb2.OpNetSubstrateCreateGathererRequest:
            request = opnet_substrate_pb2.OpNetSubstrateCreateGathererRequest(
                default_timeout_millis=_SCATTER_GATHER_DEFAULT_TIMEOUT_MILLIS,
                pending_ack_max_duration_millis=self._getPendingAckMaxDurationMillis(),
            )
            request.gatherer_key.job_id = str(controller_id)
            request.gatherer_key.gatherer_id = str(gatherer_link_id)
            request.subport_names.extend(subport_names)
            return request

        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="CreateGatherer",
            rpc_name="CreateGatherer",
            request_factory=_requestFactory,
        )
        result = self._getUnaryResultOrRaise(response=response, operation="CreateGatherer")
        self._ensureSubstrateResultOk(
            result=result,
            operation="CreateGatherer",
            allowAlreadyExists=True,
        )

    async def _async_createSubstrateScatterer(
        self,
        *,
        controller_id: uuid.UUID,
        scatterer_link_id: uuid.UUID,
        gatherer_link_id: uuid.UUID,
        subport_bindings: list[tuple[str, uuid.UUID]],
    ) -> None:
        if not subport_bindings:
            raise GRPCError(Status.INVALID_ARGUMENT, "Scatterer subport_bindings must not be empty.")

        def _requestFactory() -> opnet_substrate_pb2.OpNetSubstrateCreateScattererRequest:
            request = opnet_substrate_pb2.OpNetSubstrateCreateScattererRequest(
                default_timeout_millis=_SCATTER_GATHER_DEFAULT_TIMEOUT_MILLIS,
            )
            request.scatterer_key.job_id = str(controller_id)
            request.scatterer_key.scatterer_id = str(scatterer_link_id)
            request.gatherer_key.job_id = str(controller_id)
            request.gatherer_key.gatherer_id = str(gatherer_link_id)
            for subport_name, child_link_id in subport_bindings:
                binding = request.subport_bindings.add()
                binding.subport_name = subport_name
                binding.child_link_ref = str(child_link_id)
            return request

        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="CreateScatterer",
            rpc_name="CreateScatterer",
            request_factory=_requestFactory,
        )
        result = self._getUnaryResultOrRaise(response=response, operation="CreateScatterer")
        self._ensureSubstrateResultOk(
            result=result,
            operation="CreateScatterer",
            allowAlreadyExists=True,
        )

    async def _async_deleteSubstrateQueue(
        self,
        *,
        controller_id: uuid.UUID,
        link_id: uuid.UUID,
    ) -> None:
        def _requestFactory() -> opnet_substrate_pb2.OpNetSubstrateDeleteQueueRequest:
            request = opnet_substrate_pb2.OpNetSubstrateDeleteQueueRequest()
            request.queue_key.job_id = str(controller_id)
            request.queue_key.queue_id = str(link_id)
            return request

        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="DeleteQueue",
            rpc_name="DeleteQueue",
            request_factory=_requestFactory,
        )
        result = self._getUnaryResultOrRaise(response=response, operation="DeleteQueue")
        self._ensureSubstrateResultOk(
            result=result,
            operation="DeleteQueue",
            allowNotFound=True,
        )

    async def _async_createSubstrateNodeId(
        self,
        *,
        node_id: uuid.UUID,
        controller_id: uuid.UUID,
    ) -> None:
        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="CreateNodeId",
            rpc_name="CreateNodeId",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateCreateNodeIdRequest(
                node_id=str(node_id),
                job_id=str(controller_id),
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="CreateNodeId")
        self._ensureSubstrateResultOk(
            result=result,
            operation="CreateNodeId",
            allowAlreadyExists=True,
        )

    @staticmethod
    def _promiseNamespaceId(*, controller_id: uuid.UUID, logical_operator_name: str) -> uuid.UUID:
        """The Promise namespace of one logical operator in one job.

        Replicas of the operator share it; each job gets its own. Callers never
        supply it (Promise state design section 3).
        """
        return uuid.uuid5(controller_id, logical_operator_name)

    async def _async_createSubstratePromiseNamespace(
        self,
        *,
        controller_id: uuid.UUID,
        logical_operator_name: str,
        node_ids: list[uuid.UUID],
    ) -> str:
        """Binds nodes to their operator's Promise namespace; returns the task queue id.

        Each call adds the listed nodes, so a replacement replica joins the
        namespace of the replica it replaces.
        """
        namespaceId = self._promiseNamespaceId(
            controller_id=controller_id,
            logical_operator_name=logical_operator_name,
        )
        taskQueueId = await self._async_bindSubstratePromiseNamespace(
            controller_id=controller_id,
            namespace_id=namespaceId,
            node_ids=node_ids,
        )
        structuredLogger.info(
            "Promise namespace bound",
            event="lumeflow.opnet.promise_namespace.bound",
            attrs={
                lumesof_logging.LUMESOF_CONTROLLER_ID: str(controller_id),
                "logical_operator_name": logical_operator_name,
                "namespace_id": str(namespaceId),
                "node_ids": [str(nodeId) for nodeId in node_ids],
                "task_queue_id": taskQueueId,
            },
        )
        return taskQueueId

    async def _async_createSubstrateIngressPromiseNamespace(self, *, controller_id: uuid.UUID) -> None:
        """Binds the job's controller node to the job's ingress Promise namespace.

        The sync scatterer connection belongs to the controller node, so Promise
        commands on it resolve to this namespace (Promise state design
        section 3). The ack window sent is OpNet Manager's configured
        pending_ack_max_duration_millis, not a per-job value, so repeat calls
        add the same node with the same window while that setting is
        unchanged. A repeat call after the manager's window changed is refused
        FAILED_PRECONDITION by the substrate, the same exposure the operator
        path in CreateNodes has.
        """
        namespaceId = ingressPromiseNamespaceId(controller_id)
        taskQueueId = await self._async_bindSubstratePromiseNamespace(
            controller_id=controller_id,
            namespace_id=namespaceId,
            node_ids=[controller_id],
        )
        structuredLogger.info(
            "Ingress Promise namespace bound",
            event="lumeflow.opnet.promise_namespace.ingress_bound",
            attrs={
                lumesof_logging.LUMESOF_CONTROLLER_ID: str(controller_id),
                "namespace_id": str(namespaceId),
                "task_queue_id": taskQueueId,
            },
        )

    async def _async_bindSubstratePromiseNamespace(
        self,
        *,
        controller_id: uuid.UUID,
        namespace_id: uuid.UUID,
        node_ids: list[uuid.UUID],
    ) -> str:
        """Sends CreatePromiseNamespace; returns the namespace task queue id."""

        def _requestFactory() -> opnet_substrate_pb2.OpNetSubstrateCreatePromiseNamespaceRequest:
            return opnet_substrate_pb2.OpNetSubstrateCreatePromiseNamespaceRequest(
                job_id=str(controller_id),
                namespace_id=str(namespace_id),
                node_ids=[str(nodeId) for nodeId in node_ids],
                pending_ack_max_duration_millis=self._getPendingAckMaxDurationMillis(),
            )

        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="CreatePromiseNamespace",
            rpc_name="CreatePromiseNamespace",
            request_factory=_requestFactory,
        )
        result = self._getUnaryResultOrRaise(response=response, operation="CreatePromiseNamespace")
        self._ensureSubstrateResultOk(result=result, operation="CreatePromiseNamespace")
        return response.task_queue_id

    async def async_getPromiseNamespaceQueueIds(
        self,
        *,
        controller_id: uuid.UUID,
        node_id: uuid.UUID,
    ) -> PromiseNamespaceQueueIds | None:
        """Returns the queue ids of the node's Promise namespace, or None when it has none."""

        def _requestFactory() -> opnet_substrate_pb2.OpNetSubstrateGetPromiseNamespaceForNodeRequest:
            return opnet_substrate_pb2.OpNetSubstrateGetPromiseNamespaceForNodeRequest(
                job_id=str(controller_id),
                node_id=str(node_id),
            )

        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="GetPromiseNamespaceForNode",
            rpc_name="GetPromiseNamespaceForNode",
            request_factory=_requestFactory,
        )
        result = self._getUnaryResultOrRaise(response=response, operation="GetPromiseNamespaceForNode")
        if result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND:
            return None
        self._ensureSubstrateResultOk(result=result, operation="GetPromiseNamespaceForNode")
        return PromiseNamespaceQueueIds(task_queue_id=response.task_queue_id)

    def buildPromiseTaskLinkRef(self, *, task_queue_id: str) -> str:
        """The link ref a sidecar binds to consume a namespace task queue."""
        return self._substrateConfig.buildLinkRef(link_id=task_queue_id)

    async def _async_getSubstrateNodeBindToken(
        self,
        *,
        job_id: uuid.UUID,
        node_id: uuid.UUID,
    ) -> str:
        """The node's bind token from the substrate manager's `GetNodeBindToken`
        (substrate design §16). A secret: the caller never logs it."""
        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="GetNodeBindToken",
            rpc_name="GetNodeBindToken",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenRequest(
                job_id=str(job_id),
                node_id=str(node_id),
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="GetNodeBindToken")
        self._ensureSubstrateResultOk(result=result, operation="GetNodeBindToken")
        token = response.node_bind_token
        if not token:
            raise GRPCError(Status.INTERNAL, "substrate GetNodeBindToken returned no node_bind_token.")
        return token

    async def _async_getControllerNodeBindToken(self, *, controller_id: uuid.UUID) -> str:
        """The bind token of the job's controller node, whose node id is the
        job's controller id. Used only for this manager's own binds; it never
        leaves this process."""
        return await self._async_getSubstrateNodeBindToken(job_id=controller_id, node_id=controller_id)

    async def async_getNodeBindTokenForNode(self, *, node_id: uuid.UUID) -> str:
        """The bind token of an operator node of this collection, resolved to
        its job (the node's controller) through the node collection; from the
        process's token cache when present, else from the substrate, which
        then fills the cache."""
        node = self._node_collection.getCachedNode(node_id)
        if node is None:
            try:
                node = await self._node_collection.async_getNode(
                    session_maker=self._controller_session_maker,
                    node_id=node_id,
                )
            except OpNetError as exc:
                self._abort_with_opnet_error(exc)
        key = (node.controller_id, node_id)
        cached = self._nodeBindTokenCache.get(key)
        if cached is not None:
            return cached
        token = await self._async_getSubstrateNodeBindToken(job_id=node.controller_id, node_id=node_id)
        # A node deleted while the fetch was in flight has already had its
        # entry evicted; writing now would bring a deleted node's token back.
        if self._node_collection.getCachedNode(node_id) is not None:
            self._nodeBindTokenCache[key] = token
        return token

    def hasCachedNodeBindToken(self, *, job_id: uuid.UUID, node_id: uuid.UUID) -> bool:
        """Whether the process's token cache holds the node's token."""
        return (job_id, node_id) in self._nodeBindTokenCache

    def _evictNodeBindTokens(self, *, job_id: uuid.UUID | None = None, node_id: uuid.UUID | None = None) -> None:
        """Drop the cached tokens of a deleted node or of every node of a
        deleted job."""
        for key in [
            key
            for key in self._nodeBindTokenCache
            if (job_id is not None and key[0] == job_id) or (node_id is not None and key[1] == node_id)
        ]:
            del self._nodeBindTokenCache[key]

    async def _async_deleteSubstrateNodeId(self, *, node_id: uuid.UUID) -> None:
        self._evictNodeBindTokens(node_id=node_id)
        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="DeleteNodeId",
            rpc_name="DeleteNodeId",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateDeleteNodeIdRequest(
                node_id=str(node_id),
                cascade=True,
            ),
        )
        result = self._getUnaryResultOrRaise(response=response, operation="DeleteNodeId")
        self._ensureSubstrateResultOk(
            result=result,
            operation="DeleteNodeId",
            allowNotFound=True,
        )

    @_rpcExceptionTrap("CreateController")
    async def CreateController(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetCreateControllerRequest,
            opnet_controller_pb2.OpNetCreateControllerResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "CreateController")
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if not request.name:
            raise GRPCError(Status.INVALID_ARGUMENT, "name must be provided.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )

        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "CreateController",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
            }
        ):
            structuredLogger.info(
                "CreateController received",
                event="lumeflow.opnet.create_controller.received",
                attrs={
                    "usecase": request.usecase,
                    "controller_name": request.name,
                },
            )
            created_new_controller = False
            try:
                inst = await self._controller_collection.async_createController(
                    session_maker=self._controller_session_maker,
                    name=request.name,
                )
                created_new_controller = True
            except OpNetError as exc:
                if exc.code != OpNetErrorCode.ALREADY_EXISTS:
                    self._abort_with_opnet_error(exc)
                existing_controller_id = await self._async_findControllerIdByName(name=request.name)
                if existing_controller_id is None:
                    self._abort_with_opnet_error(exc)

                class _ExistingControllerRef:
                    def __init__(self, controller_id: uuid.UUID) -> None:
                        self._controller_id = controller_id

                    def getId(self) -> uuid.UUID:
                        return self._controller_id

                inst = _ExistingControllerRef(existing_controller_id)
            try:
                await self._async_createSubstrateJobId(controller_id=inst.getId())
            except GRPCError as substrateError:
                structuredLogger.exception(
                    "CreateController substrate CreateJobId failed",
                    event="lumeflow.opnet.create_controller.substrate_failed",
                    attrs={
                        lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
                        lumesof_logging.LUMESOF_CONTROLLER_ID: str(inst.getId()),
                        "grpc_status": substrateError.status.name,
                        "details": substrateError.message,
                    },
                )
                if created_new_controller:
                    try:
                        await self._controller_collection.async_stopController(
                            session_maker=self._controller_session_maker,
                            controller_id=inst.getId(),
                        )
                    except OpNetError as rollbackError:
                        if rollbackError.code != OpNetErrorCode.NOT_FOUND:
                            structuredLogger.exception(
                                "CreateController rollback failed after substrate error",
                                event="lumeflow.opnet.create_controller.rollback_failed",
                                attrs={
                                    lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
                                    lumesof_logging.LUMESOF_CONTROLLER_ID: str(inst.getId()),
                                    "opnet_error_code": rollbackError.code.name,
                                    "details": rollbackError.message,
                                },
                            )
                raise

            response = opnet_controller_pb2.OpNetCreateControllerResponse(
                controller_id=str(inst.getId()),
                substrate=self._controller_collection.getSubstrate(),
            )
            structuredLogger.info(
                "CreateController completed",
                event="lumeflow.opnet.create_controller.completed",
                attrs={
                    lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
                    lumesof_logging.LUMESOF_CONTROLLER_ID: response.controller_id,
                    lumesof_logging.LUMESOF_SUBSTRATE: response.substrate,
                    "usecase": request.usecase,
                },
            )
            await stream.send_message(response)

    @_rpcExceptionTrap("CreateLinks")
    async def CreateLinks(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetCreateLinksRequest,
            opnet_controller_pb2.OpNetCreateLinksResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "CreateLinks")
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if not request.links:
            raise GRPCError(Status.INVALID_ARGUMENT, "links must include at least one entry.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )
        self._validateCreateLinksMetadata(request=request)

        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "CreateLinks",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
            }
        ):
            structuredLogger.info(
                "CreateLinks received",
                event="lumeflow.opnet.create_links.received",
                attrs={
                    "usecase": request.usecase,
                    "link_count": len(request.links),
                },
            )
            results: list[opnet_controller_pb2.OpNetCreateLinkResult] = []
            for link in request.links:
                requestedLinkName = (link.link_name or "").strip()
                parentLinkName = (link.parent_link_name or "").strip()
                groupSubport = (link.group_subport or "").strip()
                linkGroup = (link.link_group or "").strip()
                result = opnet_controller_pb2.OpNetCreateLinkResult(
                    controller_id=link.controller_id,
                    link_name=requestedLinkName,
                    status=opnet_controller_pb2.FAILED,
                )
                if not link.controller_id:
                    result.message = "controller_id must be provided."
                    results.append(result)
                    continue
                try:
                    controller_id = uuid.UUID(link.controller_id)
                except ValueError:
                    result.message = "controller_id must be a valid UUID string."
                    results.append(result)
                    continue
                if not link.payload_type:
                    result.message = "payload_type must be provided."
                    results.append(result)
                    continue
                try:
                    normalizedLinkClass = self._mapLinkClassToDb(link.link_class)
                except GRPCError as exc:
                    result.message = exc.message or "link_class is invalid."
                    results.append(result)
                    continue
                if normalizedLinkClass == _LINK_CLASS_GATHERER_SUBLINK:
                    if requestedLinkName:
                        result.message = (
                            "link_name must be omitted for gatherer sublinks."
                        )
                        results.append(result)
                        continue
                    if not parentLinkName or not groupSubport:
                        result.message = (
                            "gatherer sublink requires parent_link_name and group_subport."
                        )
                        results.append(result)
                        continue
                    resolvedLinkName = f"{parentLinkName}/{groupSubport}"
                else:
                    if link.derive_link_name:
                        result.message = (
                            "derive_link_name is only supported for gatherer sublinks."
                        )
                        results.append(result)
                        continue
                    if parentLinkName or groupSubport:
                        result.message = (
                            "parent_link_name/group_subport are only valid for gatherer sublinks."
                        )
                        results.append(result)
                        continue
                    resolvedLinkName = requestedLinkName
                    if not resolvedLinkName:
                        result.message = "link_name must be provided."
                        results.append(result)
                        continue

                if not resolvedLinkName:
                    result.message = "link_name must be provided."
                    results.append(result)
                    continue

                parentLinkId: uuid.UUID | None = None
                if parentLinkName:
                    parentLinkId = await self._async_findLinkIdByControllerAndName(
                        controller_id=controller_id,
                        link_name=parentLinkName,
                    )
                    if parentLinkId is None:
                        result.message = (
                            "parent_link_name does not reference an existing link for controller."
                        )
                        results.append(result)
                        continue

                result.link_name = resolvedLinkName
                result.link_class = self._mapDbLinkClassToProto(normalizedLinkClass)
                result.parent_link_name = parentLinkName
                result.link_group = linkGroup
                result.group_subport = groupSubport
                result.derive_link_name = normalizedLinkClass == _LINK_CLASS_GATHERER_SUBLINK

                try:
                    createLinkKwargs: dict[str, object] = {
                        "session_maker": self._controller_session_maker,
                        "controller_id": controller_id,
                        "link_name": resolvedLinkName,
                        "payload_type": link.payload_type,
                    }
                    if (
                        normalizedLinkClass != _LINK_CLASS_REGULAR
                        or parentLinkId is not None
                        or groupSubport
                    ):
                        createLinkKwargs["link_class"] = normalizedLinkClass
                        createLinkKwargs["parent_link_id"] = parentLinkId
                        createLinkKwargs["group_subport"] = groupSubport or None
                    inst = await self._link_collection.async_createLink(
                        **createLinkKwargs,  # type: ignore[arg-type]
                    )
                except OpNetError as exc:
                    if exc.code == OpNetErrorCode.ALREADY_EXISTS:
                        async with self._controller_session_maker() as session:
                            existing = (
                                await session.execute(
                                    select(
                                        TabLinks.id,
                                        TabLinks.link_class,
                                        TabLinks.parent_link_id,
                                        TabLinks.group_subport,
                                    ).where(
                                        (TabLinks.controller_id == controller_id)
                                        & (TabLinks.link_name == resolvedLinkName)
                                    )
                                )
                            ).one_or_none()
                        if existing is None:
                            logger.error(
                                "CreateLinks already exists but missing link row controller_id=%s link_name=%s",
                                controller_id,
                                resolvedLinkName,
                            )
                            result.status = opnet_controller_pb2.FAILED
                            result.message = "link exists but could not be resolved."
                            results.append(result)
                            continue
                        link_id, existingLinkClass, existingParentLinkId, existingGroupSubport = existing
                        # Keyed on the stored class: a call link never gets a queue.
                        existingIsCallLink = (existingLinkClass or "").strip().upper() == _LINK_CLASS_CALL
                        if not existingIsCallLink:
                            try:
                                await self._async_createSubstrateQueue(
                                    controller_id=controller_id,
                                    link_id=link_id,
                                    queue_kind=link.queue_kind,
                                )
                            except GRPCError as substrateError:
                                result.status = opnet_controller_pb2.FAILED
                                result.message = substrateError.message
                                results.append(result)
                                continue
                        result.link_id = str(link_id)
                        if not existingIsCallLink:
                            result.link_ref = self._buildLinkRef(
                                link_id=link_id,
                                link_class=existingLinkClass,
                                parent_link_id=existingParentLinkId,
                                group_subport=existingGroupSubport,
                            )
                        result.link_class = self._mapDbLinkClassToProto(existingLinkClass)
                        if not result.group_subport and existingGroupSubport is not None:
                            result.group_subport = existingGroupSubport
                        result.status = opnet_controller_pb2.ALREADY_EXISTS
                        result.message = exc.message
                        results.append(result)
                        continue
                    result.status = opnet_controller_pb2.FAILED
                    result.message = exc.message
                    results.append(result)
                    continue
                except Exception as exc:
                    logger.exception(
                        "CreateLinks failed unexpected error controller_id=%s link_name=%s",
                        controller_id,
                        resolvedLinkName,
                    )
                    result.status = opnet_controller_pb2.FAILED
                    result.message = str(exc)
                    results.append(result)
                    continue

                result.link_id = str(inst.getId())
                if normalizedLinkClass == _LINK_CLASS_CALL:
                    # No queue and no link ref: the call queue is registered
                    # by RegisterCallLinks once the job's nodes exist.
                    result.status = opnet_controller_pb2.CREATED
                    results.append(result)
                    continue
                try:
                    await self._async_createSubstrateQueue(
                        controller_id=controller_id,
                        link_id=inst.getId(),
                        queue_kind=link.queue_kind,
                    )
                except GRPCError as substrateError:
                    try:
                        await self._link_collection.async_removeLink(
                            session_maker=self._controller_session_maker,
                            link_id=inst.getId(),
                        )
                    except OpNetError as rollbackError:
                        if rollbackError.code != OpNetErrorCode.NOT_FOUND:
                            logger.exception(
                                "CreateLinks rollback failed after substrate queue create failure link_id=%s",
                                inst.getId(),
                            )
                    result.status = opnet_controller_pb2.FAILED
                    result.message = substrateError.message
                    results.append(result)
                    continue
                result.link_ref = self._buildLinkRef(
                    link_id=inst.getId(),
                    link_class=normalizedLinkClass,
                    parent_link_id=parentLinkId,
                    group_subport=groupSubport or None,
                )
                result.status = opnet_controller_pb2.CREATED
                results.append(result)

            if request.scatter_gather_group_bindings:
                successfulResults = [
                    result
                    for result in results
                    if result.status in (opnet_controller_pb2.CREATED, opnet_controller_pb2.ALREADY_EXISTS)
                    and result.link_name
                    and result.link_id
                ]
                linkIdsByName: Dict[str, uuid.UUID] = {}
                for result in successfulResults:
                    try:
                        linkIdsByName[result.link_name] = uuid.UUID(result.link_id)
                    except ValueError as exc:
                        raise GRPCError(
                            Status.FAILED_PRECONDITION,
                            f"CreateLinks returned invalid link_id for {result.link_name}: {result.link_id}",
                        ) from exc

                controllerIds = {
                    result.controller_id
                    for result in successfulResults
                    if result.controller_id
                }
                if len(controllerIds) != 1:
                    raise GRPCError(
                        Status.INVALID_ARGUMENT,
                        "scatter/gather link_groups require links under exactly one controller_id.",
                    )
                controllerId = uuid.UUID(next(iter(controllerIds)))

                async def _async_resolveLinkIdByName(*, linkName: str) -> uuid.UUID:
                    cachedId = linkIdsByName.get(linkName)
                    if cachedId is not None:
                        return cachedId
                    resolvedId = await self._async_findLinkIdByControllerAndName(
                        controller_id=controllerId,
                        link_name=linkName,
                    )
                    if resolvedId is None:
                        raise GRPCError(
                            Status.FAILED_PRECONDITION,
                            f"scatter/gather link_group references unknown link: {linkName}",
                        )
                    linkIdsByName[linkName] = resolvedId
                    return resolvedId

                linkGroupsByName = {
                    (group.group_name or "").strip(): group
                    for group in request.link_groups
                    if (group.group_name or "").strip()
                }
                for groupBinding in request.scatter_gather_group_bindings:
                    scattererGroupName = (groupBinding.scatterer_group or "").strip()
                    gathererGroupName = (groupBinding.gatherer_group or "").strip()
                    scattererGroup = linkGroupsByName.get(scattererGroupName)
                    gathererGroup = linkGroupsByName.get(gathererGroupName)
                    if scattererGroup is None or gathererGroup is None:
                        raise GRPCError(
                            Status.INVALID_ARGUMENT,
                            "scatter/gather binding references unknown link_group.",
                        )

                    scattererSublinksBySubport = {
                        (sublink.subport or "").strip(): (sublink.link_name or "").strip()
                        for sublink in scattererGroup.sublinks
                        if (sublink.subport or "").strip() and (sublink.link_name or "").strip()
                    }
                    if not scattererSublinksBySubport:
                        raise GRPCError(
                            Status.INVALID_ARGUMENT,
                            f"scatterer link_group has no sublinks: {scattererGroupName}",
                        )

                    gathererSubports = sorted(
                        {
                            (sublink.subport or "").strip()
                            for sublink in gathererGroup.sublinks
                            if (sublink.subport or "").strip()
                        }
                    )
                    if not gathererSubports:
                        raise GRPCError(
                            Status.INVALID_ARGUMENT,
                            f"gatherer link_group has no sublinks: {gathererGroupName}",
                        )

                    gathererRootLinkName = (gathererGroup.root_link_name or "").strip()
                    if not gathererRootLinkName:
                        derivedParentNames = {
                            (sublink.link_name or "").strip().rsplit("/", 1)[0]
                            for sublink in gathererGroup.sublinks
                            if "/" in (sublink.link_name or "").strip()
                        }
                        if len(derivedParentNames) == 1:
                            gathererRootLinkName = next(iter(derivedParentNames))
                    if not gathererRootLinkName:
                        raise GRPCError(
                            Status.INVALID_ARGUMENT,
                            f"gatherer link_group is missing root_link_name: {gathererGroupName}",
                        )

                    gathererRootLinkId = await _async_resolveLinkIdByName(
                        linkName=gathererRootLinkName,
                    )
                    await self._async_createSubstrateGatherer(
                        controller_id=controllerId,
                        gatherer_link_id=gathererRootLinkId,
                        subport_names=gathererSubports,
                    )

                    scattererRepresentativeLinkName = sorted(scattererSublinksBySubport.values())[0]
                    scattererLinkId = await _async_resolveLinkIdByName(
                        linkName=scattererRepresentativeLinkName,
                    )
                    scattererBindings: list[tuple[str, uuid.UUID]] = []
                    for subportName, childLinkName in sorted(scattererSublinksBySubport.items()):
                        scattererBindings.append(
                            (
                                subportName,
                                await _async_resolveLinkIdByName(linkName=childLinkName),
                            )
                        )
                    await self._async_createSubstrateScatterer(
                        controller_id=controllerId,
                        scatterer_link_id=scattererLinkId,
                        gatherer_link_id=gathererRootLinkId,
                        subport_bindings=scattererBindings,
                    )

            response = opnet_controller_pb2.OpNetCreateLinksResponse(results=results)
            response.link_groups.extend(request.link_groups)
            response.scatter_gather_group_bindings.extend(request.scatter_gather_group_bindings)
            structuredLogger.info(
                "CreateLinks completed",
                event="lumeflow.opnet.create_links.completed",
                attrs={"result_count": len(results)},
            )
            await stream.send_message(response)

    @staticmethod
    def _validateNodeKvStores(node: opnet_controller_pb2.OpNetNodeCreateSpec) -> None:
        """Refuse `INVALID_ARGUMENT` for KV stores the node's sidecar could not
        attach (dataflow model §6.1): a name or repeat `kv_store_names.py`
        refuses, the rule Flow Server applies at DAG submit, or any store on a
        node without a logical operator, which has no Promise namespace for the
        store to live in (the substrate refuses its AttachKv)."""
        if node.kv_stores and not node.logical_operator_name:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                f"node {node.name!r} declares KV stores but has no logical_operator_name.",
            )
        try:
            validateKvStoreNames(node.kv_stores)
        except ValueError as exc:
            raise GRPCError(Status.INVALID_ARGUMENT, f"node {node.name!r} {exc}") from None

    @_rpcExceptionTrap("CreateNodes")
    async def CreateNodes(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetCreateNodesRequest,
            opnet_controller_pb2.OpNetCreateNodesResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "CreateNodes")
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if not request.nodes:
            raise GRPCError(Status.INVALID_ARGUMENT, "nodes must include at least one entry.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )
        # Checked for all nodes before any is created, so a refused request
        # leaves no node behind.
        for node in request.nodes:
            self._validateNodeKvStores(node)

        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "CreateNodes",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
            }
        ):
            structuredLogger.info(
                "CreateNodes received",
                event="lumeflow.opnet.create_nodes.received",
                attrs={
                    "usecase": request.usecase,
                    "node_count": len(request.nodes),
                },
            )
            node_ids: list[str] = []
            node_bind_tokens: list[opnet_controller_pb2.OpNetNodeBindToken] = []
            for node in request.nodes:
                controller_id = self._parse_uuid(node.controller_id, "controller_id")
                if not node.name:
                    raise GRPCError(Status.INVALID_ARGUMENT, "name must be provided.")

                ports: list[PortInfo] = []
                for port in node.ports:
                    if not port.name:
                        raise GRPCError(Status.INVALID_ARGUMENT, "port.name must be provided.")
                    if not port.kind:
                        raise GRPCError(Status.INVALID_ARGUMENT, "port.kind must be provided.")
                    if not port.payload_type:
                        raise GRPCError(Status.INVALID_ARGUMENT, "port.payload_type must be provided.")
                    link_id = None
                    if port.link_id:
                        link_id = self._parse_uuid(port.link_id, "port.link_id")
                    ports.append(
                        PortInfo(
                            name=port.name,
                            kind=port.kind,
                            payload_type=port.payload_type,
                            link_id=link_id,
                        )
                    )

                try:
                    inst = await self._node_collection.async_createNode(
                        session_maker=self._controller_session_maker,
                        controller_id=controller_id,
                        name=node.name,
                        ports=ports or None,
                        kv_stores=list(node.kv_stores),
                    )
                except OpNetError as exc:
                    self._abort_with_opnet_error(exc)
                substrateNodeCreated = False
                try:
                    await self._async_createSubstrateNodeId(
                        node_id=inst.id,
                        controller_id=controller_id,
                    )
                    substrateNodeCreated = True
                    if node.logical_operator_name:
                        await self._async_createSubstratePromiseNamespace(
                            controller_id=controller_id,
                            logical_operator_name=node.logical_operator_name,
                            node_ids=[inst.id],
                        )
                    node_bind_token = await self._async_getSubstrateNodeBindToken(
                        job_id=controller_id,
                        node_id=inst.id,
                    )
                except GRPCError:
                    if substrateNodeCreated:
                        try:
                            await self._async_deleteSubstrateNodeId(node_id=inst.id)
                        except GRPCError:
                            logger.exception(
                                "CreateNodes rollback of substrate node failed node_id=%s",
                                inst.id,
                            )
                    try:
                        await self._node_collection.async_removeNode(
                            session_maker=self._controller_session_maker,
                            node_id=inst.id,
                        )
                    except OpNetError as rollbackError:
                        if rollbackError.code != OpNetErrorCode.NOT_FOUND:
                            logger.exception(
                                "CreateNodes rollback failed after substrate node create failure node_id=%s",
                                inst.id,
                            )
                    raise
                node_ids.append(str(inst.id))
                node_bind_tokens.append(
                    opnet_controller_pb2.OpNetNodeBindToken(
                        node_id=str(inst.id),
                        node_bind_token=node_bind_token,
                    )
                )

            response = opnet_controller_pb2.OpNetCreateNodesResponse(
                node_ids=node_ids,
                node_bind_tokens=node_bind_tokens,
            )
            structuredLogger.info(
                "CreateNodes completed",
                event="lumeflow.opnet.create_nodes.completed",
                attrs={"node_count": len(node_ids)},
            )
            await stream.send_message(response)

    @_rpcExceptionTrap("DeleteNodes")
    async def DeleteNodes(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetDeleteNodesRequest,
            opnet_controller_pb2.OpNetDeleteNodesResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "DeleteNodes")
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if not request.node_ids:
            raise GRPCError(Status.INVALID_ARGUMENT, "node_ids must include at least one entry.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )

        nodeIds: list[uuid.UUID] = []
        seenNodeIds: set[uuid.UUID] = set()
        for rawNodeId in request.node_ids:
            nodeId = self._parse_uuid(rawNodeId, "node_id")
            if nodeId in seenNodeIds:
                continue
            seenNodeIds.add(nodeId)
            nodeIds.append(nodeId)

        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "DeleteNodes",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
            }
        ):
            structuredLogger.info(
                "DeleteNodes received",
                event="lumeflow.opnet.delete_nodes.received",
                attrs={
                    "usecase": request.usecase,
                    "node_count": len(nodeIds),
                },
            )
            nodeNotFoundCount = 0
            for nodeId in nodeIds:
                try:
                    await self._node_collection.async_removeNode(
                        session_maker=self._controller_session_maker,
                        node_id=nodeId,
                    )
                except OpNetError as exc:
                    if exc.code != OpNetErrorCode.NOT_FOUND:
                        self._abort_with_opnet_error(exc)
                    nodeNotFoundCount += 1
                await self._async_deleteSubstrateNodeId(node_id=nodeId)

            structuredLogger.info(
                "DeleteNodes completed",
                event="lumeflow.opnet.delete_nodes.completed",
                attrs={
                    "node_count": len(nodeIds),
                    "node_not_found_count": nodeNotFoundCount,
                },
            )
            await stream.send_message(opnet_controller_pb2.OpNetDeleteNodesResponse())

    @_rpcExceptionTrap("DestroyControllerResources")
    async def DestroyControllerResources(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetDestroyControllerResourcesRequest,
            opnet_controller_pb2.OpNetDestroyControllerResourcesResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "DestroyControllerResources")
        response = await self.async_destroyControllerResources(request=request)
        await stream.send_message(response)

    async def async_destroyControllerResources(
        self,
        *,
        request: opnet_controller_pb2.OpNetDestroyControllerResourcesRequest,
    ) -> opnet_controller_pb2.OpNetDestroyControllerResourcesResponse:
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        controller_id = self._parse_uuid(request.controller_id, "controller_id")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )

        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "DestroyControllerResources",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
                lumesof_logging.LUMESOF_CONTROLLER_ID: str(controller_id),
            }
        ):
            structuredLogger.info(
                "DestroyControllerResources received",
                event="lumeflow.opnet.destroy_controller_resources.received",
                attrs={"usecase": request.usecase},
            )

            async with self._controller_session_maker() as session:
                row = (
                    await session.execute(
                        select(TabControllers.id)
                        .where(
                            (TabControllers.id == controller_id)
                            & (TabControllers.cluster_id == self._cluster_id)
                            & (TabControllers.usecase == self._usecase)
                        )
                    )
                ).one_or_none()
            if row is None:
                await self._async_deleteSubstrateJobId(controller_id=controller_id)
                structuredLogger.info(
                    "DestroyControllerResources controller already absent; substrate job cleanup requested",
                    event="lumeflow.opnet.destroy_controller_resources.idempotent",
                    attrs={"controller_present": False},
                )
                return opnet_controller_pb2.OpNetDestroyControllerResourcesResponse()

            await self._node_collection.async_loadAllNodes(
                session_maker=self._controller_session_maker,
                controller_ids=[controller_id],
            )
            nodes = self._node_collection.getNodesByController(controller_id)
            nodeNotFoundCount = 0
            for node in nodes:
                try:
                    await self._node_collection.async_removeNode(
                        session_maker=self._controller_session_maker,
                        node_id=node.id,
                    )
                except OpNetError as exc:
                    if exc.code != OpNetErrorCode.NOT_FOUND:
                        structuredLogger.info(
                            "DestroyControllerResources node teardown failed",
                            event="lumeflow.opnet.destroy_controller_resources.failed",
                            attrs={"stage": "node_remove", "details": exc.message},
                        )
                        self._abort_with_opnet_error(exc)
                    nodeNotFoundCount += 1
                await self._async_deleteSubstrateNodeId(node_id=node.id)

            async with self._controller_session_maker() as session:
                link_rows = (
                    await session.execute(
                        select(TabLinks.id, TabLinks.link_class)
                        .join(TabControllers, TabLinks.controller_id == TabControllers.id)
                        .where(
                            (TabLinks.controller_id == controller_id)
                            & (TabControllers.cluster_id == self._cluster_id)
                            & (TabControllers.usecase == self._usecase)
                        )
                    )
                ).all()
            linkNotFoundCount = 0
            for link_id, link_class in link_rows:
                try:
                    await self._link_collection.async_removeLink(
                        session_maker=self._controller_session_maker,
                        link_id=link_id,
                    )
                except OpNetError as exc:
                    if exc.code != OpNetErrorCode.NOT_FOUND:
                        structuredLogger.info(
                            "DestroyControllerResources link teardown failed",
                            event="lumeflow.opnet.destroy_controller_resources.failed",
                            attrs={"stage": "link_remove", "details": exc.message},
                        )
                        self._abort_with_opnet_error(exc)
                    linkNotFoundCount += 1
                if (link_class or "").strip().upper() == _LINK_CLASS_CALL:
                    # A call link has no queue; its call queue goes with the
                    # substrate job below.
                    continue
                await self._async_deleteSubstrateQueue(
                    controller_id=controller_id,
                    link_id=link_id,
                )

            try:
                await self._controller_collection.async_stopController(
                    session_maker=self._controller_session_maker,
                    controller_id=controller_id,
                )
            except OpNetError as exc:
                if exc.code != OpNetErrorCode.NOT_FOUND:
                    structuredLogger.info(
                        "DestroyControllerResources controller teardown failed",
                        event="lumeflow.opnet.destroy_controller_resources.failed",
                        attrs={"stage": "controller_remove", "details": exc.message},
                    )
                    self._abort_with_opnet_error(exc)
            await self._async_deleteSubstrateJobId(controller_id=controller_id)
            structuredLogger.info(
                "DestroyControllerResources completed",
                event="lumeflow.opnet.destroy_controller_resources.completed",
                attrs={
                    "node_count": len(nodes),
                    "node_not_found_count": nodeNotFoundCount,
                    "link_count": len(link_rows),
                    "link_not_found_count": linkNotFoundCount,
                },
            )
            return opnet_controller_pb2.OpNetDestroyControllerResourcesResponse()
    @_rpcExceptionTrap("SetHeartbeatResp")
    async def SetHeartbeatResp(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetSetHeartbeatRespRequest,
            opnet_controller_pb2.OpNetSetHeartbeatRespResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "SetHeartbeatResp")
        if not request.entries:
            raise GRPCError(Status.INVALID_ARGUMENT, "entries must include at least one entry.")

        entries: List[Tuple[uuid.UUID, opnet_types_pb2.OpNetCtlToNodeHeartbeat]] = []
        seen_node_ids: set[uuid.UUID] = set()
        for entry in request.entries:
            node_id = self._parse_uuid(entry.node_id, "entries.node_id")
            if node_id in seen_node_ids:
                raise GRPCError(Status.INVALID_ARGUMENT, "entries must not contain duplicate node_id values.")
            seen_node_ids.add(node_id)
            if not entry.HasField("resp"):
                raise GRPCError(Status.INVALID_ARGUMENT, "entries.resp must be provided.")
            entries.append((node_id, entry.resp))

        try:
            await self._controller_collection.async_setHeartbeatResp(
                session_maker=self._controller_session_maker,
                entries=entries,
            )
        except OpNetError as exc:
            self._abort_with_opnet_error(exc)

        await stream.send_message(opnet_controller_pb2.OpNetSetHeartbeatRespResponse())

    @_rpcExceptionTrap("GetNumHeartbeatDeliveries")
    async def GetNumHeartbeatDeliveries(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetNumHeartbeatDeliveriesRequest,
            opnet_controller_pb2.OpNetGetNumHeartbeatDeliveriesResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "GetNumHeartbeatDeliveries")
        if not request.node_ids:
            raise GRPCError(Status.INVALID_ARGUMENT, "node_ids must include at least one entry.")

        node_ids: List[uuid.UUID] = []
        seen_node_ids: set[uuid.UUID] = set()
        for raw_node_id in request.node_ids:
            node_id = self._parse_uuid(raw_node_id, "node_ids")
            if node_id in seen_node_ids:
                raise GRPCError(Status.INVALID_ARGUMENT, "node_ids must not contain duplicate values.")
            seen_node_ids.add(node_id)
            node_ids.append(node_id)

        try:
            counts = await self._controller_collection.async_getNumHeartbeatDeliveries(
                session_maker=self._controller_session_maker,
                node_ids=node_ids,
            )
        except OpNetError as exc:
            self._abort_with_opnet_error(exc)

        response = opnet_controller_pb2.OpNetGetNumHeartbeatDeliveriesResponse()
        for node_id in node_ids:
            response.entries.add(node_id=str(node_id), delivery_count=counts[node_id])
        await stream.send_message(response)

    @_rpcExceptionTrap("GetHeartbeatCount")
    async def GetHeartbeatCount(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetHeartbeatCountRequest,
            opnet_controller_pb2.OpNetGetHeartbeatCountResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "GetHeartbeatCount")
        logger.info(
            "GetHeartbeatCount request received node_count=%d",
            len(request.node_ids),
        )
        if not request.node_ids:
            logger.warning("GetHeartbeatCount rejected: node_ids is empty")
            raise GRPCError(Status.INVALID_ARGUMENT, "node_ids must include at least one entry.")

        node_ids: List[uuid.UUID] = []
        seen_node_ids: set[uuid.UUID] = set()
        for raw_node_id in request.node_ids:
            node_id = self._parse_uuid(raw_node_id, "node_ids")
            if node_id in seen_node_ids:
                raise GRPCError(Status.INVALID_ARGUMENT, "node_ids must not contain duplicate values.")
            seen_node_ids.add(node_id)
            node_ids.append(node_id)

        try:
            counts = await self._controller_collection.async_getHeartbeatCount(
                session_maker=self._controller_session_maker,
                node_ids=node_ids,
            )
        except OpNetError as exc:
            self._abort_with_opnet_error(exc)

        response = opnet_controller_pb2.OpNetGetHeartbeatCountResponse()
        for node_id in node_ids:
            response.entries.add(node_id=str(node_id), heartbeat_count=counts[node_id])
        logger.info(
            "GetHeartbeatCount response ready node_count=%d entries=%d",
            len(node_ids),
            len(response.entries),
        )
        await stream.send_message(response)

    @_rpcExceptionTrap("GetNodesWithoutHeartbeats")
    async def GetNodesWithoutHeartbeats(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetNodesWithoutHeartbeatsRequest,
            opnet_controller_pb2.OpNetGetNodesWithoutHeartbeatsResponse,
        ],
    ) -> None:
        await self._recv_request(stream, "GetNodesWithoutHeartbeats")
        logger.info("GetNodesWithoutHeartbeats request received")

        try:
            node_ids = await self._controller_collection.async_getNodesWithoutHeartbeats(
                session_maker=self._controller_session_maker,
            )
        except OpNetError as exc:
            self._abort_with_opnet_error(exc)

        response = opnet_controller_pb2.OpNetGetNodesWithoutHeartbeatsResponse(
            node_ids=[str(node_id) for node_id in node_ids],
        )
        logger.info(
            "GetNodesWithoutHeartbeats response ready node_count=%d",
            len(response.node_ids),
        )
        await stream.send_message(response)

    @_rpcExceptionTrap("GetNodeStatuses")
    async def GetNodeStatuses(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetNodeStatusesRequest,
            opnet_controller_pb2.OpNetGetNodeStatusesResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "GetNodeStatuses")
        if not request.node_ids:
            raise GRPCError(Status.INVALID_ARGUMENT, "node_ids must include at least one entry.")

        node_ids: List[uuid.UUID] = []
        seen_node_ids: set[uuid.UUID] = set()
        for raw_node_id in request.node_ids:
            node_id = self._parse_uuid(raw_node_id, "node_ids")
            if node_id in seen_node_ids:
                raise GRPCError(Status.INVALID_ARGUMENT, "node_ids must not contain duplicate values.")
            seen_node_ids.add(node_id)
            node_ids.append(node_id)

        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "GetNodeStatuses",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(self._cluster_id),
            }
        ):
            structuredLogger.info(
                "GetNodeStatuses request received",
                event="lumeflow.opnet.get_node_statuses.received",
                attrs={
                    "node_count": len(node_ids),
                },
            )
            try:
                snapshots = await self._controller_collection.async_getNodeStatuses(
                    session_maker=self._controller_session_maker,
                    node_ids=node_ids,
                )
            except OpNetError as exc:
                self._abort_with_opnet_error(exc)

            response = opnet_controller_pb2.OpNetGetNodeStatusesResponse()
            default_snapshot = OpNetNodeStatusSnapshot(
                status=opnet_types_pb2.OperatorStatus.OPERATOR_STATUS_UNSPECIFIED,
                has_heartbeat=False,
            )
            for node_id in node_ids:
                snapshot = snapshots.get(node_id, default_snapshot)
                entry = response.entries.add(
                    node_id=str(node_id),
                    status=snapshot.status,
                    has_heartbeat=snapshot.has_heartbeat,
                    message=snapshot.message or "",
                    heartbeat_unix_ms=snapshot.heartbeat_unix_ms,
                    heartbeat_age_ms=snapshot.heartbeat_age_ms,
                    status_source=snapshot.status_source,
                    detail_message=snapshot.detail_message or "",
                )

            structuredLogger.info(
                "GetNodeStatuses response ready",
                event="lumeflow.opnet.get_node_statuses.completed",
                attrs={
                    "node_count": len(node_ids),
                    "entry_count": len(response.entries),
                },
            )
            await stream.send_message(response)

    @_rpcExceptionTrap("GetSubstrate")
    async def GetSubstrate(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetSubstrateRequest,
            opnet_controller_pb2.OpNetGetSubstrateResponse,
        ],
    ) -> None:
        await self._recv_request(stream, "GetSubstrate")
        substrate = self._controller_collection.getSubstrate()
        await stream.send_message(
            opnet_controller_pb2.OpNetGetSubstrateResponse(substrate=substrate)
        )

    @_rpcExceptionTrap("GetOrCreateSyncScatterGatherHandles")
    async def GetOrCreateSyncScatterGatherHandles(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest,
            opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "GetOrCreateSyncScatterGatherHandles")
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )
        controller_id = self._parse_uuid(request.controller_id, "controller_id")
        injector_link_id = self._parse_uuid(request.injector_link_id, "injector_link_id")
        retriever_link_id = self._parse_uuid(request.retriever_link_id, "retriever_link_id")
        max_concurrency = int(request.max_concurrency) if request.max_concurrency > 0 else 1
        subport_name = request.subport_name.strip() or _SYNC_SCATTER_GATHER_SUBPORT_NAME

        injector_owner_controller_id = await self._async_getControllerIdForLink(
            link_id=injector_link_id
        )
        retriever_owner_controller_id = await self._async_getControllerIdForLink(
            link_id=retriever_link_id
        )
        if injector_owner_controller_id != controller_id:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "injector_link_id does not belong to controller_id.",
            )
        if retriever_owner_controller_id != controller_id:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "retriever_link_id does not belong to controller_id.",
            )
        await self._async_createSubstrateNodeId(
            node_id=controller_id,
            controller_id=controller_id,
        )
        await self._async_createSubstrateIngressPromiseNamespace(controller_id=controller_id)
        (
            scatterer_connection_id,
            gatherer_consumer_handle,
            bridge_link_ref,
        ) = await self._async_getOrCreateSyncScatterGatherHandles(
            controller_id=controller_id,
            injector_link_id=injector_link_id,
            retriever_link_id=retriever_link_id,
            subport_name=subport_name,
            max_concurrency=max_concurrency,
        )
        await stream.send_message(
            opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesResponse(
                scatterer_connection_id=scatterer_connection_id,
                gatherer_consumer_handle=gatherer_consumer_handle,
                bridge_link_ref=bridge_link_ref,
            )
        )

    @_rpcExceptionTrap("GetOrCreateInjectorProducerHandle")
    async def GetOrCreateInjectorProducerHandle(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleRequest,
            opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "GetOrCreateInjectorProducerHandle")
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )
        controller_id = self._parse_uuid(request.controller_id, "controller_id")
        link_id = self._parse_uuid(request.link_id, "link_id")

        owner_controller_id = await self._async_getControllerIdForLink(link_id=link_id)
        if owner_controller_id != controller_id:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "link_id does not belong to controller_id.",
            )
        await self._async_createSubstrateNodeId(
            node_id=controller_id,
            controller_id=controller_id,
        )
        producer_handle = await self._async_getOrCreateInjectorProducerHandle(
            controller_id=controller_id,
            link_id=link_id,
        )
        cleaned_producer_handle = producer_handle.strip()
        if not cleaned_producer_handle:
            raise GRPCError(
                Status.INTERNAL,
                "GetOrCreateInjectorProducerHandle resolved empty producer_handle.",
            )
        await stream.send_message(
            opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleResponse(
                producer_handle=cleaned_producer_handle,
            )
        )

    @_rpcExceptionTrap("InjectMessageIntoLink")
    async def InjectMessageIntoLink(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest,
            opnet_controller_pb2.OpNetInjectMessageIntoLinkResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "InjectMessageIntoLink")
        trace_id = (
            request.message.message_context.trace_id
            if request.HasField("message")
            and request.message.HasField("message_context")
            and request.message.message_context.trace_id
            else "<none>"
        )
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )
        producer_handle = request.producer_handle.strip()
        if not producer_handle:
            raise GRPCError(Status.INVALID_ARGUMENT, "producer_handle must be provided.")
        if not request.HasField("message"):
            raise GRPCError(Status.INVALID_ARGUMENT, "message must be provided.")
        if not request.message.payload_type.SerializeToString():
            raise GRPCError(Status.INVALID_ARGUMENT, "message.payload_type must be provided.")
        message_id = self._parseMessageId(request.message_id)
        injectContextAttrs = {
            lumesof_logging.RPC_METHOD: "InjectMessageIntoLink",
            lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
            lumesof_logging.LUMESOF_LINK_REF: _loggableProducerHandle(producer_handle, groupId=self._substrateConfig.groupId),
        }
        if trace_id != "<none>":
            injectContextAttrs[lumesof_logging.TRACE_ID] = trace_id
        with lumesof_logging.loggingContext(**injectContextAttrs):
            structuredLogger.debug(
                "InjectMessageIntoLink request",
                event="lumeflow.opnet.inject_message.request",
                attrs={
                    "usecase": request.usecase,
                    "payload_type": (
                        request.message.payload_type.type_url
                        if request.HasField("message")
                        else "<none>"
                    ),
                    "payload_bytes": len(request.message.payload) if request.HasField("message") else 0,
                    "bridge_link_ref_count": (
                        len(request.message.message_context.bridge_link_refs)
                        if request.HasField("message") and request.message.HasField("message_context")
                        else 0
                    ),
                },
            )
            structuredLogger.debug(
                "InjectMessageIntoLink enqueueing via substrate",
                event="lumeflow.opnet.inject_message.dispatch",
                attrs={
                    "producer_handle": _loggableProducerHandle(producer_handle, groupId=self._substrateConfig.groupId),
                    "message_id": message_id,
                },
            )
            inject_result = await self._async_injectMessageIntoLink(
                producer_handle=producer_handle,
                message_id=message_id,
                opnet_message=request.message,
            )
            structuredLogger.debug(
                "InjectMessageIntoLink response",
                event="lumeflow.opnet.inject_message.completed",
                attrs={
                    "producer_handle": _loggableProducerHandle(producer_handle, groupId=self._substrateConfig.groupId),
                    "ok": inject_result.ok,
                    "details": inject_result.message or "<none>",
                },
            )
            response = opnet_controller_pb2.OpNetInjectMessageIntoLinkResponse()
            response.result.CopyFrom(inject_result)
            await stream.send_message(response)

    @_rpcExceptionTrap("GetNodeBindToken")
    async def GetNodeBindToken(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetGetNodeBindTokenRequest,
            opnet_controller_pb2.OpNetGetNodeBindTokenResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "GetNodeBindToken")
        response = await self.async_getNodeBindToken(request)
        await stream.send_message(response)

    async def async_getNodeBindToken(
        self,
        request: opnet_controller_pb2.OpNetGetNodeBindTokenRequest,
    ) -> opnet_controller_pb2.OpNetGetNodeBindTokenResponse:
        """Return the bind token of an existing node (substrate design §16),
        for Flow Server to relaunch it. Served on the manager's
        control-plane-only listener; the token is never logged."""
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        if cluster_id != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        if request.usecase != self._usecase:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "usecase does not match the service collection.",
            )
        node_id = self._parse_uuid(request.node_id, "node_id")
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "GetNodeBindToken",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
                lumesof_logging.LUMESOF_NODE_ID: str(node_id),
            }
        ):
            token = await self.async_getNodeBindTokenForNode(node_id=node_id)
            structuredLogger.info(
                "GetNodeBindToken completed",
                event="lumeflow.opnet.get_node_bind_token.completed",
                attrs={"token_fingerprint": secretFingerprint(token)},
            )
            return opnet_controller_pb2.OpNetGetNodeBindTokenResponse(node_bind_token=token)

    @_rpcExceptionTrap("RegisterCallLinks")
    async def RegisterCallLinks(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetRegisterCallLinksRequest,
            opnet_controller_pb2.OpNetRegisterCallLinksResponse,
        ],
    ) -> None:
        request = await self._recv_request(stream, "RegisterCallLinks")
        response = await self.async_registerCallLinks(request)
        await stream.send_message(response)

    async def async_registerCallLinks(
        self,
        request: opnet_controller_pb2.OpNetRegisterCallLinksRequest,
    ) -> opnet_controller_pb2.OpNetRegisterCallLinksResponse:
        """Register the call links of a controller with the substrate (substrate design §15.1).

        Flow Server sends one registration per call edge of its DAG, once
        every node of the job exists and before any operator launches. The
        namespaces derive from the logical operator names
        (`_promiseNamespaceId`), so nothing here depends on which nodes are
        alive. Each link is registered with the substrate, then its callee
        operator and service port are recorded on its `tab_links` row, which
        `Connect` reads. A repeat that names a different callee or service port
        than the recorded one is FAILED_PRECONDITION; the substrate refuses a
        repeat with different producers. A database error is UNAVAILABLE, so
        the caller retries.
        """
        cluster_id = self._parse_uuid(request.cluster_id, "cluster_id")
        if not request.usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase must be provided.")
        controller_id = self._parse_uuid(request.controller_id, "controller_id")
        if cluster_id != self._cluster_id:
            raise GRPCError(Status.INVALID_ARGUMENT, "cluster_id does not match the service collection.")
        if request.usecase != self._usecase:
            raise GRPCError(Status.INVALID_ARGUMENT, "usecase does not match the service collection.")
        for registration in request.call_links:
            if (
                not registration.link_name
                or not registration.callee_operator
                or not registration.service_port
                or not registration.caller_operators
                or not all(registration.caller_operators)
            ):
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f'call link "{registration.link_name}" must name its link, callee operator, service port '
                    "and at least one caller operator.",
                )
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "RegisterCallLinks",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(cluster_id),
                lumesof_logging.LUMESOF_CONTROLLER_ID: str(controller_id),
            }
        ):
            try:
                for registration in request.call_links:
                    await self._async_registerCallLink(controller_id=controller_id, registration=registration)
            except DBAPIError as exc:
                logger.warning(
                    "RegisterCallLinks database error controller_id=%s",
                    controller_id,
                    exc_info=True,
                )
                raise GRPCError(Status.UNAVAILABLE, "database unavailable registering call links.") from exc
            structuredLogger.info(
                "RegisterCallLinks completed",
                event="lumeflow.opnet.register_call_links.completed",
                attrs={"call_link_count": len(request.call_links)},
            )
        return opnet_controller_pb2.OpNetRegisterCallLinksResponse()

    async def _async_registerCallLink(
        self,
        *,
        controller_id: uuid.UUID,
        registration: opnet_controller_pb2.OpNetCallLinkRegistration,
    ) -> None:
        """Register one call link and record its callee on the link's row."""
        async with self._controller_session_maker() as session:
            row = (
                await session.execute(
                    select(
                        TabLinks.id,
                        TabLinks.link_class,
                        TabLinks.callee_operator,
                        TabLinks.service_port,
                    )
                    .join(TabControllers, TabLinks.controller_id == TabControllers.id)
                    .where(TabLinks.controller_id == controller_id)
                    .where(TabLinks.link_name == registration.link_name)
                    .where(TabControllers.cluster_id == self._cluster_id)
                    .where(TabControllers.usecase == self._usecase)
                )
            ).one_or_none()
        if row is None or (row.link_class or "").strip().upper() != _LINK_CLASS_CALL:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f'Link "{registration.link_name}" is not a call link of controller {controller_id}.',
            )
        if row.callee_operator is not None and (
            row.callee_operator != registration.callee_operator or row.service_port != registration.service_port
        ):
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f'Call link "{registration.link_name}" is registered to {row.callee_operator}.{row.service_port}, '
                f"not {registration.callee_operator}.{registration.service_port}.",
            )
        producerNamespaceIds = sorted(
            {
                str(self._promiseNamespaceId(controller_id=controller_id, logical_operator_name=operatorName))
                for operatorName in registration.caller_operators
            }
        )
        await self._async_registerSubstrateCallLink(
            controller_id=controller_id,
            call_link=registration.link_name,
            callee_namespace_id=str(
                self._promiseNamespaceId(
                    controller_id=controller_id,
                    logical_operator_name=registration.callee_operator,
                )
            ),
            service_port=registration.service_port,
            producer_namespace_ids=producerNamespaceIds,
        )
        if row.callee_operator is None:
            # Recorded after the substrate accepted it, so a recorded link is
            # always a registered one: Connect binds only to call queues that exist.
            async with self._controller_session_maker() as session:
                async with session.begin():
                    await session.execute(
                        update(TabLinks)
                        .where(TabLinks.id == row.id)
                        .where(TabLinks.callee_operator.is_(None))
                        .values(
                            callee_operator=registration.callee_operator,
                            service_port=registration.service_port,
                        )
                    )

    async def async_getCallQueueLinkRefsForNode(
        self,
        *,
        controller_id: uuid.UUID,
        node_id: uuid.UUID,
    ) -> dict[str, str]:
        """The link ref of the call queue each CALL and SERVICE port of a node binds to.

        Both read the call link's recorded registration: the call queue id
        derives from the callee operator's namespace and the service port
        (Promise state design §6). A SERVICE port binds to the queue of the
        call link it consumes, which is its own. Nothing depends on a live
        node of the callee. A call link not registered yet is UNAVAILABLE,
        retryable: the sidecar retries Connect on it from plan PR 16 (P1). A
        database error is UNAVAILABLE too.
        """
        try:
            async with self._controller_session_maker() as session:
                rows = (
                    await session.execute(
                        select(
                            TabPorts.name,
                            TabPorts.kind,
                            TabLinks.link_name,
                            TabLinks.link_class,
                            TabLinks.callee_operator,
                            TabLinks.service_port,
                        )
                        .join(t_join_port_link_bindings, TabPorts.id == t_join_port_link_bindings.c.port_id)
                        .join(TabLinks, TabLinks.id == t_join_port_link_bindings.c.link_id)
                        .where(TabPorts.node_id == node_id)
                        .where(TabPorts.kind.in_([_PORT_KIND_CALL, _PORT_KIND_SERVICE]))
                    )
                ).all()
        except DBAPIError as exc:
            raise GRPCError(Status.UNAVAILABLE, "database unavailable resolving call queues.") from exc
        linkRefsByPort: dict[str, str] = {}
        for portName, portKind, linkName, linkClass, calleeOperator, servicePort in rows:
            if (linkClass or "").strip().upper() != _LINK_CLASS_CALL:
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f'Port {portName} is bound to link "{linkName}", which is not a call link.',
                )
            if calleeOperator is None:
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f'Call link "{linkName}" is not registered yet.',
                )
            if portKind == _PORT_KIND_SERVICE and portName != servicePort:
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f'SERVICE port {portName} is bound to call link "{linkName}" of service port {servicePort}.',
                )
            linkRefsByPort[portName] = self._substrateConfig.buildLinkRef(
                link_id=callQueueId(
                    jobId=str(controller_id),
                    calleeNamespaceId=str(
                        self._promiseNamespaceId(controller_id=controller_id, logical_operator_name=calleeOperator)
                    ),
                    servicePort=servicePort,
                )
            )
        return linkRefsByPort

    async def _async_registerSubstrateCallLink(
        self,
        *,
        controller_id: uuid.UUID,
        call_link: str,
        callee_namespace_id: str,
        service_port: str,
        producer_namespace_ids: list[str],
    ) -> None:
        """Sends the substrate's RegisterCallLink (Promise state design §5)."""

        def _requestFactory() -> opnet_substrate_pb2.OpNetSubstrateRegisterCallLinkRequest:
            return opnet_substrate_pb2.OpNetSubstrateRegisterCallLinkRequest(
                job_id=str(controller_id),
                call_link=call_link,
                callee_namespace_id=callee_namespace_id,
                service_port=service_port,
                producer_namespace_ids=producer_namespace_ids,
                pending_ack_max_duration_millis=self._getPendingAckMaxDurationMillis(),
            )

        response = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="RegisterCallLink",
            rpc_name="RegisterCallLink",
            request_factory=_requestFactory,
        )
        result = self._getUnaryResultOrRaise(response=response, operation="RegisterCallLink")
        self._ensureSubstrateResultOk(result=result, operation="RegisterCallLink")
        structuredLogger.info(
            "Call link registered",
            event="lumeflow.opnet.call_link.registered",
            attrs={
                lumesof_logging.LUMESOF_CONTROLLER_ID: str(controller_id),
                "call_link": call_link,
                "callee_namespace_id": callee_namespace_id,
                "service_port": service_port,
                "producer_namespace_ids": producer_namespace_ids,
            },
        )

    # ---- Managed hibernation (hibernation design §8, §14.1; substrate §5.3) ----
    # Served by `OpNetHibernationService` on the hibernation listener only.

    async def async_prepareForHibernation(
        self,
        request: opnet_controller_pb2.OpNetPrepareForHibernationRequest,
    ) -> opnet_controller_pb2.OpNetPrepareForHibernationResponse:
        """Fence the substrate, then checkpoint and read every voting replica.

        Synchronous and idempotent per (C, H, G): a retry replays the fence
        (F' >= F) and checkpoints again. Both receipts or none; an incomplete
        replica set fails UNAVAILABLE and is retried by the caller.
        """
        replicaTargets = self._requireVotingReplicaTargets()
        self._requireCollectionCluster(request.cluster_id)
        hibernationId = str(self._parse_uuid(request.hibernation_id, "hibernation_id"))
        generation = self._requireGeneration(request.generation)
        structuredLogger.info(
            "PrepareForHibernation request",
            event="lumeflow.opnet.hibernation.prepare.request",
            attrs={
                "hibernation_id": hibernationId,
                "generation": generation,
                "workload_receipt_digest": request.workload_receipt_digest.hex(),
                "replica_count": len(replicaTargets),
            },
        )
        fenceResponse = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="SetMutationFence",
            rpc_name="SetMutationFence",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateSetMutationFenceRequest(
                hibernation_id=hibernationId,
                generation=generation,
            ),
        )
        fenceResult = self._getUnaryResultOrRaise(response=fenceResponse, operation="SetMutationFence")
        self._ensureSubstrateResultOk(result=fenceResult, operation="SetMutationFence")
        fenceIndex = int(fenceResponse.fence_index)
        fenceTerm = int(fenceResponse.fence_term)
        if fenceIndex <= 0 or fenceTerm <= 0:
            # A substrate older than the fence term answers 0; a receipt never
            # carries a placeholder.
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"SetMutationFence answered fence_index={fenceIndex} fence_term={fenceTerm}; "
                "both must be set.",
            )
        structuredLogger.info(
            "Substrate mutation fence applied",
            event="lumeflow.opnet.hibernation.prepare.fenced",
            attrs={
                "hibernation_id": hibernationId,
                "generation": generation,
                "fence_index": fenceIndex,
                "fence_term": fenceTerm,
                "replayed": bool(fenceResponse.replayed),
            },
        )

        outcomes = await self._async_checkpointVotingReplicas(
            replicaTargets=replicaTargets,
            fenceIndex=fenceIndex,
        )
        self._raiseIfReplicaSetIncomplete(outcomes=outcomes, operation="PrepareForHibernation")
        # Every replica's disk is retained across the sleep by its claim
        # (hibernation design §10.1); a replica on no claim cannot hibernate,
        # and retrying will not change that.
        unclaimed = [outcome.displayName() for outcome in outcomes if not outcome.status.claim_name]
        if unclaimed:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"replica without a claim name: {', '.join(unclaimed)}",
            )
        replicas = sorted(
            (
                opnet_controller_pb2.OpNetReplicaCheckpoint(
                    node_id=outcome.status.node_id,
                    claim_name=outcome.status.claim_name,
                    snapshot_index=outcome.status.snapshot_index,
                    fsync_complete=outcome.status.fsync_complete,
                )
                for outcome in outcomes
            ),
            key=lambda entry: entry.node_id.encode("utf-8"),
        )
        response = opnet_controller_pb2.OpNetPrepareForHibernationResponse(
            quiesce=opnet_controller_pb2.OpNetQuiesceReceipt(
                term=fenceTerm,
                fence_index=fenceIndex,
                committed_index=fenceIndex,
                applied_index=min(outcome.status.applied_index for outcome in outcomes),
            ),
            checkpoint=opnet_controller_pb2.OpNetCheckpointReceipt(
                checkpoint_index=min(entry.snapshot_index for entry in replicas),
                checkpoint_digest=checkpointDigest(fenceIndex=fenceIndex, replicas=replicas),
                replicas=replicas,
            ),
        )
        structuredLogger.info(
            "PrepareForHibernation complete",
            event="lumeflow.opnet.hibernation.prepare.completed",
            attrs={
                "hibernation_id": hibernationId,
                "generation": generation,
                "fence_index": fenceIndex,
                "applied_index": response.quiesce.applied_index,
                "checkpoint_index": response.checkpoint.checkpoint_index,
                "checkpoint_digest": response.checkpoint.checkpoint_digest.hex(),
                "replicas": ",".join(entry.node_id for entry in replicas),
            },
        )
        return response

    async def async_resumeAfterHibernation(
        self,
        request: opnet_controller_pb2.OpNetResumeAfterHibernationRequest,
    ) -> opnet_controller_pb2.OpNetResumeReceipt:
        """Clear the substrate's mutation fence for exactly (H, G).

        With no fence set (an abort before any fence applied) the substrate
        records G as the last cleared generation. A refusal passes through.
        """
        self._requireVotingReplicaTargets()
        self._requireCollectionCluster(request.cluster_id)
        hibernationId = str(self._parse_uuid(request.hibernation_id, "hibernation_id"))
        generation = self._requireGeneration(request.generation)
        structuredLogger.info(
            "ResumeAfterHibernation request",
            event="lumeflow.opnet.hibernation.resume.request",
            attrs={
                "hibernation_id": hibernationId,
                "generation": generation,
                "phase": request.phase,
                "checkpoint_digest": request.checkpoint_digest.hex() or "<none>",
            },
        )
        clearResponse = await self._async_callSubstrateManagerWithLeaderRedirect(
            operation="ClearMutationFence",
            rpc_name="ClearMutationFence",
            request_factory=lambda: opnet_substrate_pb2.OpNetSubstrateClearMutationFenceRequest(
                hibernation_id=hibernationId,
                generation=generation,
            ),
        )
        clearResult = self._getUnaryResultOrRaise(response=clearResponse, operation="ClearMutationFence")
        self._ensureSubstrateResultOk(result=clearResult, operation="ClearMutationFence")
        clearIndex = int(clearResponse.clear_index)
        if clearIndex <= 0:
            # A substrate older than the clear index answers 0; a receipt never
            # carries a placeholder.
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"ClearMutationFence answered clear_index={clearIndex}; it must be set.",
            )
        structuredLogger.info(
            "Substrate mutation fence cleared",
            event="lumeflow.opnet.hibernation.resume.completed",
            attrs={
                "hibernation_id": hibernationId,
                "generation": generation,
                "replayed": bool(clearResponse.replayed),
                "clear_index": clearIndex,
            },
        )
        return opnet_controller_pb2.OpNetResumeReceipt(
            replayed=bool(clearResponse.replayed),
            clear_index=clearIndex,
        )

    async def async_checkpointOpNet(
        self,
        request: opnet_controller_pb2.OpNetCheckpointOpNetRequest,
    ) -> opnet_controller_pb2.OpNetCheckpointOpNetResponse:
        """The idle midpoint checkpoint: every voting replica, no fence index.

        Fences nothing and returns no receipt (hibernation design §5.3).
        """
        replicaTargets = self._requireVotingReplicaTargets()
        self._requireCollectionCluster(request.cluster_id)
        structuredLogger.info(
            "CheckpointOpNet request",
            event="lumeflow.opnet.hibernation.midpoint_checkpoint.request",
            attrs={
                "idle_epoch": int(request.idle_epoch),
                "operation_id": request.operation_id,
                "replica_count": len(replicaTargets),
            },
        )
        outcomes = await self._async_checkpointVotingReplicas(
            replicaTargets=replicaTargets,
            fenceIndex=None,
        )
        self._raiseIfReplicaSetIncomplete(outcomes=outcomes, operation="CheckpointOpNet")
        structuredLogger.info(
            "CheckpointOpNet complete",
            event="lumeflow.opnet.hibernation.midpoint_checkpoint.completed",
            attrs={
                "idle_epoch": int(request.idle_epoch),
                "operation_id": request.operation_id,
                "snapshot_indexes": ",".join(
                    f"{outcome.displayName()}={outcome.checkpoint.snapshot_index}"
                    for outcome in outcomes
                ),
            },
        )
        return opnet_controller_pb2.OpNetCheckpointOpNetResponse()

    def _requireVotingReplicaTargets(self) -> tuple[str, ...]:
        """Every voting replica's own node target; never the seed `nodeTargets`."""
        replicaTargets = tuple(self._substrateConfig.replicaNodeTargets)
        replicaCount = int(self._substrateConfig.replicaCount)
        if len(replicaTargets) == 0 or len(replicaTargets) != replicaCount:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "voting replica targets not configured "
                f"(targets={len(replicaTargets)}, replica_count={replicaCount}).",
            )
        return replicaTargets

    def _requireCollectionCluster(self, rawClusterId: str) -> uuid.UUID:
        clusterId = self._parse_uuid(rawClusterId, "cluster_id")
        if clusterId != self._cluster_id:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "cluster_id does not match the service collection.",
            )
        return clusterId

    @staticmethod
    def _requireGeneration(generation: int) -> int:
        if int(generation) <= 0:
            raise GRPCError(Status.INVALID_ARGUMENT, "generation must be > 0.")
        return int(generation)

    async def _async_checkpointVotingReplicas(
        self,
        *,
        replicaTargets: Sequence[str],
        fenceIndex: int | None,
    ) -> list[_ReplicaCheckpointOutcome]:
        return list(
            await asyncio.gather(
                *(
                    self._async_checkpointReplica(target=target, fenceIndex=fenceIndex)
                    for target in replicaTargets
                )
            )
        )

    async def _async_checkpointReplica(
        self,
        *,
        target: str,
        fenceIndex: int | None,
    ) -> _ReplicaCheckpointOutcome:
        """CheckpointReplica, then GetReplicaStatus, on one replica; never raises
        for a replica failure, which the outcome carries instead."""
        checkpoint = None
        status = None
        checkpointFailures: list[str] = []
        statusFailures: list[str] = []
        channel, nodeClient = self._createSubstrateNodeClientForTarget(target=target)
        try:
            checkpointRequest = opnet_substrate_pb2.OpNetSubstrateCheckpointReplicaRequest()
            if fenceIndex is not None:
                checkpointRequest.fence_index = fenceIndex
            try:
                checkpoint = await nodeClient.CheckpointReplica(
                    checkpointRequest,
                    timeout=_REPLICA_CHECKPOINT_TIMEOUT_SECONDS,
                )
            except GRPCError as exc:
                # Includes UNAVAILABLE `SNAPSHOT_BUSY:`, which the caller retries.
                checkpointFailures.append(f"CheckpointReplica {exc.status.name}: {exc.message}")
            except (OSError, asyncio.TimeoutError, StreamTerminatedError, ProtocolError) as exc:
                checkpointFailures.append(f"CheckpointReplica unreachable: {exc!r}")
            # Read even after a failed checkpoint: the status names the replica.
            try:
                status = await nodeClient.GetReplicaStatus(
                    opnet_substrate_pb2.OpNetSubstrateGetReplicaStatusRequest(),
                    timeout=_REPLICA_STATUS_TIMEOUT_SECONDS,
                )
            except GRPCError as exc:
                statusFailures.append(f"GetReplicaStatus {exc.status.name}: {exc.message}")
            except (OSError, asyncio.TimeoutError, StreamTerminatedError, ProtocolError) as exc:
                statusFailures.append(f"GetReplicaStatus unreachable: {exc!r}")
        finally:
            channel.close()

        if checkpoint is not None:
            if not checkpoint.fsync_complete:
                checkpointFailures.append("checkpoint answered fsync_complete=false")
            if fenceIndex is not None and checkpoint.snapshot_index < fenceIndex:
                checkpointFailures.append(
                    f"checkpoint snapshot_index={checkpoint.snapshot_index} < F={fenceIndex}"
                )
        if fenceIndex is not None and status is not None:
            # The receipt carries the status, so the status itself must prove F.
            if not status.node_id:
                statusFailures.append("status has no node_id")
            if status.applied_index < fenceIndex:
                statusFailures.append(f"status applied_index={status.applied_index} < F={fenceIndex}")
            if status.snapshot_index < fenceIndex:
                statusFailures.append(f"status snapshot_index={status.snapshot_index} < F={fenceIndex}")
            if not status.fsync_complete:
                statusFailures.append("status fsync_complete=false")
        # The midpoint checkpoint needs no status: a failed read there only
        # loses the replica's node id from an error message.
        failures = checkpointFailures + (statusFailures if fenceIndex is not None else [])
        return _ReplicaCheckpointOutcome(
            target=target,
            checkpoint=checkpoint,
            status=status,
            failure="; ".join(failures),
        )

    def _raiseIfReplicaSetIncomplete(
        self,
        *,
        outcomes: Sequence[_ReplicaCheckpointOutcome],
        operation: str,
    ) -> None:
        incomplete = [outcome for outcome in outcomes if outcome.failure]
        for outcome in incomplete:
            structuredLogger.warning(
                "Substrate replica checkpoint incomplete",
                event="lumeflow.opnet.hibernation.replica.incomplete",
                attrs={
                    "operation": operation,
                    "replica": outcome.displayName(),
                    "target": outcome.target,
                    "details": outcome.failure,
                },
            )
        if incomplete:
            raise GRPCError(
                Status.UNAVAILABLE,
                f"incomplete replica set: {', '.join(outcome.displayName() for outcome in incomplete)}",
            )
        nodeIds = [outcome.status.node_id for outcome in outcomes if outcome.status is not None]
        duplicates = sorted({nodeId for nodeId in nodeIds if nodeIds.count(nodeId) > 1})
        if duplicates:
            # Two targets reached one replica: the set the receipt would prove
            # is not the voting set.
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"voting replica targets reach replica {', '.join(duplicates)} more than once.",
            )

    async def _recv_request(
        self,
        stream: Stream[object, object],
        rpc_name: str,
    ) -> object:
        request = await stream.recv_message()
        if request is None:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{rpc_name} request missing payload.")
        return request

    def _parse_uuid(
        self,
        raw_value: str,
        field_name: str,
    ) -> uuid.UUID:
        if not raw_value:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{field_name} must be provided.")
        try:
            return uuid.UUID(raw_value)
        except ValueError:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{field_name} must be a valid UUID string.")

    def _parseMessageId(self, raw_value: str) -> str:
        """The caller's `message_id`, stripped, in the exact shape braft stores.

        Pre-MVP the field is required: OpNet Manager never mints an inject id,
        so an absent one is the caller's bug, not a cue to fall back.
        """
        message_id = raw_value.strip()
        if not message_id:
            raise GRPCError(Status.INVALID_ARGUMENT, "message_id must be provided.")
        if not _UUID_SHAPE.fullmatch(message_id):
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "message_id must be a UUID string (8-4-4-4-12 hex).",
            )
        return message_id

    def _abort_with_opnet_error(
        self,
        error: OpNetError,
    ) -> None:
        status = _grpc_status_from_opnet(error.code)
        structuredLogger.info(
            "RPC aborted",
            event="lumeflow.opnet.rpc.aborted",
            attrs={
                "grpc_status": status.name,
                "opnet_error_code": error.code.name,
                "details": error.message,
            },
        )
        raise GRPCError(status, error.message)


class OpNetHibernationService(opnet_controller_grpc.OpNetHibernationServiceBase):
    """The hibernation RPCs, on opnet-server's dedicated hibernation listener.

    Each method is named as its RPC and delegates at once to the Manager's
    `async_` implementation. Only Flow Server's pods may reach the listener
    (substrate design §5.3), so the main listener does not serve these.
    """

    def __init__(self, *, manager_service: OpNetManagerService) -> None:
        self._manager_service = manager_service

    async def _recvRequest(
        self,
        stream: Stream[object, object],
        rpc_name: str,
    ) -> object:
        request = await stream.recv_message()
        if request is None:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{rpc_name} request missing payload.")
        return request

    @_rpcExceptionTrap("PrepareForHibernation")
    async def PrepareForHibernation(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetPrepareForHibernationRequest,
            opnet_controller_pb2.OpNetPrepareForHibernationResponse,
        ],
    ) -> None:
        request = await self._recvRequest(stream, "PrepareForHibernation")
        response = await self._manager_service.async_prepareForHibernation(request)
        await stream.send_message(response)

    @_rpcExceptionTrap("ResumeAfterHibernation")
    async def ResumeAfterHibernation(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetResumeAfterHibernationRequest,
            opnet_controller_pb2.OpNetResumeReceipt,
        ],
    ) -> None:
        request = await self._recvRequest(stream, "ResumeAfterHibernation")
        response = await self._manager_service.async_resumeAfterHibernation(request)
        await stream.send_message(response)

    @_rpcExceptionTrap("CheckpointOpNet")
    async def CheckpointOpNet(
        self,
        stream: Stream[
            opnet_controller_pb2.OpNetCheckpointOpNetRequest,
            opnet_controller_pb2.OpNetCheckpointOpNetResponse,
        ],
    ) -> None:
        request = await self._recvRequest(stream, "CheckpointOpNet")
        response = await self._manager_service.async_checkpointOpNet(request)
        await stream.send_message(response)


def add_OpNetControllerService_to_server(
    service: OpNetControllerService,
    server,
) -> None:
    """Attach the OpNet controller servicer to a grpclib server instance."""
    if hasattr(server, "add_service"):
        server.add_service(service)
    elif hasattr(server, "services"):
        server.services.append(service)
    else:  # pragma: no cover - defensive: unexpected server type
        raise TypeError("Server does not support grpclib service registration.")
