"""gRPC surface area for read-only cluster config queries."""

from __future__ import annotations

from lumecode.base.python.logging import lumesof_logging
from grpclib import GRPCError
from grpclib.const import Status
from grpclib.server import Stream

from lumecode.actgraph.runtime.v1.config_query_server import config_query_server_grpc, config_query_server_pb2
from lumecode.actgraph.runtime.v1.config_query_server.snapshot import (
    ConfigKeyMetadata,
    ConfigKeyRecord,
    ConfigSnapshot,
    configValueToProto,
)

structuredLogger = lumesof_logging.getLogger(__name__)


class ClusterConfigService(config_query_server_grpc.ClusterConfigServiceBase):
    """Async grpclib servicer for exported cluster config lookups."""

    def __init__(self, *, snapshot: ConfigSnapshot) -> None:
        self._snapshot = snapshot

    async def GetConfig(
        self,
        stream: Stream[
            config_query_server_pb2.GetConfigRequest,
            config_query_server_pb2.GetConfigResponse,
        ],
    ) -> None:
        await self.async_getConfig(stream)

    async def async_getConfig(
        self,
        stream: Stream[
            config_query_server_pb2.GetConfigRequest,
            config_query_server_pb2.GetConfigResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "GetConfig")
        with lumesof_logging.loggingContext(**{lumesof_logging.RPC_METHOD: "GetConfig"}):
            structuredLogger.info(
                "GetConfig request received",
                event="lumeflow.config_query_server.get_config.request",
                attrs={"config_key": request.key},
            )
            if not request.key.strip():
                raise GRPCError(Status.INVALID_ARGUMENT, "GetConfig key must be provided.")
            record = self._snapshot.getRecord(request.key)
            if record is None:
                raise GRPCError(Status.NOT_FOUND, f"Unknown config key: {request.key}")
            structuredLogger.info(
                "GetConfig request completed",
                event="lumeflow.config_query_server.get_config.completed",
                attrs={"config_key": request.key},
            )
            await self._async_sendMessage(
                stream,
                config_query_server_pb2.GetConfigResponse(
                    entry=self._buildConfigEntry(record),
                ),
            )

    async def BatchGetConfig(
        self,
        stream: Stream[
            config_query_server_pb2.BatchGetConfigRequest,
            config_query_server_pb2.BatchGetConfigResponse,
        ],
    ) -> None:
        await self.async_batchGetConfig(stream)

    async def async_batchGetConfig(
        self,
        stream: Stream[
            config_query_server_pb2.BatchGetConfigRequest,
            config_query_server_pb2.BatchGetConfigResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "BatchGetConfig")
        with lumesof_logging.loggingContext(**{lumesof_logging.RPC_METHOD: "BatchGetConfig"}):
            structuredLogger.info(
                "BatchGetConfig request received",
                event="lumeflow.config_query_server.batch_get_config.request",
                attrs={"key_count": len(request.keys)},
            )
            results: list[config_query_server_pb2.BatchConfigResult] = []
            for key in request.keys:
                record = self._snapshot.getRecord(key)
                if record is None:
                    results.append(
                        config_query_server_pb2.BatchConfigResult(
                            key=key,
                            found=False,
                        )
                    )
                    continue
                results.append(
                    config_query_server_pb2.BatchConfigResult(
                        key=key,
                        found=True,
                        entry=self._buildConfigEntry(record),
                    )
                )
            structuredLogger.info(
                "BatchGetConfig request completed",
                event="lumeflow.config_query_server.batch_get_config.completed",
                attrs={"result_count": len(results)},
            )
            await self._async_sendMessage(
                stream,
                config_query_server_pb2.BatchGetConfigResponse(results=results),
            )

    async def ListKeys(
        self,
        stream: Stream[
            config_query_server_pb2.ListKeysRequest,
            config_query_server_pb2.ListKeysResponse,
        ],
    ) -> None:
        await self.async_listKeys(stream)

    async def async_listKeys(
        self,
        stream: Stream[
            config_query_server_pb2.ListKeysRequest,
            config_query_server_pb2.ListKeysResponse,
        ],
    ) -> None:
        _ = await self._async_recvRequest(stream, "ListKeys")
        with lumesof_logging.loggingContext(**{lumesof_logging.RPC_METHOD: "ListKeys"}):
            structuredLogger.info(
                "ListKeys request received",
                event="lumeflow.config_query_server.list_keys.request",
            )
            keys = [
                self._buildMetadataProto(self._snapshot.entryByKey[key].metadata)
                for key in self._snapshot.orderedKeys
            ]
            structuredLogger.info(
                "ListKeys request completed",
                event="lumeflow.config_query_server.list_keys.completed",
                attrs={"key_count": len(keys)},
            )
            await self._async_sendMessage(
                stream,
                config_query_server_pb2.ListKeysResponse(keys=keys),
            )

    async def _async_recvRequest(
        self,
        stream: Stream[object, object],
        rpcName: str,
    ) -> object:
        recvMessage = getattr(stream, "async_recvMessage", None) or stream.recv_message
        request = await recvMessage()
        if request is None:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{rpcName} request missing payload.")
        return request

    async def _async_sendMessage(self, stream: Stream[object, object], response: object) -> None:
        sendMessage = getattr(stream, "async_sendMessage", None) or stream.send_message
        await sendMessage(response)

    def _buildConfigEntry(
        self,
        record: ConfigKeyRecord,
    ) -> config_query_server_pb2.ConfigEntry:
        return config_query_server_pb2.ConfigEntry(
            key=record.key,
            value=configValueToProto(record.value),
            metadata=self._buildMetadataProto(record.metadata),
        )

    def _buildMetadataProto(
        self,
        metadata: ConfigKeyMetadata,
    ) -> config_query_server_pb2.ConfigKeyMetadata:
        return config_query_server_pb2.ConfigKeyMetadata(
            key=metadata.key,
            description=metadata.description,
            owner_component=metadata.owner_component,
            value_type=metadata.value_type,
            visibility=metadata.visibility,
            deprecated=metadata.deprecated,
            deprecation_message=metadata.deprecation_message,
        )
