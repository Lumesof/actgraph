import unittest

from google.protobuf import struct_pb2

from lumecode.actgraph.runtime.v1.config_query_server import config_query_server_pb2


class ConfigQueryServerProtoTests(unittest.TestCase):
    def test_messagesConstructWithMetadataFields(self) -> None:
        metadata = config_query_server_pb2.ConfigKeyMetadata(
            key="cluster.id",
            description="Stable cluster identifier.",
            owner_component="cluster-manager",
            value_type="string",
            visibility="public",
            deprecated=False,
            deprecation_message="",
        )
        entry = config_query_server_pb2.ConfigEntry(
            key="cluster.id",
            value=struct_pb2.Value(string_value="cluster-123"),
            metadata=metadata,
        )
        response = config_query_server_pb2.GetConfigResponse(entry=entry)

        self.assertEqual(response.entry.key, "cluster.id")
        self.assertEqual(response.entry.metadata.owner_component, "cluster-manager")
        self.assertEqual(response.entry.metadata.value_type, "string")
        self.assertEqual(response.entry.value.string_value, "cluster-123")

    def test_nestedValueRoundTripsThroughSerialization(self) -> None:
        nestedValue = struct_pb2.Value()
        nestedValue.struct_value.fields["cluster"].struct_value.fields["id"].string_value = "cluster-1"
        replicaList = nestedValue.struct_value.fields["replicas"].list_value
        replica = replicaList.values.add()
        replica.struct_value.fields["replica_id"].string_value = "replica-0"
        replica.struct_value.fields["shard_index"].number_value = 0.0

        response = config_query_server_pb2.BatchGetConfigResponse(
            results=[
                config_query_server_pb2.BatchConfigResult(
                    key="rpc_bridge.grpc_replicas",
                    found=True,
                    entry=config_query_server_pb2.ConfigEntry(
                        key="rpc_bridge.grpc_replicas",
                        value=nestedValue,
                        metadata=config_query_server_pb2.ConfigKeyMetadata(
                            key="rpc_bridge.grpc_replicas",
                            description="Bridge replica endpoints.",
                            owner_component="rpc-bridge",
                            value_type="list",
                            visibility="public",
                        ),
                    ),
                )
            ]
        )

        encoded = response.SerializeToString()
        decoded = config_query_server_pb2.BatchGetConfigResponse()
        decoded.ParseFromString(encoded)

        self.assertEqual(decoded.results[0].key, "rpc_bridge.grpc_replicas")
        self.assertTrue(decoded.results[0].found)
        self.assertEqual(
            decoded.results[0].entry.value.struct_value.fields["cluster"].struct_value.fields["id"].string_value,
            "cluster-1",
        )
        self.assertEqual(
            decoded.results[0].entry.value.struct_value.fields["replicas"].list_value.values[0].struct_value.fields["replica_id"].string_value,
            "replica-0",
        )


if __name__ == "__main__":
    unittest.main()
