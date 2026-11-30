import logging
import os
import unittest
from types import MappingProxyType

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.config_query_server.snapshot import ConfigListValue
from lumecode.actgraph.runtime.v1.config_query_server.snapshot_builder import (
    buildSnapshotFromManifestBundle,
    buildSnapshotFromRegistry,
)
from lumecode.actgraph.runtime.v1.config_query_server.export_registry import parseExportRegistry
from lumecode.actgraph.runtime.v1.config_query_server.manifest_bundle_loader import loadManifestBundle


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


class ConfigQueryServerSnapshotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )

    def test_validRegistryProducesExpectedV1Keys(self) -> None:
        snapshot = buildSnapshotFromManifestBundle(_fixturePath("valid_manifest_bundle.yaml"))

        self.assertEqual(
            snapshot.orderedKeys,
            (
                "cluster.config_service.url",
                "cluster.id",
                "executor.type",
                "opnet.operator_target",
                "otel.operator_log_level",
                "rpc_bridge.grpc_replicas",
            ),
        )
        self.assertEqual(snapshot.getRecord("cluster.id").value, "11111111-1111-1111-1111-111111111111")
        self.assertEqual(snapshot.getRecord("executor.type").value, "kubernetes")
        self.assertEqual(
            snapshot.getRecord("opnet.operator_target").value,
            "tcp://opnet.example.internal:30052",
        )
        self.assertEqual(snapshot.getRecord("otel.operator_log_level").value, "INFO")

    def test_bridgeReplicaExportBuildsStructuredListValue(self) -> None:
        snapshot = buildSnapshotFromManifestBundle(_fixturePath("valid_manifest_bundle.yaml"))

        bridgeValue = snapshot.getRecord("rpc_bridge.grpc_replicas").value
        self.assertIsInstance(bridgeValue, ConfigListValue)
        self.assertEqual(len(bridgeValue.items), 2)

    def test_missingRequiredKeyFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "Missing required exported keys"):
            buildSnapshotFromManifestBundle(_fixturePath("missing_required_key_manifest_bundle.yaml"))

    def test_duplicateExportKeyFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "Conflicting metadata for exported key"):
            buildSnapshotFromManifestBundle(_fixturePath("duplicate_export_key_manifest_bundle.yaml"))

    def test_duplicateReplicaIdFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "Duplicate replica_id"):
            buildSnapshotFromManifestBundle(_fixturePath("duplicate_replica_id_manifest_bundle.yaml"))

    def test_nonIntegerShardIndexFails(self) -> None:
        # Renamed from `test_malformedBridgeEndpointFails`, along with its
        # fixture: both said "endpoint" while the assertion has always been
        # about `shard_index`. The mislabel survived because neither ever ran.
        with self.assertRaisesRegex(ValueError, "shard_index must be an integer"):
            buildSnapshotFromManifestBundle(_fixturePath("non_integer_shard_index_manifest_bundle.yaml"))

    def test_unparseableBridgeEndpointAddressFails(self) -> None:
        # The name the test above used to carry, now attached to the assertion
        # it describes. A bridge client would dial `endpoint_address`, so it is
        # validated like every other target-valued key in the module rather than
        # merely checked non-empty. Nothing produces this key yet -- see
        # `_validateBridgeReplicas` on why that is deliberate hardening.
        with self.assertRaisesRegex(
            ValueError, r"rpc_bridge\.grpc_replicas\[0\]\.endpoint_address must be a valid parseTarget string"
        ):
            buildSnapshotFromManifestBundle(
                _fixturePath("malformed_bridge_endpoint_manifest_bundle.yaml")
            )

    def test_invalidClusterIdFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "valid UUID"):
            buildSnapshotFromManifestBundle(_fixturePath("invalid_cluster_id_manifest_bundle.yaml"))

    def test_blankConfigServiceUrlFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "non-empty string"):
            buildSnapshotFromManifestBundle(_fixturePath("blank_config_service_url_manifest_bundle.yaml"))

    def test_blankOperatorLogLevelFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "otel.operator_log_level must be a non-empty string"):
            buildSnapshotFromManifestBundle(_fixturePath("blank_operator_log_level_manifest_bundle.yaml"))

    def test_invalidOperatorLogLevelFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "otel.operator_log_level must be one of:"):
            buildSnapshotFromManifestBundle(_fixturePath("invalid_operator_log_level_manifest_bundle.yaml"))

    def test_invalidExecutorTypeFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "executor.type must be one of:"):
            buildSnapshotFromManifestBundle(_fixturePath("invalid_executor_type_manifest_bundle.yaml"))

    def test_localExecutorTypeFails(self) -> None:
        # `local` was a real executor.type value until the local executor was
        # removed from the cluster vocabulary. A bundle that still carries it
        # has to be refused here rather than served to every operator launch,
        # and the message has to name what is allowed instead.
        with self.assertRaisesRegex(
            ValueError, r"executor\.type must be one of: kubernetes\."
        ):
            buildSnapshotFromManifestBundle(_fixturePath("local_executor_type_manifest_bundle.yaml"))

    def test_blankOpnetOperatorTargetFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "opnet.operator_target must be a non-empty string"):
            buildSnapshotFromManifestBundle(_fixturePath("blank_opnet_operator_target_manifest_bundle.yaml"))

    def test_invalidOpnetOperatorTargetFails(self) -> None:
        with self.assertRaisesRegex(ValueError, "opnet.operator_target must be a valid parseTarget string"):
            buildSnapshotFromManifestBundle(_fixturePath("invalid_opnet_operator_target_manifest_bundle.yaml"))

    def test_snapshotRemainsImmutableAfterConstruction(self) -> None:
        snapshot = buildSnapshotFromManifestBundle(_fixturePath("valid_manifest_bundle.yaml"))

        self.assertIsInstance(snapshot.entryByKey, MappingProxyType)
        with self.assertRaises(TypeError):
            snapshot.entryByKey["another.key"] = snapshot.getRecord("cluster.id")

    def test_buildSnapshotFromRegistryUsesParsedRegistry(self) -> None:
        registry = parseExportRegistry(loadManifestBundle(_fixturePath("valid_manifest_bundle.yaml")))

        snapshot = buildSnapshotFromRegistry(registry)

        self.assertEqual(snapshot.getRecord("cluster.config_service.url").value, "tcp://config-service.example:30074")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
