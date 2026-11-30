import logging
import os
import unittest

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.config_query_server.export_registry import (
    REGISTRY_CONFIG_MAP_NAME,
    parseExportRegistry,
)
from lumecode.actgraph.runtime.v1.config_query_server.manifest_bundle_loader import (
    ManifestBundleError,
    loadManifestBundle,
)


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


class ConfigQueryServerManifestParserTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )

    def test_validMultiDocumentYamlParsesSuccessfully(self) -> None:
        documents = loadManifestBundle(_fixturePath("valid_manifest_bundle.yaml"))

        self.assertEqual(len(documents), 2)
        self.assertEqual(documents[0]["kind"], "Namespace")
        registry = parseExportRegistry(documents)
        self.assertEqual(len(registry.entries), 6)

    def test_malformedYamlFailsWithClearError(self) -> None:
        with self.assertRaises(ManifestBundleError) as raised:
            loadManifestBundle(_fixturePath("malformed_manifest_bundle.yaml"))

        self.assertIn("Failed to parse manifest bundle YAML", str(raised.exception))

    def test_missingRegistryObjectFails(self) -> None:
        documents = loadManifestBundle(_fixturePath("missing_registry_manifest_bundle.yaml"))

        with self.assertRaisesRegex(ValueError, f"missing ConfigMap/{REGISTRY_CONFIG_MAP_NAME}"):
            parseExportRegistry(documents)

    def test_duplicateRegistryObjectsFail(self) -> None:
        documents = loadManifestBundle(_fixturePath("duplicate_registry_manifest_bundle.yaml"))

        with self.assertRaisesRegex(ValueError, f"multiple ConfigMap/{REGISTRY_CONFIG_MAP_NAME}"):
            parseExportRegistry(documents)

    def test_nonYamlRegistryPayloadFails(self) -> None:
        documents = loadManifestBundle(_fixturePath("json_registry_payload_manifest_bundle.yaml"))

        with self.assertRaisesRegex(ValueError, "Registry payload must be YAML"):
            parseExportRegistry(documents)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
