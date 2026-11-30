from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


def _loadGeneratorModule():
    modulePath = Path(__file__).resolve().parents[1] / "generate_image_descriptor_lib.py"
    spec = importlib.util.spec_from_file_location(
        "generate_image_descriptor_lib_under_test",
        modulePath,
    )
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Failed to load module spec for {modulePath}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


generator = _loadGeneratorModule()


class GenerateImageDescriptorLibTests(unittest.TestCase):
    def test_normalizeScatterGatherEntriesSortsPortsAndSubports(self):
        portsPayload = {
            "scatter": [
                {
                    "name": "z-fanout",
                    "egress": [
                        {
                            "name": "right",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.Right",
                        },
                        {
                            "name": "left",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.Left",
                        },
                    ],
                },
                {
                    "name": "a-fanout",
                    "egress": [
                        {
                            "name": "alpha",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.Alpha",
                        },
                    ],
                },
            ],
        }

        normalized = generator._normalizeScatterGatherEntries(  # pylint: disable=protected-access
            portsPayload=portsPayload,
            key="scatter",
            subportKey="egress",
            requiredKeys=frozenset({"name", "egress"}),
        )

        self.assertEqual([entry["name"] for entry in normalized], ["a-fanout", "z-fanout"])
        self.assertEqual(
            [entry["name"] for entry in normalized[1]["egress"]],
            ["left", "right"],
        )

    def test_buildModuleSourceCarriesScatterGatherPayload(self):
        portsPayload = {
            "schema_version": 2,
            "ingress": [],
            "egress": [],
            "scatter": [
                {
                    "name": "fanout",
                    "egress": [
                        {
                            "name": "left",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.Left",
                        },
                    ],
                },
            ],
            "gather": [
                {
                    "name": "fanin",
                    "ingress": [
                        {
                            "name": "left",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.Left",
                        },
                    ],
                },
            ],
            "scatter_gather_bindings": [
                {
                    "scatter_port": "fanout",
                    "gather_port": "fanin",
                },
            ],
        }

        source = generator._buildModuleSource(  # pylint: disable=protected-access
            imageRepository="repo/image",
            digest="sha256:abc123",
            portsPayload=portsPayload,
        )

        self.assertIn("_SCATTER_PORT_ENTRIES", source)
        self.assertIn("_GATHER_PORT_ENTRIES", source)
        self.assertIn("_SCATTER_GATHER_BINDINGS", source)
        self.assertIn("scatterPorts=tuple(entry for entry in _SCATTER_PORT_ENTRIES)", source)
        self.assertIn("gatherPorts=tuple(entry for entry in _GATHER_PORT_ENTRIES)", source)
        self.assertIn("scatterGatherBindings=tuple(entry for entry in _SCATTER_GATHER_BINDINGS)", source)
        self.assertIn("\"scatter_port\": \"fanout\"", source)

    def test_generatedModuleBuildsDescriptorWithCallAndServicePorts(self):
        request = {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupRequest"}
        response = {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupResponse"}
        portsPayload = {
            "schema_version": 2,
            "ingress": [],
            "egress": [],
            "call": [
                {"name": "lookup", "request": request, "response": response, "description": "Looks it up."},
                {"name": "plain", "request": request, "response": response},
            ],
            "service": [
                {"name": "serve_z", "request": request, "response": response},
                {"name": "serve_a", "request": request, "response": response},
            ],
        }

        source = generator._buildModuleSource(  # pylint: disable=protected-access
            imageRepository="repo/image",
            digest="sha256:abc123",
            portsPayload=portsPayload,
        )
        # The generated module imports the public SDK name; run it against the
        # class that name exports.
        publicImport = "from lumesof.actgraph import OperatorImageDescriptor, OperatorPortDescriptor\n"
        self.assertIn(publicImport, source)
        namespace: dict[str, object] = {}
        exec(  # pylint: disable=exec-used
            source.replace(
                publicImport,
                "from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import "
                "OperatorImageDescriptor, OperatorPortDescriptor\n",
            ),
            namespace,
        )
        descriptor = namespace["_IMAGE_DESCRIPTOR"]

        self.assertEqual(
            descriptor.callPorts,
            (
                {"name": "lookup", "request": request, "response": response, "description": "Looks it up."},
                {"name": "plain", "request": request, "response": response},
            ),
        )
        self.assertEqual([port["name"] for port in descriptor.servicePorts], ["serve_a", "serve_z"])

    def test_generatedModuleBuildsDescriptorWithKvStores(self):
        source = generator._buildModuleSource(  # pylint: disable=protected-access
            imageRepository="repo/image",
            digest="sha256:abc123",
            portsPayload={"schema_version": 2, "ingress": [], "egress": [], "kv": ["threads", "checkpoints"]},
        )
        publicImport = "from lumesof.actgraph import OperatorImageDescriptor, OperatorPortDescriptor\n"
        namespace: dict[str, object] = {}
        exec(  # pylint: disable=exec-used
            source.replace(
                publicImport,
                "from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import "
                "OperatorImageDescriptor, OperatorPortDescriptor\n",
            ),
            namespace,
        )

        self.assertEqual(namespace["_IMAGE_DESCRIPTOR"].kvStores, ("checkpoints", "threads"))

    def test_badKvStoreNameIsRejected(self):
        with self.assertRaisesRegex(ValueError, "must be 1 to 128 characters"):
            generator._buildModuleSource(  # pylint: disable=protected-access
                imageRepository="repo/image",
                digest="sha256:abc123",
                portsPayload={"schema_version": 2, "ingress": [], "egress": [], "kv": ["a b"]},
            )

    def test_nonStringDescriptionIsRejected(self):
        payload = {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.Q"}
        portsPayload = {
            "schema_version": 2,
            "ingress": [],
            "egress": [],
            "call": [{"name": "lookup", "request": payload, "response": payload, "description": ["no"]}],
        }

        with self.assertRaisesRegex(ValueError, "description must be a string"):
            generator._buildModuleSource(  # pylint: disable=protected-access
                imageRepository="repo/image",
                digest="sha256:abc123",
                portsPayload=portsPayload,
            )

    def test_callPortWithoutResponseIsRejected(self):
        portsPayload = {
            "schema_version": 2,
            "ingress": [],
            "egress": [],
            "call": [
                {"name": "lookup", "request": {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.Q"}},
            ],
        }

        with self.assertRaisesRegex(ValueError, "must be an object with keys"):
            generator._buildModuleSource(  # pylint: disable=protected-access
                imageRepository="repo/image",
                digest="sha256:abc123",
                portsPayload=portsPayload,
            )

    def test_loadPortsRejectsUnsupportedSchemaVersion(self):
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir) / "ports.json"
            tempPath.write_text(
                json.dumps(
                    {
                        "schema_version": 99,
                        "ingress": [],
                        "egress": [],
                    }
                ),
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "unsupported ports manifest schema_version"):
                generator._loadPorts(portsJsonPath=tempPath)  # pylint: disable=protected-access


if __name__ == "__main__":
    unittest.main()
