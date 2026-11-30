from __future__ import annotations

import json
import logging
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Sequence

from python.runfiles import Runfiles

LOG = logging.getLogger(__name__)


def operator_ports(_ports):  # type: ignore[no-untyped-def]
    def _decorator(cls):  # type: ignore[no-untyped-def]
        return cls

    return _decorator


class _PayloadType:
    PROTO = 1


REGULAR_PORTS = {
    "ingress": [
        {
            "name": "chunk",
            "serialization_format": _PayloadType.PROTO,
            "type_url": "pkg.ChunkRequest",
        },
    ],
    "egress": [
        {
            "name": "store",
            "serialization_format": _PayloadType.PROTO,
            "type_url": "pkg.StoreRequest",
        },
    ],
}


@operator_ports(REGULAR_PORTS)
class RegularPortsFixture:
    pass


SCATTER_GATHER_PORTS = {
    "ingress": [],
    "egress": [],
    "scatter": [
        {
            "name": "fanout",
            "egress": [
                {
                    "name": "left",
                    "serialization_format": _PayloadType.PROTO,
                    "type_url": "pkg.LeftPayload",
                },
                {
                    "name": "right",
                    "serialization_format": _PayloadType.PROTO,
                    "type_url": "pkg.RightPayload",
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
                    "serialization_format": _PayloadType.PROTO,
                    "type_url": "pkg.LeftPayload",
                },
                {
                    "name": "right",
                    "serialization_format": _PayloadType.PROTO,
                    "type_url": "pkg.RightPayload",
                },
            ],
        },
    ],
}


@operator_ports(SCATTER_GATHER_PORTS)
class ScatterGatherPortsFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
    }
)
class LeafFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [
            {
                "name": "out",
                "serialization_format": _PayloadType.PROTO,
                "type_url": "some.Type",
            },
        ],
    }
)
class SourceFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "scatter": [],
        "gather": [],
    }
)
class ExplicitEmptyScatterGatherFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "scatter": [
            {
                "name": "bad",
            },
        ],
    }
)
class InvalidScatterShapeFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "gather": [
            {
                "name": "fanin",
                "ingress": [
                    {
                        "name": "left",
                        "serialization_format": _PayloadType.PROTO,
                        "type_url": "pkg.LeftPayload",
                    },
                    {
                        "name": "left",
                        "serialization_format": _PayloadType.PROTO,
                        "type_url": "pkg.LeftPayloadDuplicate",
                    },
                ],
            },
        ],
    }
)
class InvalidGatherDuplicateSubportFixture:
    pass


class MissingOperatorPortsFixture:
    pass


LOOKUP_REQUEST = {"serialization_format": _PayloadType.PROTO, "type_url": "pkg.LookupRequest"}
LOOKUP_RESPONSE = {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupResponse"}
LOOKUP_DESCRIPTION = "Looks a customer up by id."


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "call": [
            {
                "name": "lookup",
                "request": LOOKUP_REQUEST,
                "response": LOOKUP_RESPONSE,
                "description": LOOKUP_DESCRIPTION,
            },
            {"name": "plain", "request": LOOKUP_REQUEST, "response": LOOKUP_RESPONSE},
        ],
        "service": [
            {"name": "serve_lookup", "request": LOOKUP_REQUEST, "response": LOOKUP_RESPONSE},
        ],
    }
)
class CallServicePortsFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "call": [
            {"name": "lookup", "request": LOOKUP_REQUEST},
        ],
    }
)
class CallPortMissingResponseFixture:
    pass


@operator_ports(
    {
        "ingress": [
            {"name": "lookup", "serialization_format": _PayloadType.PROTO, "type_url": "pkg.LookupRequest"},
        ],
        "egress": [],
        "call": [
            {"name": "lookup", "request": LOOKUP_REQUEST, "response": LOOKUP_RESPONSE},
        ],
    }
)
class CallPortNameReusedFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "call": [
            {"name": "lookup", "request": LOOKUP_REQUEST, "response": LOOKUP_RESPONSE, "description": 42},
        ],
    }
)
class CallPortNonStringDescriptionFixture:
    pass


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "service": [
            {"name": "serve", "request": LOOKUP_REQUEST, "response": LOOKUP_RESPONSE, "description": "x"},
        ],
    }
)
class ServicePortWithDescriptionFixture:
    pass


THREADS_KV_STORE = "threads"


@operator_ports({"ingress": [], "egress": [], "kv": [THREADS_KV_STORE, "check.points-1"]})
class KvStoresFixture:
    pass


@operator_ports({"ingress": [], "egress": [], "kv": ["has space"]})
class KvStoreBadNameFixture:
    pass


@operator_ports({"ingress": [], "egress": [], "kv": ["threads", THREADS_KV_STORE]})
class KvStoreDuplicateFixture:
    pass


@operator_ports({"ingress": [], "egress": [], "kv": "threads"})
class KvStoreNotAListFixture:
    pass


def _createRunfiles():
    return Runfiles.Create()


def _resolveRunfilePath(*, runfiles, candidateRunfilesPaths: Sequence[str]) -> str:
    candidates: list[str] = []
    runfilesRoot = os.environ.get("RUNFILES_DIR") or os.environ.get("RUNFILES_ROOT", "")
    for runfilePath in candidateRunfilesPaths:
        if runfiles is not None:
            resolved = runfiles.Rlocation(runfilePath) or ""
            if resolved:
                candidates.append(resolved)
        if runfilesRoot:
            candidates.append(os.path.join(runfilesRoot, runfilePath))
        candidates.append(runfilePath)
    for candidate in candidates:
        if os.path.isfile(candidate):
            return candidate
    raise RuntimeError(f"runfile not found; checked: {', '.join(candidates)}")


class ExtractPortsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    def _extractorPath(self) -> str:
        runfiles = _createRunfiles()
        return _resolveRunfilePath(
            runfiles=runfiles,
            candidateRunfilesPaths=(
                "_main/bazel/lore/extract_ports",
                "bazel/lore/extract_ports",
            ),
        )

    def _sourcePath(self) -> str:
        return str(Path(__file__).resolve())

    def _extractorEnv(self) -> dict[str, str]:
        env = dict(os.environ)
        repoRoot = str(Path(__file__).resolve().parents[3])
        pythonPath = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = f"{repoRoot}:{pythonPath}" if pythonPath else repoRoot
        return env

    def _runExtractor(
        self,
        *,
        className: str,
        outputPath: str,
    ) -> subprocess.CompletedProcess[str]:
        command = [
            self._extractorPath(),
            "--source",
            self._sourcePath(),
            "--class",
            className,
            "--output",
            outputPath,
        ]
        LOG.info("running extractor for fixture %s", className)
        LOG.info("command: %s", " ".join(command))
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            env=self._extractorEnv(),
            check=False,
        )
        LOG.info("return code for %s: %s", className, result.returncode)
        if result.stdout:
            LOG.info("stdout for %s:\n%s", className, result.stdout.rstrip())
        if result.stderr:
            LOG.info("stderr for %s:\n%s", className, result.stderr.rstrip())
        return result

    def _resultMessage(
        self,
        *,
        className: str,
        result: subprocess.CompletedProcess[str],
    ) -> str:
        return (
            f"class={className}\n"
            f"returncode={result.returncode}\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )

    def _extractManifest(self, *, className: str) -> dict[str, object]:
        with tempfile.TemporaryDirectory() as tempDir:
            outputPath = os.path.join(tempDir, "ports.json")
            result = self._runExtractor(
                className=className,
                outputPath=outputPath,
            )
            self.assertEqual(
                result.returncode,
                0,
                msg=self._resultMessage(className=className, result=result),
            )
            with open(outputPath, encoding="utf-8") as outputFile:
                manifest = json.load(outputFile)
            LOG.info("manifest for %s:\n%s", className, json.dumps(manifest, indent=2))
            return manifest

    def test_regularPortsProduceExpectedManifest(self):
        manifest = self._extractManifest(className="RegularPortsFixture")

        self.assertEqual(
            manifest["ingress"],
            [
                {
                    "name": "chunk",
                    "serialization_format": "PROTO",
                    "type_url": "type.googleapis.com/pkg.ChunkRequest",
                },
            ],
        )
        self.assertEqual(
            manifest["egress"],
            [
                {
                    "name": "store",
                    "serialization_format": "PROTO",
                    "type_url": "type.googleapis.com/pkg.StoreRequest",
                },
            ],
        )
        self.assertEqual(manifest["schema_version"], 1)

    def test_leafOperatorProducesEmptyIngressAndEgress(self):
        manifest = self._extractManifest(className="LeafFixture")

        self.assertEqual(manifest["ingress"], [])
        self.assertEqual(manifest["egress"], [])
        self.assertEqual(manifest["schema_version"], 1)
        self.assertNotIn("scatter", manifest)
        self.assertNotIn("gather", manifest)

    def test_sourceOperatorProducesEmptyIngress(self):
        manifest = self._extractManifest(className="SourceFixture")

        self.assertEqual(manifest["ingress"], [])
        self.assertEqual(
            manifest["egress"],
            [
                {
                    "name": "out",
                    "serialization_format": "PROTO",
                    "type_url": "type.googleapis.com/some.Type",
                },
            ],
        )
        self.assertEqual(manifest["schema_version"], 1)
        self.assertNotIn("scatter", manifest)
        self.assertNotIn("gather", manifest)

    def test_scatterGatherPortsProduceSchemaVersionTwoManifest(self):
        manifest = self._extractManifest(className="ScatterGatherPortsFixture")

        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(
            manifest["scatter"],
            [
                {
                    "name": "fanout",
                    "egress": [
                        {
                            "name": "left",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.LeftPayload",
                        },
                        {
                            "name": "right",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.RightPayload",
                        },
                    ],
                },
            ],
        )
        self.assertEqual(
            manifest["gather"],
            [
                {
                    "name": "fanin",
                    "ingress": [
                        {
                            "name": "left",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.LeftPayload",
                        },
                        {
                            "name": "right",
                            "serialization_format": "PROTO",
                            "type_url": "type.googleapis.com/pkg.RightPayload",
                        },
                    ],
                },
            ],
        )

    def test_explicitEmptyScatterGatherSectionsEmitSchemaVersionTwo(self):
        manifest = self._extractManifest(className="ExplicitEmptyScatterGatherFixture")

        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(manifest["scatter"], [])
        self.assertEqual(manifest["gather"], [])

    def test_invalidScatterShapeExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            result = self._runExtractor(
                className="InvalidScatterShapeFixture",
                outputPath=os.path.join(tempDir, "ports.json"),
            )

        self.assertEqual(
            result.returncode,
            1,
            msg=self._resultMessage(className="InvalidScatterShapeFixture", result=result),
        )
        self.assertIn(
            "must use keys",
            result.stderr,
            msg=self._resultMessage(className="InvalidScatterShapeFixture", result=result),
        )

    def test_invalidGatherDuplicateSubportExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            result = self._runExtractor(
                className="InvalidGatherDuplicateSubportFixture",
                outputPath=os.path.join(tempDir, "ports.json"),
            )

        self.assertEqual(
            result.returncode,
            1,
            msg=self._resultMessage(className="InvalidGatherDuplicateSubportFixture", result=result),
        )
        self.assertIn(
            "duplicate port",
            result.stderr,
            msg=self._resultMessage(className="InvalidGatherDuplicateSubportFixture", result=result),
        )

    def test_callAndServicePortsProduceSchemaVersionTwoManifest(self):
        manifest = self._extractManifest(className="CallServicePortsFixture")

        expectedEntry = {
            "request": {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupRequest"},
            "response": {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupResponse"},
        }
        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(
            manifest["call"],
            [
                {"name": "lookup", **expectedEntry, "description": "Looks a customer up by id."},
                {"name": "plain", **expectedEntry},
            ],
        )
        self.assertEqual(manifest["service"], [{"name": "serve_lookup", **expectedEntry}])

    def test_descriptionMustBeAStringOnACallEntryOnly(self):
        cases = (
            ("CallPortNonStringDescriptionFixture", "@operator_ports.call[0].description must be a string literal"),
            ("ServicePortWithDescriptionFixture", "extra=['description']"),
        )
        for className, expected in cases:
            with self.subTest(className=className):
                with tempfile.TemporaryDirectory() as tempDir:
                    result = self._runExtractor(className=className, outputPath=os.path.join(tempDir, "ports.json"))

                message = self._resultMessage(className=className, result=result)
                self.assertEqual(result.returncode, 1, msg=message)
                self.assertIn(expected, result.stderr, msg=message)

    def test_regularPortsManifestHasNoCallSections(self):
        manifest = self._extractManifest(className="RegularPortsFixture")

        self.assertNotIn("call", manifest)
        self.assertNotIn("service", manifest)

    def test_callPortWithoutResponseExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            result = self._runExtractor(
                className="CallPortMissingResponseFixture",
                outputPath=os.path.join(tempDir, "ports.json"),
            )

        message = self._resultMessage(className="CallPortMissingResponseFixture", result=result)
        self.assertEqual(result.returncode, 1, msg=message)
        self.assertIn("missing=['response']", result.stderr, msg=message)

    def test_callPortNamedLikeAnotherPortExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            result = self._runExtractor(
                className="CallPortNameReusedFixture",
                outputPath=os.path.join(tempDir, "ports.json"),
            )

        message = self._resultMessage(className="CallPortNameReusedFixture", result=result)
        self.assertEqual(result.returncode, 1, msg=message)
        self.assertIn("never both", result.stderr, msg=message)

    def test_kvStoresProduceASortedSchemaVersionTwoSection(self):
        manifest = self._extractManifest(className="KvStoresFixture")

        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(manifest["kv"], ["check.points-1", "threads"])
        self.assertNotIn("call", manifest)

    def test_regularPortsManifestHasNoKvSection(self):
        self.assertNotIn("kv", self._extractManifest(className="RegularPortsFixture"))

    def test_badKvSectionsExitNonZero(self):
        cases = (
            ("KvStoreBadNameFixture", "@operator_ports.kv[0] must be 1 to 128 characters"),
            ("KvStoreDuplicateFixture", "duplicate KV store 'threads'"),
            ("KvStoreNotAListFixture", "@operator_ports.kv must be a list literal"),
        )
        for className, expected in cases:
            with self.subTest(className=className):
                with tempfile.TemporaryDirectory() as tempDir:
                    result = self._runExtractor(className=className, outputPath=os.path.join(tempDir, "ports.json"))

                message = self._resultMessage(className=className, result=result)
                self.assertEqual(result.returncode, 1, msg=message)
                self.assertIn(expected, result.stderr, msg=message)

    def test_missingClassExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            result = self._runExtractor(
                className="NonExistentClass",
                outputPath=os.path.join(tempDir, "ports.json"),
            )

        self.assertEqual(
            result.returncode,
            1,
            msg=self._resultMessage(className="NonExistentClass", result=result),
        )
        self.assertIn(
            "not found",
            result.stderr,
            msg=self._resultMessage(className="NonExistentClass", result=result),
        )

    def test_missingOperatorPortsExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            result = self._runExtractor(
                className="MissingOperatorPortsFixture",
                outputPath=os.path.join(tempDir, "ports.json"),
            )

        self.assertEqual(
            result.returncode,
            1,
            msg=self._resultMessage(className="MissingOperatorPortsFixture", result=result),
        )
        self.assertIn(
            "@operator_ports",
            result.stderr,
            msg=self._resultMessage(className="MissingOperatorPortsFixture", result=result),
        )


if __name__ == "__main__":
    unittest.main()
