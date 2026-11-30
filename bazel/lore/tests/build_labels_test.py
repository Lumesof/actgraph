from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Sequence

from python.runfiles import Runfiles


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


class BuildLabelsTests(unittest.TestCase):
    def _toolPath(self) -> str:
        runfiles = _createRunfiles()
        return _resolveRunfilePath(
            runfiles=runfiles,
            candidateRunfilesPaths=(
                "_main/bazel/lore/build_labels",
                "bazel/lore/build_labels",
            ),
        )

    def _runTool(self, *, portsJson: Path, output: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                self._toolPath(),
                "--ports-json",
                str(portsJson),
                "--output",
                str(output),
                "--publisher",
                "lumesof",
                "--slug",
                "fixture-operator",
                "--description",
                "Fixture operator",
                "--version",
                "1.2.3",
                "--category",
                "testing",
                "--visibility",
                "private",
                "--lumeflow-min-version",
                "",
                "--changelog",
                "",
            ],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_writesExpectedLabels(self):
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "ingress": [
                            {
                                "name": "chunk",
                                "serialization_format": "PROTO",
                                "type_url": "type.googleapis.com/pkg.ChunkRequest",
                            },
                        ],
                        "egress": [
                            {
                                "name": "store",
                                "serialization_format": "PROTO",
                                "type_url": "type.googleapis.com/pkg.StoreRequest",
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            output = tempPath / "labels.txt"

            result = self._runTool(portsJson=portsJson, output=output)

            self.assertEqual(result.returncode, 0, msg=result.stderr)
            self.assertEqual(
                output.read_text(encoding="utf-8"),
                "\n".join([
                    "lore.category=testing",
                    "lore.changelog=",
                    "lore.description=Fixture operator",
                    "lore.lumeflow.min_version=",
                    "lore.ports.call=[]",
                    "lore.ports.egress=store:PROTO:type.googleapis.com/pkg.StoreRequest",
                    "lore.ports.gather=[]",
                    "lore.ports.ingress=chunk:PROTO:type.googleapis.com/pkg.ChunkRequest",
                    "lore.ports.kv=[]",
                    "lore.ports.scatter=[]",
                    "lore.ports.scatter_gather_bindings=[]",
                    "lore.ports.service=[]",
                    "lore.publisher=lumesof",
                    "lore.slug=fixture-operator",
                    "lore.version=1.2.3",
                    "lore.visibility=private",
                    "",
                ]),
            )

    def test_writesScatterGatherLabelsForSchemaV2(self):
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(
                json.dumps(
                    {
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
                                    {
                                        "name": "right",
                                        "serialization_format": "PROTO",
                                        "type_url": "type.googleapis.com/pkg.Right",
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
                                    {
                                        "name": "right",
                                        "serialization_format": "PROTO",
                                        "type_url": "type.googleapis.com/pkg.Right",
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
                ),
                encoding="utf-8",
            )
            output = tempPath / "labels.txt"

            result = self._runTool(portsJson=portsJson, output=output)

            self.assertEqual(result.returncode, 0, msg=result.stderr)
            self.assertEqual(
                output.read_text(encoding="utf-8"),
                "\n".join([
                    "lore.category=testing",
                    "lore.changelog=",
                    "lore.description=Fixture operator",
                    "lore.lumeflow.min_version=",
                    "lore.ports.call=[]",
                    "lore.ports.egress=",
                    "lore.ports.gather=[{\"ingress\":[{\"name\":\"left\",\"serialization_format\":\"PROTO\",\"type_url\":\"type.googleapis.com/pkg.Left\"},{\"name\":\"right\",\"serialization_format\":\"PROTO\",\"type_url\":\"type.googleapis.com/pkg.Right\"}],\"name\":\"fanin\"}]",
                    "lore.ports.ingress=",
                    "lore.ports.kv=[]",
                    "lore.ports.scatter=[{\"egress\":[{\"name\":\"left\",\"serialization_format\":\"PROTO\",\"type_url\":\"type.googleapis.com/pkg.Left\"},{\"name\":\"right\",\"serialization_format\":\"PROTO\",\"type_url\":\"type.googleapis.com/pkg.Right\"}],\"name\":\"fanout\"}]",
                    "lore.ports.scatter_gather_bindings=[{\"gather_port\":\"fanin\",\"scatter_port\":\"fanout\"}]",
                    "lore.ports.service=[]",
                    "lore.publisher=lumesof",
                    "lore.slug=fixture-operator",
                    "lore.version=1.2.3",
                    "lore.visibility=private",
                    "",
                ]),
            )

    def test_writesCallAndServiceLabels(self):
        request = {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupRequest"}
        response = {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupResponse"}
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(
                json.dumps(
                    {
                        "schema_version": 2,
                        "ingress": [],
                        "egress": [],
                        "call": [
                            {
                                "name": "lookup",
                                "request": request,
                                "response": response,
                                "description": "Looks a customer up.",
                            },
                        ],
                        "service": [
                            {"name": "serve_b", "request": request, "response": response},
                            {"name": "serve_a", "request": request, "response": response},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            output = tempPath / "labels.txt"

            result = self._runTool(portsJson=portsJson, output=output)

            self.assertEqual(result.returncode, 0, msg=result.stderr)
            labels = dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())
            self.assertEqual(
                labels["lore.ports.call"],
                '[{"description":"Looks a customer up.","name":"lookup",'
                '"request":{"serialization_format":"PROTO","type_url":"type.googleapis.com/pkg.LookupRequest"},'
                '"response":{"serialization_format":"PROTO","type_url":"type.googleapis.com/pkg.LookupResponse"}}]',
            )
            # An entry without a description stays without one.
            self.assertNotIn("description", json.loads(labels["lore.ports.service"])[0])
            self.assertEqual(
                [entry["name"] for entry in json.loads(labels["lore.ports.service"])],
                ["serve_a", "serve_b"],
            )

    def test_writesTheKvLabelSorted(self):
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(
                json.dumps({"schema_version": 2, "ingress": [], "egress": [], "kv": ["threads", "checkpoints"]}),
                encoding="utf-8",
            )
            output = tempPath / "labels.txt"

            result = self._runTool(portsJson=portsJson, output=output)

            self.assertEqual(result.returncode, 0, msg=result.stderr)
            labels = dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())
            self.assertEqual(labels["lore.ports.kv"], '["checkpoints","threads"]')

    def test_badKvStoreNameExitsNonZero(self):
        for kv, expected in ((["a/b"], "must be 1 to 128 characters"), (["x", "x"], "duplicate KV store 'x'")):
            with self.subTest(kv=kv):
                with tempfile.TemporaryDirectory() as tempDir:
                    tempPath = Path(tempDir)
                    portsJson = tempPath / "ports.json"
                    portsJson.write_text(
                        json.dumps({"schema_version": 2, "ingress": [], "egress": [], "kv": kv}),
                        encoding="utf-8",
                    )

                    result = self._runTool(portsJson=portsJson, output=tempPath / "labels.txt")

                    self.assertEqual(result.returncode, 1)
                    self.assertIn(expected, result.stderr)

    def test_nonStringDescriptionExitsNonZero(self):
        payload = {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.Q"}
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(
                json.dumps(
                    {
                        "schema_version": 2,
                        "ingress": [],
                        "egress": [],
                        "call": [{"name": "lookup", "request": payload, "response": payload, "description": 7}],
                    }
                ),
                encoding="utf-8",
            )

            result = self._runTool(portsJson=portsJson, output=tempPath / "labels.txt")

            self.assertEqual(result.returncode, 1)
            self.assertIn("description must be a string", result.stderr)

    def test_callPortWithoutResponseExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(
                json.dumps(
                    {
                        "schema_version": 2,
                        "ingress": [],
                        "egress": [],
                        "call": [
                            {
                                "name": "lookup",
                                "request": {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.Q"},
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            output = tempPath / "labels.txt"

            result = self._runTool(portsJson=portsJson, output=output)

            self.assertEqual(result.returncode, 1)
            self.assertIn("must be an object with keys", result.stderr)

    def test_invalidPortsPayloadExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(json.dumps({"ingress": "bad"}), encoding="utf-8")
            output = tempPath / "labels.txt"

            result = self._runTool(portsJson=portsJson, output=output)

            self.assertEqual(result.returncode, 1)
            self.assertIn("must be a list", result.stderr)

    def test_invalidScatterPayloadExitsNonZero(self):
        with tempfile.TemporaryDirectory() as tempDir:
            tempPath = Path(tempDir)
            portsJson = tempPath / "ports.json"
            portsJson.write_text(
                json.dumps(
                    {
                        "schema_version": 2,
                        "ingress": [],
                        "egress": [],
                        "scatter": [
                            {
                                "name": "fanout",
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            output = tempPath / "labels.txt"

            result = self._runTool(portsJson=portsJson, output=output)

            self.assertEqual(result.returncode, 1)
            self.assertIn("must use keys", result.stderr)


if __name__ == "__main__":
    unittest.main()
