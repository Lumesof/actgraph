"""Tests for the fixed operator image settings and the code layer
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 2)."""

from __future__ import annotations

import gzip
import importlib
import io
import json
import logging
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import BaseImage, buildImage
from lumecode.actgraph.runtime.v1.image_build.operator_image_spec import (
    RUNNER_MODULE,
    USER,
    WORKDIR,
    buildCodeLayer,
    operatorEntrypoint,
    operatorEnv,
)
from lumecode.actgraph.runtime.v1.image_build.source_capture import captureOperatorSource

logging.basicConfig(level=logging.INFO)

_OPERATOR_SOURCE = """\
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports


@operator_ports({"ingress": [], "egress": []})
class SpecOperator(Operator):
    pass
"""


def _forgetModules(packageName: str) -> None:
    for name in [name for name in sys.modules if name == packageName or name.startswith(f"{packageName}.")]:
        del sys.modules[name]


class OperatorImageSpecTest(unittest.TestCase):
    def test_entrypointRunsTheClassThroughTheRunner(self) -> None:
        self.assertEqual(RUNNER_MODULE, "lumecode.actgraph.runtime.v1.image_build.operator_runner")
        self.assertEqual(
            operatorEntrypoint("specpkg.op", "SpecOperator"),
            [
                "/usr/bin/tini",
                "--",
                "python3",
                "-m",
                "lumecode.actgraph.runtime.v1.image_build.operator_runner",
                "specpkg.op:SpecOperator",
            ],
        )

    def test_envPutsSourceBeforeSitePackages(self) -> None:
        self.assertEqual(operatorEnv(), {"PYTHONPATH": "/app/src:/app/site-packages"})

    def test_codeLayerHoldsTheCapturedPackageUnderAppSrc(self) -> None:
        with tempfile.TemporaryDirectory() as tempDir:
            package = Path(tempDir) / "specpkg"
            (package / "data").mkdir(parents=True)
            (package / "__init__.py").write_text("")
            (package / "op.py").write_text(_OPERATOR_SOURCE)
            (package / "data" / "table.csv").write_text("a,b\n")
            sys.path.insert(0, tempDir)
            self.addCleanup(sys.path.remove, tempDir)
            self.addCleanup(_forgetModules, "specpkg")
            operatorClass = importlib.import_module("specpkg.op").SpecOperator
            captured = captureOperatorSource(operatorClass)

        layer = buildCodeLayer(captured)

        with tarfile.open(fileobj=io.BytesIO(gzip.decompress(layer.blob)), mode="r:") as tar:
            names = [member.name for member in tar.getmembers()]
        self.assertEqual(
            names,
            [
                "app",
                "app/src",
                "app/src/specpkg",
                "app/src/specpkg/__init__.py",
                "app/src/specpkg/data",
                "app/src/specpkg/data/table.csv",
                "app/src/specpkg/op.py",
            ],
        )

        base = BaseImage(
            manifest={"layers": []},
            config={"architecture": "amd64", "os": "linux", "config": {}, "rootfs": {"type": "layers", "diff_ids": []}},
        )
        image = buildImage(
            base,
            [layer],
            entrypoint=operatorEntrypoint(captured.moduleName, captured.className),
            env=operatorEnv(),
            user=USER,
            workingDir=WORKDIR,
            labels={},
        )
        run = json.loads(image.configBytes)["config"]
        self.assertEqual(run["Entrypoint"][-1], "specpkg.op:SpecOperator")
        self.assertEqual(run["Env"], ["PYTHONPATH=/app/src:/app/site-packages"])
        self.assertEqual((run["User"], run["WorkingDir"]), ("appuser", "/home/appuser"))


if __name__ == "__main__":
    unittest.main()
