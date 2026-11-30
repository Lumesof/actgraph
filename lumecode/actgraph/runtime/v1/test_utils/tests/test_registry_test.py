"""`runTestRegistryContainer` labels the registry with the CI slot.

A stub `docker` on `PATH` records the argv the real `subprocess` call hands it,
so the assertion is on what the CLI would actually receive. No daemon.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import stat
import tempfile
import unittest

from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import (
    CI_SLOT_LABEL,
    CI_SLOT_OVERRIDE_ENV,
)
from lumecode.actgraph.runtime.v1.test_utils.test_registry import runTestRegistryContainer

_SLOT = "dev-ci-5-s3"
_STUB_DOCKER = """#!/usr/bin/env python3
import json, os, sys
with open(os.environ["STUB_ARGV_FILE"], "w") as out:
    json.dump(sys.argv[1:], out)
print("registry0123")
"""


class RunTestRegistryContainerTests(unittest.TestCase):
    def setUp(self) -> None:
        stubDir = tempfile.mkdtemp(prefix="stub-docker-")
        self.addCleanup(shutil.rmtree, stubDir, True)
        stubPath = os.path.join(stubDir, "docker")
        with open(stubPath, "w") as stub:
            stub.write(_STUB_DOCKER)
        os.chmod(stubPath, os.stat(stubPath).st_mode | stat.S_IXUSR)
        self.argvFile = os.path.join(stubDir, "argv.json")

        names = ("PATH", "TEST_TMPDIR", CI_SLOT_OVERRIDE_ENV, "STUB_ARGV_FILE")
        saved = {name: os.environ.get(name) for name in names}

        def restore() -> None:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value

        self.addCleanup(restore)
        # "/" names no slot; in CI this test's own working directory sits under
        # the slot's output base, which the cwd fallback would otherwise find.
        savedCwd = os.getcwd()
        self.addCleanup(os.chdir, savedCwd)
        os.chdir("/")
        os.environ["PATH"] = f"{stubDir}:{os.environ.get('PATH', '')}"
        os.environ["STUB_ARGV_FILE"] = self.argvFile
        os.environ.pop(CI_SLOT_OVERRIDE_ENV, None)

    def _recordedArgv(self) -> list[str]:
        with open(self.argvFile) as recorded:
            return json.load(recorded)

    def test_aRegistryStartedInACiSlotCarriesTheSlotLabel(self) -> None:
        os.environ["TEST_TMPDIR"] = f"/home/ci/.cache/bazel/output-bases/{_SLOT}/execroot/_main/_tmp/t"
        containerId = runTestRegistryContainer(labels=["owner=test"], name="reg")
        self.assertEqual(containerId, "registry0123")
        argv = self._recordedArgv()
        self.assertEqual(argv[0], "run")
        labels = [argv[i + 1] for i, arg in enumerate(argv) if arg == "--label"]
        self.assertEqual(labels, ["owner=test", f"{CI_SLOT_LABEL}={_SLOT}"])

    def test_aRegistryStartedOutsideCiCarriesOnlyItsOwnLabels(self) -> None:
        os.environ["TEST_TMPDIR"] = "/home/dev/.cache/bazel/_bazel_dev/abc/execroot/_main/_tmp/t"
        runTestRegistryContainer(labels=["owner=test"])
        argv = self._recordedArgv()
        labels = [argv[i + 1] for i, arg in enumerate(argv) if arg == "--label"]
        self.assertEqual(labels, ["owner=test"])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
