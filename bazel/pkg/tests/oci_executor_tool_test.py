"""The generated OCI runner labels its container with the CI slot.

Runs the real `oci_executor_tool` to generate the runner, then runs the runner
with a stub `DOCKER_BIN` that records its argv. The slot the bash derives must
equal what `ci_slot_label.ciSlotLabelArgs()` derives under the same
environment, since the runner restates that rule in bash. No daemon.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import stat
import subprocess
import tempfile
import unittest

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.executor.local import ci_slot_label

_TOOL_RELPATH = "_main/bazel/pkg/oci_executor_tool"
_DIGEST = "sha256:" + "ab" * 32
_STUB_DOCKER = """#!/usr/bin/env python3
import json, os, sys
with open(os.environ["STUB_ARGV_FILE"], "w") as out:
    json.dump(sys.argv[1:], out)
"""
_CI_TMPDIR = "/home/ci/.cache/bazel/output-bases/dev-ci-2-s4/execroot/_main/_tmp/abc/t"
_DEV_TMPDIR = "/home/dev/.cache/bazel/_bazel_dev/abc/execroot/_main/_tmp/abc/t"


def _resolveTool() -> str:
    runfiles = Runfiles.Create()
    if runfiles is not None:
        resolved = runfiles.Rlocation(_TOOL_RELPATH)
        if resolved and os.path.exists(resolved):
            return resolved
    raise RuntimeError(f"could not resolve {_TOOL_RELPATH} from runfiles")


class OciExecutorToolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.workDir = tempfile.mkdtemp(prefix="oci-executor-tool-")
        digestFile = os.path.join(cls.workDir, "digest")
        with open(digestFile, "w") as out:
            out.write(_DIGEST)
        cls.runner = os.path.join(cls.workDir, "runner")
        subprocess.run(
            [_resolveTool(), "--image_name", "localhost/bazel_load", "--digest_file", digestFile, "--out", cls.runner],
            check=True,
            timeout=120,
        )
        cls.stub = os.path.join(cls.workDir, "docker")
        with open(cls.stub, "w") as out:
            out.write(_STUB_DOCKER)
        os.chmod(cls.stub, os.stat(cls.stub).st_mode | stat.S_IXUSR)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.workDir, ignore_errors=True)

    # The other cases run from "/", which names no slot: in CI this test's own
    # working directory and temp directory sit under the slot's output base.

    def _runRunner(self, *, env: dict[str, str], cwd: str) -> list[str]:
        argvFile = os.path.join(self.workDir, "argv.json")
        runEnv = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "DOCKER_BIN": self.stub, "STUB_ARGV_FILE": argvFile, **env}
        subprocess.run([self.runner, "--flag", "x"], env=runEnv, cwd=cwd, check=True, timeout=120)
        with open(argvFile) as recorded:
            return json.load(recorded)

    def _helperLabelArgs(self, *, env: dict[str, str], cwd: str) -> list[str]:
        names = ("TEST_TMPDIR", ci_slot_label.CI_SLOT_OVERRIDE_ENV)
        saved = {name: os.environ.get(name) for name in names}
        savedCwd = os.getcwd()
        try:
            for name in names:
                os.environ.pop(name, None)
            os.environ.update(env)
            os.chdir(cwd)
            return ci_slot_label.ciSlotLabelArgs()
        finally:
            os.chdir(savedCwd)
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value

    def _assertMatchesHelper(self, *, env: dict[str, str], cwd: str, expected: list[str]) -> None:
        argv = self._runRunner(env=env, cwd=cwd)
        helperArgs = self._helperLabelArgs(env=env, cwd=cwd)
        self.assertEqual(helperArgs, expected)
        self.assertEqual(
            argv,
            ["run", "--pull=never", *expected, f"localhost/bazel_load:{_DIGEST[7:]}", "--flag", "x"],
        )

    def test_aCiSlotTestTmpdirLabelsTheContainer(self) -> None:
        self._assertMatchesHelper(
            env={"TEST_TMPDIR": _CI_TMPDIR},
            cwd="/",
            expected=["--label", f"{ci_slot_label.CI_SLOT_LABEL}=dev-ci-2-s4"],
        )

    def test_noSlotMeansNoLabel(self) -> None:
        self._assertMatchesHelper(env={"TEST_TMPDIR": _DEV_TMPDIR}, cwd="/", expected=[])

    def test_theOverrideWinsAndIsTrimmed(self) -> None:
        self._assertMatchesHelper(
            env={"TEST_TMPDIR": _CI_TMPDIR, ci_slot_label.CI_SLOT_OVERRIDE_ENV: "  manual-slot "},
            cwd="/",
            expected=["--label", f"{ci_slot_label.CI_SLOT_LABEL}=manual-slot"],
        )

    def test_theWorkingDirectoryIsTheFallback(self) -> None:
        # Under this test's own temp directory, which in CI is itself under the
        # slot's output base: the innermost `output-bases/` segment must win.
        nested = os.path.join(self.workDir, "a", "output-bases", "outer", "output-bases", "inner", "x")
        os.makedirs(nested, exist_ok=True)
        self._assertMatchesHelper(
            env={},
            cwd=nested,
            expected=["--label", f"{ci_slot_label.CI_SLOT_LABEL}=inner"],
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
