"""Tests for the operator runner (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 2 and 8, test 7).

The runner runs in a subprocess, as the image's entrypoint runs it.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from lumecode.actgraph.runtime.v1.image_build.operator_image_spec import RUNNER_MODULE

logging.basicConfig(level=logging.INFO)
_LOGGER = logging.getLogger(__name__)

# runMain parses the init args before it connects and passes them to
# __init__, so the operator logs the parsed value before the connect fails.
_OPERATOR_SOURCE = """\
import logging

from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports

LOG = logging.getLogger(__name__)


@operator_ports({"ingress": [], "egress": []})
class FixtureOperator(Operator):
    @classmethod
    def defineInitArgs(cls, parser):
        parser.add_argument("--answer", type=int, required=True)

    def __init__(self, answer):
        super().__init__()
        LOG.info(f"fixture init answer={answer}")


class NotAnOperator:
    pass
"""

_TIMEOUT_SECONDS = 60


class OperatorRunnerTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self.root = Path(self._tempDir.name)
        self.addCleanup(self._tempDir.cleanup)
        package = self.root / "src" / "fixturepkg"
        package.mkdir(parents=True)
        (package / "__init__.py").write_text("")
        (package / "op.py").write_text(_OPERATOR_SOURCE)

    def _runRunner(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join([str(self.root / "src"), *sys.path])
        env["LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS"] = "1"
        env["LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS"] = "1"
        result = subprocess.run(
            [sys.executable, "-m", RUNNER_MODULE, *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=_TIMEOUT_SECONDS,
        )
        _LOGGER.info(f"runner exited {result.returncode}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}")
        return result

    def test_runnerPassesSidecarUriAndInitArgsToRunMain(self) -> None:
        socketPath = self.root / "missing.sock"
        # The init arg is two tokens, flag then value, as buildOperatorArgv in
        # flow_server/kubernetes_launch.py writes it.

        result = self._runRunner("fixturepkg.op:FixtureOperator", f"--sidecar-uri=unix://{socketPath}", "--answer", "7")

        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("fixture init answer=7", output)
        self.assertIn(str(socketPath), output)

    def test_unknownFlagReachesTheStrictParse(self) -> None:
        result = self._runRunner("fixturepkg.op:FixtureOperator", "--answer=7", "--bogus=1")

        self.assertEqual(result.returncode, 2)
        self.assertIn("--bogus", result.stderr)

    def test_badSpecExitsTwo(self) -> None:
        cases = {
            "no colon": (["fixturepkg.op.FixtureOperator"], "is not <module>:<Class>"),
            "no spec": ([], "missing <module>:<Class>"),
            "missing module": (["fixturepkg.absent:FixtureOperator"], "module 'fixturepkg.absent' not found"),
            "missing class": (["fixturepkg.op:Absent"], "has no 'Absent'"),
            "not an operator": (["fixturepkg.op:NotAnOperator"], "is not an Operator subclass"),
        }
        for label, (args, message) in cases.items():
            with self.subTest(label):
                result = self._runRunner(*args)
                self.assertEqual(result.returncode, 2)
                lines = result.stderr.strip().splitlines()
                self.assertEqual(len(lines), 1, result.stderr)
                self.assertIn(message, lines[0])


if __name__ == "__main__":
    unittest.main()
