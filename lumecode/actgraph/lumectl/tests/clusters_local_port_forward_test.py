"""`lumectl clusters local port-forward` forwards the cluster API gateway by default.

A local cluster's jobs are reached through its cluster API (managed cluster API
boundary design §14), so with no `--service` the command forwards the gateway's
`cluster-api` Service and names the URL to pass as `--cluster-api-url`. kubectl
is a script on `LUMECTL_KUBECTL_BIN` that records its argv: the command line
lumectl builds is the thing under test.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import tempfile
import time
import unittest

from lumecode.actgraph.lumectl.core.cli_root import runCli
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


class ClustersLocalPortForwardTest(unittest.TestCase):
    def setUp(self) -> None:
        self.workDir = tempfile.mkdtemp(prefix="lumectl_port_forward_")
        self.addCleanup(shutil.rmtree, self.workDir, True)
        self.argsFile = os.path.join(self.workDir, "kubectl_args.txt")
        kubectl = os.path.join(self.workDir, "kubectl")
        # Written to a temporary file and renamed into place, so the poll in
        # _run() sees either no file or the whole argv, never a partial write.
        with open(kubectl, "w", encoding="utf-8") as handle:
            handle.write(
                "#!/usr/bin/env bash\n"
                f"printf '%s\\n' \"$@\" >{self.argsFile}.tmp\n"
                f"mv -f {self.argsFile}.tmp {self.argsFile}\n"
            )
        os.chmod(kubectl, 0o755)
        previous = os.environ.get("LUMECTL_KUBECTL_BIN")
        os.environ["LUMECTL_KUBECTL_BIN"] = kubectl
        if previous is None:
            self.addCleanup(os.environ.pop, "LUMECTL_KUBECTL_BIN", None)
        else:
            self.addCleanup(os.environ.__setitem__, "LUMECTL_KUBECTL_BIN", previous)

    def _run(self, *argv: str) -> tuple[int, dict, list[str]]:
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            exitCode = runCli(["--output", "json", "--namespace", "lumeflow-local", *argv])
        output = json.loads(stdout.getvalue().strip().splitlines()[-1])
        kubectlArgv: list[str] = []
        # A hang guard for the background kubectl stand-in writing its argv.
        deadline = time.monotonic() + 60.0
        while exitCode == 0 and not kubectlArgv and time.monotonic() < deadline:
            if os.path.exists(self.argsFile):
                with open(self.argsFile, encoding="utf-8") as handle:
                    kubectlArgv = handle.read().splitlines()
            if not kubectlArgv:
                time.sleep(0.05)
        return exitCode, output, kubectlArgv

    def test_byDefaultTheGatewayIsForwardedAndItsUrlNamed(self) -> None:
        exitCode, output, kubectlArgv = self._run("clusters", "local", "port-forward")

        self.assertEqual(exitCode, 0, output)
        start = kubectlArgv.index("port-forward")
        self.assertEqual(
            kubectlArgv[start:], ["port-forward", "svc/cluster-api", "8080:80", "--address", "127.0.0.1"]
        )
        self.assertIn("lumeflow-local", kubectlArgv[:start])
        self.assertEqual(output["data"]["clusterApiUrl"], "http://127.0.0.1:8080")
        self.assertIn("--cluster-api-url http://127.0.0.1:8080", output["message"])

    def test_anotherServiceNeedsItsPortAndNamesNoClusterApi(self) -> None:
        exitCode, output, kubectlArgv = self._run(
            "clusters", "local", "port-forward", "--service", "flow-db", "--remote-port", "5432"
        )

        self.assertEqual(exitCode, 0, output)
        self.assertIn("svc/flow-db", kubectlArgv)
        self.assertIn("5432:5432", kubectlArgv)
        self.assertNotIn("clusterApiUrl", output["data"])

        exitCode, output, _ = self._run("clusters", "local", "port-forward", "--service", "flow-db")
        self.assertNotEqual(exitCode, 0)
        self.assertIn("--remote-port is required", output["error"]["message"])


if __name__ == "__main__":
    runTests()
