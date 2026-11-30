"""The `jobs` and `requests` command lines lumectl refuses before sending anything.

Each case runs lumectl's real command line (`runCli`) and reads its JSON
output and exit code. None of them reaches a cluster: a command with no
cluster API URL, or with a retired Flow Server or Config Query target, is
refused naming `--cluster-api-url`. The paths that do reach a cluster run
against the real gateway in `jobs_cluster_api_test`.
"""

from __future__ import annotations

import io
import json
import logging
import os
import tempfile
import unittest
from contextlib import redirect_stdout

from lumecode.actgraph.lumectl.core.cli_root import runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode
from lumecode.actgraph.lumectl.core.profiles import CLUSTER_API_URL_ENV_VAR
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

_JOB_ID = "33333333-3333-4333-8333-333333333333"


class JobsRefusalsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, force=True)

    def setUp(self) -> None:
        previous = os.environ.pop(CLUSTER_API_URL_ENV_VAR, None)
        if previous is not None:
            self.addCleanup(os.environ.__setitem__, CLUSTER_API_URL_ENV_VAR, previous)
        self.addCleanup(os.environ.pop, CLUSTER_API_URL_ENV_VAR, None)
        workDir = tempfile.TemporaryDirectory(prefix="jobs_refusals_test_")
        self.addCleanup(workDir.cleanup)
        # Never read: every refusal here comes first.
        self.dagFile = os.path.join(workDir.name, "dag.json")
        # A socket nothing listens on: a command that got past its refusal and
        # sent a request would fail as a dependency error instead.
        self.nowhere = f"unix://{os.path.join(workDir.name, 'nothing-listens.sock')}"

    def _lumectl(self, *argv: str) -> tuple[int, dict]:
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            exitCode = runCli(["--output", "json", *argv])
        logging.info("lumectl %s -> %s %s", " ".join(argv), exitCode, stdout.getvalue().strip())
        return exitCode, json.loads(stdout.getvalue().strip())

    def _clusterCommands(self) -> list[tuple[str, ...]]:
        """Every command that talks to the cluster API, with its required flags."""
        return [
            ("jobs", "list"),
            ("jobs", "status", "--job-id", _JOB_ID),
            ("jobs", "wait", "--job-id", _JOB_ID),
            ("jobs", "cancel", "--job-id", _JOB_ID),
            ("jobs", "cancel", "--job-id", _JOB_ID, "--delete"),
            ("jobs", "start", "--job-id", _JOB_ID),
            ("jobs", "delete", "--job-id", _JOB_ID),
            ("jobs", "logs", "--job-id", _JOB_ID),
            ("jobs", "submit", "--dag-file", self.dagFile, "--app-id", "refusals"),
            (
                "requests",
                "submit-sync",
                "--app-id",
                "orders",
                "--payload",
                "x",
                "--payload-type-url",
                "type.googleapis.com/example.Msg",
            ),
            (
                "requests",
                "submit-sync",
                "--async-mode",
                "--app-id",
                "orders",
                "--payload",
                "x",
                "--payload-type-url",
                "type.googleapis.com/example.Msg",
            ),
        ]

    # ----------------------------------------- where the cluster API is

    def test_noClusterApiUrlIsRefusedNamingTheFlag(self) -> None:
        for argv in self._clusterCommands():
            with self.subTest(argv=argv):
                exitCode, payload = self._lumectl(*argv)
                self.assertEqual(exitCode, int(ExitCode.configError), payload)
                message = payload["error"]["message"]
                self.assertIn("--cluster-api-url", message)
                self.assertIn(CLUSTER_API_URL_ENV_VAR, message)
                # What a local user passes until a port-forward is built in.
                self.assertIn("port-forward svc/cluster-api 8080:80", message)
                self.assertIn("http://127.0.0.1:8080", message)

    def test_onlyTheRetiredTargetsAreRefusedNamingTheFlag(self) -> None:
        retired = (
            ("--target", "10.0.0.7"),
            ("--flow-server", "tcp://10.0.0.7:30070"),
            ("--config-service", "tcp://10.0.0.7:30074"),
        )
        for flag, value in retired:
            for argv in self._clusterCommands():
                with self.subTest(flag=flag, argv=argv):
                    exitCode, payload = self._lumectl(flag, value, *argv)
                    self.assertEqual(exitCode, int(ExitCode.configError), payload)
                    message = payload["error"]["message"]
                    self.assertIn(flag, message)
                    self.assertIn("--cluster-api-url", message)
                    self.assertEqual(payload["error"]["details"]["retiredFlags"], [flag])

    def test_aRetiredTargetIsRefusedEvenBesideAClusterApiUrl(self) -> None:
        exitCode, payload = self._lumectl(
            "--cluster-api-url", self.nowhere, "--target", "10.0.0.7", "jobs", "list"
        )
        self.assertEqual(exitCode, int(ExitCode.configError), payload)
        self.assertEqual(payload["error"]["details"]["retiredFlags"], ["--target"])

    def test_aFlowServerTargetIsNotAClusterApiUrl(self) -> None:
        for url in ("tcp://10.0.0.7:30070", "10.0.0.7:30070", "unix://"):
            with self.subTest(url=url):
                exitCode, payload = self._lumectl("--cluster-api-url", url, "jobs", "list")
                self.assertEqual(exitCode, int(ExitCode.configError), payload)
                self.assertIn("--cluster-api-url", payload["error"]["message"])


if __name__ == "__main__":
    runTests()
