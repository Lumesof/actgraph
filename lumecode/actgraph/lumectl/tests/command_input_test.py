from __future__ import annotations

import io
import json
import os
import unittest
from contextlib import redirect_stdout
from unittest import mock

from lumecode.actgraph.lumectl.core.cli_root import runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


class CommandInputTest(unittest.TestCase):
    def test_runCliIgnoresLegacyProfilesEnv(self) -> None:
        previous = os.environ.get("LUMECTL_PROFILES_FILE")
        os.environ["LUMECTL_PROFILES_FILE"] = "/tmp/does-not-matter.yaml"
        try:
            stdout = io.StringIO()
            with (
                mock.patch(
                    "lumecode.actgraph.lumectl.clusters.commands.ClusterCommandExecutor.runCommand",
                    return_value="launch guidance\n",
                ),
                redirect_stdout(stdout),
            ):
                exitCode = runCli(["--output", "json", "clusters", "print-launch-command", "--provider", "local"])
        finally:
            if previous is None:
                os.environ.pop("LUMECTL_PROFILES_FILE", None)
            else:
                os.environ["LUMECTL_PROFILES_FILE"] = previous

        payload = json.loads(stdout.getvalue().strip())
        self.assertEqual(exitCode, int(ExitCode.success))
        self.assertEqual(payload["command"], "clusters print-launch-command")
        self.assertTrue(payload["success"])


if __name__ == "__main__":
    runTests()
