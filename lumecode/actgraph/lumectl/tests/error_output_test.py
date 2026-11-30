from __future__ import annotations

import io
import json
import logging
import os
import re
import unittest
from contextlib import redirect_stdout
from unittest import mock

from lumecode.actgraph.lumectl.core.cli_root import runCli
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError, makeError
from lumecode.actgraph.lumectl.lumectl_main import main
from lumecode.actgraph.lumectl.core.output import renderError
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


class ErrorOutputTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, force=True)
        cls._logger = logging.getLogger("lumectl.tests.error_output")

    def _logCase(self, message: str) -> None:
        self._logger.info(f"[ErrorOutputTest] {message}")

    def _stripAnsi(self, text: str) -> str:
        return re.sub(r"\x1b\[[0-9;]*m", "", text)

    def setUp(self) -> None:
        self._oldProfilesFile = os.environ.get("LUMECTL_PROFILES_FILE")
        os.environ["LUMECTL_PROFILES_FILE"] = "/tmp/does-not-exist-lumectl-profiles.yaml"
        self._logCase("setUp: using non-existent profiles file for deterministic defaults")

    def tearDown(self) -> None:
        if self._oldProfilesFile is None:
            os.environ.pop("LUMECTL_PROFILES_FILE", None)
        else:
            os.environ["LUMECTL_PROFILES_FILE"] = self._oldProfilesFile


    def test_renderErrorJsonIncludesMachineFields(self) -> None:
        self._logCase("test_renderErrorJsonIncludesMachineFields: rendering JSON error")
        error = makeError(ErrorType.precondition, "Not implemented", details={"command": "jobs status"})

        rendered = renderError(error, command="jobs status", output="json")
        payload = json.loads(rendered)

        self.assertFalse(payload["success"])
        self.assertEqual(payload["error"]["code"], "precondition.error")
        self.assertEqual(payload["error"]["message"], "Not implemented")
        self.assertEqual(payload["error"]["details"]["command"], "jobs status")

    def test_renderErrorTextIsHumanReadable(self) -> None:
        self._logCase("test_renderErrorTextIsHumanReadable: rendering text error")
        error = makeError(ErrorType.precondition, "Not implemented")

        rendered = self._stripAnsi(renderError(error, command="jobs status", output="text"))

        self.assertIn("precondition.error", rendered)
        self.assertIn("Not implemented", rendered)

    def test_exitCodeCategoriesAreStable(self) -> None:
        self._logCase("test_exitCodeCategoriesAreStable: validating numeric exit codes")
        self.assertEqual(int(ExitCode.success), 0)
        self.assertEqual(int(ExitCode.validationError), 10)
        self.assertEqual(int(ExitCode.configError), 11)
        self.assertEqual(int(ExitCode.dependencyError), 12)
        self.assertEqual(int(ExitCode.timeoutError), 13)
        self.assertEqual(int(ExitCode.rpcError), 14)
        self.assertEqual(int(ExitCode.preconditionError), 15)

    def test_renderErrorOmitsDetailsWhenNone(self) -> None:
        self._logCase("test_renderErrorOmitsDetailsWhenNone: JSON should omit details")
        error = LumeCliError(
            code="validation.error",
            message="invalid",
            exitCode=ExitCode.validationError,
        )

        rendered = renderError(error, command="jobs status", output="json")
        payload = json.loads(rendered)

        self.assertNotIn("details", payload["error"])

    def test_mainReturnsDependencyErrorWhenClusterExecutorFails(self) -> None:
        self._logCase("test_mainReturnsDependencyErrorWhenClusterExecutorFails: main() surfaces cluster executor failure")
        stdout = io.StringIO()
        with (
            mock.patch(
                "lumecode.actgraph.lumectl.clusters.commands.ClusterCommandExecutor.runCommand",
                side_effect=RuntimeError("cluster executor failed"),
            ),
            redirect_stdout(stdout),
        ):
            exitCode = main(["--output", "json", "clusters", "create", "--provider", "local"])

        payload = json.loads(stdout.getvalue().strip())
        self.assertEqual(exitCode, int(ExitCode.dependencyError))
        self.assertEqual(payload["command"], "clusters create")
        self.assertEqual(payload["error"]["code"], "dependency.error")

    def test_mainSimulatesTypedCommandSubmitSync(self) -> None:
        self._logCase(
            "test_mainSimulatesTypedCommandSubmitSync: executing main(argv) for requests submit-sync without required args"
        )
        with self.assertRaises(SystemExit):
            main(["--output", "json", "requests", "submit-sync"])


if __name__ == "__main__":
    runTests()
