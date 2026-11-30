"""`lumectl operators` through `runCli`, in process, with no servers; and `defaultOperatorName`.

The parser wiring and dests, `--help` signed out, and the signed-in gate as the
real CLI reaches it: no session, a corrupt one, and one whose auth host has no
LORe origin to derive. Every case stops before any request, so nothing here
listens or connects.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
from pathlib import Path
import re
import tempfile
import unittest

from lumecode.actgraph.lumectl.auth.caller_token_source import ACCESS_TOKEN_FILE_ENV_VAR
from lumecode.actgraph.lumectl.auth.session_store import StoredSession, databasePath, writeSession
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.lore.names import defaultOperatorName
from lumecode.actgraph.lumectl.operators.commands import OperatorsIo
from lumecode.actgraph.local_state.local_state import CONFIG_DIR_ENV_VAR

logger = logging.getLogger(__name__)

_DIGEST = "sha256:" + "a" * 64

_SUBCOMMANDS = (
    ("push", ["operators", "push", "model.bin", "--registry", "reg"], "_runPushCommand"),
    ("list", ["operators", "list", "--registry", "reg"], "_runListCommand"),
    ("describe", ["operators", "describe", "reg/model"], "_runDescribeCommand"),
    ("pull", ["operators", "pull", "reg/model:v1"], "_runPullCommand"),
    ("untag", ["operators", "untag", "reg/model", "--tag", "v1"], "_runUntagCommand"),
    (
        "delete-version",
        ["operators", "delete-version", "reg/model", "--digest", f"sha256:{'a' * 64}"],
        "_runDeleteVersionCommand",
    ),
)

# Every global dest `buildParser` defines; no operators dest may repeat one.
_GLOBAL_DESTS = {
    "dev_domain",
    "profile",
    "namespace",
    "kube_context",
    "cluster_api_url",
    "target",
    "flow_server",
    "config_service",
    "cluster_id",
    "manifest_path",
    "output",
    "verbosity",
    "access_token_file",
    "external_token",
    "workload_identity_selector",
    "identity_api_url",
}

_AUTH_URL = "https://auth.api.lumesof-staging.dev"
_ACCOUNT_ID = "user:operators-cli-test"


def _stripAnsi(text: str) -> str:
    return re.sub(r"\x1b\[[0-9;]*m", "", text)


@contextlib.contextmanager
def _environ(name: str, value: str):
    previous = os.environ.get(name)
    os.environ[name] = value
    try:
        yield
    finally:
        if previous is None:
            del os.environ[name]
        else:
            os.environ[name] = previous


def _session(**overrides: object) -> StoredSession:
    values: dict[str, object] = {
        "authUrl": _AUTH_URL,
        "cookieName": "actgraph_session",
        "sessionCookie": "v1.c2Vzc2lvbg.sig",
        "expiresAtUnix": 4_000_000_000,
        "displayEmail": "person@example.com",
    }
    values.update(overrides)
    return StoredSession(**values)  # type: ignore[arg-type]


class DefaultOperatorNameTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def test_theDesignsExamples(self) -> None:
        self.assertEqual(defaultOperatorName("My Model (v2).bin"), "my-model-v2-bin")
        self.assertEqual(defaultOperatorName("model.bin"), "model.bin")

    def test_theBaseNameIsUsedLowerCasedSeparatorRunsCollapsedEndsStripped(self) -> None:
        cases = {
            "/data/runs/Model.BIN": "model.bin",
            Path("sub") / "model.bin": "model.bin",
            "a__b": "a-b",
            "a..b": "a-b",
            "a._-b": "a-b",
            "a_b.c-d": "a_b.c-d",
            ".bashrc": "bashrc",
            "__init__.py": "init-py",
            "-model-": "model",
            "Ünïcode model.bin": "n-code-model.bin",
            "x" * 63: "x" * 63,
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.assertEqual(defaultOperatorName(path), expected)

    def test_aResultOutsideTheOperatorNameRuleAsksForName(self) -> None:
        for path in ("", "(((", "...", "dir/", "x" * 64, "ÄÖÜ"):
            with self.subTest(path=path):
                with self.assertRaises(LumeCliError) as raised:
                    defaultOperatorName(path)
                error = raised.exception
                logger.info(f"defaultOperatorName({path!r}) -> {int(error.exitCode)}: {error.message}")
                self.assertEqual(error.exitCode, ExitCode.validationError)
                self.assertTrue(error.message.endswith("; pass --name."), error.message)


class OperatorsCliTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def setUp(self) -> None:
        configDir = tempfile.TemporaryDirectory()
        self.addCleanup(configDir.cleanup)
        self._configDir = Path(configDir.name)
        workDir = tempfile.TemporaryDirectory()
        self.addCleanup(workDir.cleanup)
        self._workDir = Path(workDir.name)
        previousCwd = os.getcwd()
        os.chdir(self._workDir)
        self.addCleanup(os.chdir, previousCwd)
        environ = _environ(CONFIG_DIR_ENV_VAR, str(self._configDir))
        environ.__enter__()
        self.addCleanup(environ.__exit__, None, None, None)

    def _run(self, argv: list[str]) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            exitCode = runCli(argv)
        logger.info(f"lumectl {' '.join(argv)} -> {exitCode}: {_stripAnsi(stdout.getvalue()).strip()}")
        return exitCode, _stripAnsi(stdout.getvalue()), _stripAnsi(stderr.getvalue())

    def test_buildParserWiresEverySubcommand(self) -> None:
        parser = buildParser()
        for verb, argv, handler in _SUBCOMMANDS:
            with self.subTest(verb):
                parsed = parser.parse_args(argv)
                self.assertEqual(parsed.top_level_command, "operators")
                self.assertEqual(parsed.operators_command, verb)
                self.assertEqual(parsed.runCommand.__name__, handler)
                self.assertEqual(parsed.runCommand.__module__, "lumecode.actgraph.lumectl.operators.parsers")
                self.assertEqual(parsed.commandPath, f"operators {verb}")
                self.assertEqual(parsed.userAgent, lumectlUserAgent())
                self.assertIsNone(parsed.cluster_id)
                self.assertIsNone(parsed.namespace)
                self.assertIsNone(parsed.target)
                self.assertEqual(parsed.output, "text")

        pushed = parser.parse_args(
            ["--output", "json", "operators", "push", "dir/My Model.bin", "--registry", "reg", "--name", "m", "--tag", "v1"]
        )
        self.assertEqual(
            (pushed.operator_file, pushed.registry_name, pushed.operator_name, pushed.operator_tag, pushed.output),
            ("dir/My Model.bin", "reg", "m", "v1", "json"),
        )
        bare = parser.parse_args(["operators", "push", "f", "--registry", "reg"])
        self.assertEqual((bare.operator_name, bare.operator_tag), (None, None))
        self.assertEqual(parser.parse_args(["operators", "list", "--registry", "reg"]).registry_name, "reg")
        self.assertEqual(parser.parse_args(["operators", "describe", "reg/m"]).operator_reference, "reg/m")
        pulled = parser.parse_args(["--output", "json", "operators", "pull", f"reg/m@{_DIGEST}", "-o", "out.bin"])
        self.assertEqual(
            (pulled.operator_reference, pulled.output_path, pulled.output), (f"reg/m@{_DIGEST}", "out.bin", "json")
        )
        bare = parser.parse_args(["operators", "pull", "reg/m:v1"])
        self.assertEqual((bare.output_path, bare.load_into_docker), (None, False))
        self.assertTrue(parser.parse_args(["operators", "pull", "reg/m:v1", "--docker"]).load_into_docker)

    def test_pullTakesDashOOrDockerNotBoth(self) -> None:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            buildParser().parse_args(["operators", "pull", "reg/m:v1", "-o", "out", "--docker"])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("not allowed with argument", stderr.getvalue())

    def test_pushAndListRequireTheRegistry(self) -> None:
        for argv in (["operators", "push", "f"], ["operators", "list"]):
            with self.subTest(" ".join(argv)):
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                    buildParser().parse_args(argv)
                self.assertEqual(raised.exception.code, 2)
                self.assertIn("--registry", stderr.getvalue())

    def test_dashOHasNoLongFormAndOutputStaysTheGlobalMode(self) -> None:
        parser = buildParser()
        operators = parser._subparsers._group_actions[0].choices["operators"]
        pull = operators._subparsers._group_actions[0].choices["pull"]
        option = next(action for action in pull._actions if action.dest == "output_path")
        self.assertEqual((option.option_strings, option.metavar), (["-o"], "PATH"))
        # `--output` after the verb is not pull's: argparse refuses it there.
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit):
            parser.parse_args(["operators", "pull", "reg/m:v1", "--output", "x"])

    def test_noOperatorsDestRepeatsAGlobalOne(self) -> None:
        parser = buildParser()
        operators = parser._subparsers._group_actions[0].choices["operators"]
        verbs = operators._subparsers._group_actions[0].choices
        self.assertEqual(set(verbs), {"push", "list", "describe", "pull", "untag", "delete-version"})
        expected = {
            "push": {"operator_file", "registry_name", "operator_name", "operator_tag"},
            "list": {"registry_name"},
            "describe": {"operator_reference"},
            "pull": {"operator_reference", "output_path", "load_into_docker"},
            "untag": {"operator_reference", "operator_tag"},
            "delete-version": {"operator_reference", "operator_digest"},
        }
        for verb, verbParser in verbs.items():
            with self.subTest(verb):
                dests = {action.dest for action in verbParser._actions} - {"help"}
                logger.info(f"operators {verb} dests: {sorted(dests)}")
                self.assertEqual(dests, expected[verb])
                self.assertEqual(dests & _GLOBAL_DESTS, set())

    def test_helpWorksSignedOut(self) -> None:
        for argv in (["operators", "--help"], *([*argv[:2], "--help"] for _verb, argv, _h in _SUBCOMMANDS)):
            with self.subTest(" ".join(argv)):
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout), self.assertRaises(SystemExit) as raised:
                    runCli(argv)
                self.assertEqual(raised.exception.code, 0)
                self.assertIn("usage:", stdout.getvalue())
        self.assertEqual(os.listdir(self._configDir), [])
        self.assertEqual(os.listdir(self._workDir), [])

    def test_everySubcommandSignedOutIsPreconditionAndWritesNothing(self) -> None:
        for verb, argv, _handler in _SUBCOMMANDS:
            with self.subTest(verb):
                exitCode, stdout, stderr = self._run(argv)
                self.assertEqual(exitCode, 15, stdout)
                self.assertIn(
                    f"[precondition.error] Not signed in to lumesof.dev: no session is stored at {databasePath(os.environ)}",
                    stdout,
                )
                self.assertEqual(stderr, "")
                self.assertEqual(os.listdir(self._configDir), [])
                self.assertEqual(os.listdir(self._workDir), [])

    def test_anAccessTokenFileIsNeverTheOperatorsCredential(self) -> None:
        # LORe accepts a signed-in user only: an access token file in the
        # environment does not stand in for a session, so signed out it is
        # still the sign-in `15`, and the file is never read.
        tokenDir = tempfile.TemporaryDirectory()
        self.addCleanup(tokenDir.cleanup)
        tokenFile = Path(tokenDir.name) / "access-token"
        tokenFile.write_text("header.payload.signature\n", encoding="utf-8")
        os.environ[ACCESS_TOKEN_FILE_ENV_VAR] = str(tokenFile)
        self.addCleanup(os.environ.pop, ACCESS_TOKEN_FILE_ENV_VAR, None)
        for verb, argv, _handler in _SUBCOMMANDS:
            with self.subTest(verb):
                exitCode, stdout, _stderr = self._run(argv)
                self.assertEqual(exitCode, 15, stdout)
                self.assertIn("[precondition.error] Not signed in to lumesof.dev", stdout)

    def test_anInvalidReferenceSignedOutIsStillTheGate(self) -> None:
        # Names are checked after the gate: signed out, it is `15`, not `10`.
        for argv in (["operators", "describe", "a/b/c"], ["operators", "pull", "reg/model"]):
            with self.subTest(" ".join(argv)):
                exitCode, stdout, _stderr = self._run(argv)
                self.assertEqual(exitCode, 15, stdout)

    def test_corruptSessionIsConfigError(self) -> None:
        databasePath(os.environ).write_text("not a SQLite database", encoding="utf-8")

        exitCode, stdout, _stderr = self._run(["operators", "list", "--registry", "reg"])

        self.assertEqual(exitCode, 11)
        self.assertIn("Could not read the stored session", stdout)
        self.assertIn(str(databasePath(os.environ)), stdout)

    def test_authHostWithoutLoreIsConfigErrorBeforeTheExchange(self) -> None:
        # Port 9 is never connected: the LORe origin is derived, and refused, first.
        writeSession(_session(authUrl="http://127.0.0.1:9"), accountId=_ACCOUNT_ID, environ=os.environ)

        for _verb, argv, _handler in _SUBCOMMANDS:
            with self.subTest(argv[1]):
                exitCode, stdout, _stderr = self._run(argv)
                self.assertEqual(exitCode, 11, stdout)
                self.assertIn("127.0.0.1:9", stdout)
                self.assertIn("auth.api.", stdout)
                self.assertNotIn("Cannot reach", stdout)
        self.assertEqual(os.listdir(self._workDir), [])

    def test_theDevDomainFlagPicksWhoseSessionTheGateReads(self) -> None:
        # Only staging's account is stored; its auth host has no LORe origin, so
        # reading it is `11` naming the host, before any request.
        writeSession(
            _session(authUrl="http://127.0.0.1:9"),
            accountId=_ACCOUNT_ID,
            environ=os.environ,
            devDomain="lumesof-staging.dev",
        )

        exitCode, stdout, _stderr = self._run(
            ["--dev-domain", "lumesof-staging.dev", "operators", "list", "--registry", "reg"]
        )
        self.assertEqual(exitCode, 11, stdout)
        self.assertIn("127.0.0.1:9", stdout)

        exitCode, stdout, _stderr = self._run(["operators", "list", "--registry", "reg"])
        self.assertEqual(exitCode, 15, stdout)
        self.assertIn("Not signed in to lumesof.dev", stdout)

    def test_jsonOutputRendersPreconditionAsErrorJson(self) -> None:
        exitCode, stdout, _stderr = self._run(["--output", "json", "operators", "pull", "reg/m:v1"])

        self.assertEqual(exitCode, 15)
        payload = json.loads(stdout)
        self.assertEqual(payload["command"], "operators pull")
        self.assertIs(payload["success"], False)
        self.assertEqual(payload["error"]["code"], "precondition.error")

    def test_fromProcessUsesOsLinkAndNoWorkingDirectory(self) -> None:
        io_ = OperatorsIo.fromProcess(userAgent=lumectlUserAgent())
        self.assertIsNone(io_.workingDirectory)
        self.assertIs(io_.link, os.link)


if __name__ == "__main__":
    unittest.main()
