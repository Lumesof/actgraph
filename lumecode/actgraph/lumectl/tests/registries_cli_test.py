"""`lumectl registries` through `runCli`, in process, with no servers; and `lore/names.py`'s rules.

The parser wiring and dests, `--help` signed out, and the signed-in gate as
the real CLI reaches it: no session, a corrupt one, and one whose auth host has
no LORe origin to derive. Every case stops before any request, so nothing here
listens or connects. The registry renderer is checked on a status and backend
the real LORe cannot send (its database refuses them): they print as integers.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest

from lumecode.actgraph.lumectl.auth.caller_token_source import ACCESS_TOKEN_FILE_ENV_VAR
from lumecode.actgraph.lumectl.auth.session_store import StoredSession, databasePath, writeSession
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.lore.client import LoreInstance
from lumecode.actgraph.lumectl.lore.names import digestRef, operatorName, registryName, tagName
from lumecode.actgraph.lumectl.registries.commands import RegistriesIo, describeLines, registryData
from lumecode.actgraph.local_state.local_state import CONFIG_DIR_ENV_VAR

logger = logging.getLogger(__name__)

_SUBCOMMANDS = (
    ("list", ["registries", "list"], "_runListCommand"),
    ("describe", ["registries", "describe", "reg"], "_runDescribeCommand"),
    ("create", ["registries", "create", "reg"], "_runCreateCommand"),
    ("delete", ["registries", "delete", "reg"], "_runDeleteCommand"),
)

# Every global dest `buildParser` defines; no registries dest may repeat one.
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
_EMAIL = "person@example.com"
_ACCOUNT_ID = "user:registries-cli-test"
_DIGEST = "sha256:" + "a" * 64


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


@contextlib.contextmanager
def _stdin(stream: io.StringIO):
    previous = sys.stdin
    sys.stdin = stream
    try:
        yield
    finally:
        sys.stdin = previous


def _session(**overrides: object) -> StoredSession:
    values: dict[str, object] = {
        "authUrl": _AUTH_URL,
        "cookieName": "actgraph_session",
        "sessionCookie": "v1.c2Vzc2lvbg.sig",
        "expiresAtUnix": 4_000_000_000,
        "displayEmail": _EMAIL,
    }
    values.update(overrides)
    return StoredSession(**values)  # type: ignore[arg-type]


class NamesTest(unittest.TestCase):
    """Each rule matched against the whole string; a trailing newline fails every one."""

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def _assertRefused(self, check, text: str) -> LumeCliError:  # noqa: ANN001 - one of the four checks
        with self.assertRaises(LumeCliError) as raised:
            check(text)
        error = raised.exception
        logger.info(f"{check.__name__}({text!r}) -> {int(error.exitCode)}: {error.message}")
        self.assertEqual(error.exitCode, ExitCode.validationError)
        self.assertNotIn("\n", error.message)
        return error

    def test_registryNameIsThePathComponentGrammarAtMost63(self) -> None:
        accepted = ["a", "model", "a.b", "a_b", "a__b", "a-b", "a---b", "a1-b2.c3_d4", "x" * 63, "my-google-reg"]
        for text in accepted:
            with self.subTest(text=text):
                self.assertEqual(registryName(text, forCreate=False), text)
        refused = ["", "Model", "a/b", "a:b", "-a", "a-", ".a", "a.", "a..b", "a___b", "a._b", "model\n", " a", "x" * 64]
        for text in refused:
            with self.subTest(text=text):
                error = self._assertRefused(lambda value: registryName(value, forCreate=False), text)
                self.assertEqual(error.details, {"registry": text})

    def test_createAddsThe58CharacterAndGoogleLimits(self) -> None:
        self.assertEqual(registryName("x" * 58, forCreate=True), "x" * 58)
        for text in ("x" * 59, "x" * 63, "my-google-reg", "googleplex", "g00gle", "a.g00gle.b"):
            with self.subTest(text=text):
                self._assertRefused(lambda value: registryName(value, forCreate=True), text)
        # The grammar still applies to create.
        self._assertRefused(lambda value: registryName(value, forCreate=True), "Upper")

    def test_operatorNameIsThePathComponentGrammarWithoutTheBucketLimits(self) -> None:
        for text in ("model.bin", "x" * 63, "google-model"):
            with self.subTest(text=text):
                self.assertEqual(operatorName(text), text)
        for text in ("", ".", "..", "a/b", "Model", "model\n", "x" * 64):
            with self.subTest(text=text):
                self.assertEqual(self._assertRefused(operatorName, text).details, {"operator": text})

    def test_tagIsTheOciTagGrammar(self) -> None:
        for text in ("v1", "V1.0-rc_2", "_x", "a" * 128):
            with self.subTest(text=text):
                self.assertEqual(tagName(text), text)
        for text in ("", ".v1", "-v1", "v1:x", "a/b", "v1\n", "a" * 129):
            with self.subTest(text=text):
                self._assertRefused(tagName, text)

    def test_digestIsSha256With64LowerCaseHex(self) -> None:
        self.assertEqual(digestRef(_DIGEST), _DIGEST)
        for text in ("", "sha256:" + "A" * 64, "sha256:" + "a" * 63, "sha512:" + "a" * 64, f"{_DIGEST}\n", _DIGEST[7:]):
            with self.subTest(text=text):
                self._assertRefused(digestRef, text)


class RenderingTest(unittest.TestCase):
    def test_anUnknownStatusOrBackendPrintsAsItsInteger(self) -> None:
        # LORe's database refuses any other status (`tab_lore_instances_status_ck`),
        # so the real API cannot send one: the client's `_enumName` keeps the
        # integer, and this is how it is shown.
        registry = LoreInstance(
            id="5b0c3f4e-1d2a-4c55-9e7b-2f6a8d9c0e11",
            name="reg",
            organizationId="org",
            connectionId="conn",
            storageBackend=7,
            region="us-central1",
            bucket="lore-reg",
            status=9,
            createdByUserId="user",
            createdAtUnix=0,
            updatedAtUnix=1,
        )
        lines = describeLines(registry)
        self.assertIn("Status: 9", lines)
        self.assertIn("Storage backend: 7", lines)
        self.assertIn("Created: 1970-01-01T00:00:00Z (0)", lines)
        data = registryData(registry)
        self.assertEqual((data["status"], data["storage_backend"]), (9, 7))
        self.assertEqual(json.loads(json.dumps(data))["status"], 9)


class RegistriesCliTest(unittest.TestCase):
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

    def _run(self, argv: list[str], *, stdin: io.StringIO | None = None) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with _stdin(stdin or io.StringIO("")), contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            exitCode = runCli(argv)
        logger.info(f"lumectl {' '.join(argv)} -> {exitCode}: {_stripAnsi(stdout.getvalue()).strip()}")
        return exitCode, _stripAnsi(stdout.getvalue()), _stripAnsi(stderr.getvalue())

    def test_buildParserWiresEverySubcommand(self) -> None:
        parser = buildParser()
        for verb, argv, handler in _SUBCOMMANDS:
            with self.subTest(verb):
                parsed = parser.parse_args(argv)
                self.assertEqual(parsed.top_level_command, "registries")
                self.assertEqual(parsed.registries_command, verb)
                self.assertEqual(parsed.runCommand.__name__, handler)
                self.assertEqual(parsed.runCommand.__module__, "lumecode.actgraph.lumectl.registries.parsers")
                self.assertEqual(parsed.commandPath, f"registries {verb}")
                self.assertEqual(parsed.userAgent, lumectlUserAgent())
                # Every global keeps its own default: nothing here overwrote one.
                self.assertIsNone(parsed.cluster_id)
                self.assertIsNone(parsed.namespace)
                self.assertIsNone(parsed.target)
                self.assertEqual(parsed.output, "text")

        created = parser.parse_args(
            [
                "--output",
                "json",
                "--cluster-id",
                "c-1",
                "registries",
                "create",
                "reg",
                "--connection",
                "prod",
                "--region",
                "europe-west1",
                "--no-wait",
            ]
        )
        self.assertEqual(
            (created.registry_name, created.connection, created.region, created.no_wait, created.output),
            ("reg", "prod", "europe-west1", True, "json"),
        )
        self.assertEqual(created.cluster_id, "c-1")
        bare = parser.parse_args(["registries", "create", "reg"])
        self.assertEqual((bare.connection, bare.region, bare.no_wait), (None, None, False))
        deleted = parser.parse_args(["registries", "delete", "reg", "--yes", "--no-wait"])
        self.assertEqual((deleted.registry_name, deleted.yes, deleted.no_wait), ("reg", True, True))
        self.assertEqual(
            (parser.parse_args(["registries", "delete", "reg"]).yes, parser.parse_args(["registries", "delete", "reg"]).no_wait),
            (False, False),
        )
        self.assertEqual(parser.parse_args(["registries", "describe", "reg"]).registry_name, "reg")

    def test_noRegistriesDestRepeatsAGlobalOne(self) -> None:
        parser = buildParser()
        globalDests = {action.dest for action in parser._actions} - {"help", "version", "top_level_command"}
        self.assertEqual(globalDests, _GLOBAL_DESTS)
        registries = parser._subparsers._group_actions[0].choices["registries"]
        verbs = registries._subparsers._group_actions[0].choices
        self.assertEqual(set(verbs), {"list", "describe", "create", "delete"})
        for verb, verbParser in verbs.items():
            with self.subTest(verb):
                dests = {action.dest for action in verbParser._actions} - {"help"}
                logger.info(f"registries {verb} dests: {sorted(dests)}")
                self.assertEqual(dests & _GLOBAL_DESTS, set())

    def test_helpWorksSignedOut(self) -> None:
        for argv in (["registries", "--help"], *([*argv[:2], "--help"] for _verb, argv, _h in _SUBCOMMANDS)):
            with self.subTest(" ".join(argv)):
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout), self.assertRaises(SystemExit) as raised:
                    runCli(argv)
                self.assertEqual(raised.exception.code, 0)
                self.assertIn("usage:", stdout.getvalue())
        self.assertEqual(os.listdir(self._configDir), [])
        self.assertEqual(os.listdir(self._workDir), [])

    def test_everySubcommandSignedOutIsPreconditionAndReadsNothing(self) -> None:
        for verb, argv, _handler in _SUBCOMMANDS:
            with self.subTest(verb):
                stdin = io.StringIO("y\n")
                exitCode, stdout, stderr = self._run(argv, stdin=stdin)
                self.assertEqual(exitCode, 15, stdout)
                self.assertIn(
                    f"[precondition.error] Not signed in to lumesof.dev: no session is stored at {databasePath(os.environ)}",
                    stdout,
                )
                self.assertEqual(stdin.tell(), 0, "stdin was read")
                self.assertEqual(stderr, "")
                self.assertEqual(os.listdir(self._configDir), [])

    def test_anAccessTokenFileIsNeverTheRegistriesCredential(self) -> None:
        # LORe accepts a signed-in user only: an access token file in the
        # environment does not stand in for a session, so signed out it is
        # still the sign-in `15`, and the file is never read.
        tokenFile = Path(self._workDir) / "access-token"
        tokenFile.write_text("header.payload.signature\n", encoding="utf-8")
        os.environ[ACCESS_TOKEN_FILE_ENV_VAR] = str(tokenFile)
        self.addCleanup(os.environ.pop, ACCESS_TOKEN_FILE_ENV_VAR, None)
        for verb, argv, _handler in _SUBCOMMANDS:
            with self.subTest(verb):
                exitCode, stdout, _stderr = self._run(argv, stdin=io.StringIO("y\n"))
                self.assertEqual(exitCode, 15, stdout)
                self.assertIn("[precondition.error] Not signed in to lumesof.dev", stdout)

    def test_anInvalidNameSignedOutIsStillTheGate(self) -> None:
        # The name is checked after the gate: signed out, it is `15`, not `10`.
        exitCode, stdout, _stderr = self._run(["registries", "describe", "Not/A/Name"])
        self.assertEqual(exitCode, 15, stdout)

    def test_corruptSessionIsConfigError(self) -> None:
        databasePath(os.environ).write_text("not a SQLite database", encoding="utf-8")

        exitCode, stdout, _stderr = self._run(["registries", "list"])

        self.assertEqual(exitCode, 11)
        self.assertIn("Could not read the stored session", stdout)
        self.assertIn(str(databasePath(os.environ)), stdout)

    def test_authHostWithoutLoreIsConfigErrorBeforeTheExchange(self) -> None:
        # Port 9 is never connected: the LORe origin is derived, and refused, first.
        writeSession(_session(authUrl="http://127.0.0.1:9"), accountId=_ACCOUNT_ID, environ=os.environ)

        for _verb, argv, _handler in _SUBCOMMANDS:
            with self.subTest(argv[1]):
                stdin = io.StringIO("y\n")
                exitCode, stdout, _stderr = self._run(argv, stdin=stdin)
                self.assertEqual(exitCode, 11, stdout)
                self.assertIn("127.0.0.1:9", stdout)
                self.assertIn("auth.api.", stdout)
                self.assertNotIn("Cannot reach", stdout)
                self.assertEqual(stdin.tell(), 0, "stdin was read")

    def test_theDevDomainFlagPicksWhoseSessionTheGateReads(self) -> None:
        # Only staging's account is stored; its auth host has no LORe origin, so
        # reading it is `11` naming the host, before any request.
        writeSession(
            _session(authUrl="http://127.0.0.1:9"),
            accountId=_ACCOUNT_ID,
            environ=os.environ,
            devDomain="lumesof-staging.dev",
        )

        exitCode, stdout, _stderr = self._run(["--dev-domain", "lumesof-staging.dev", "registries", "list"])
        self.assertEqual(exitCode, 11, stdout)
        self.assertIn("127.0.0.1:9", stdout)

        exitCode, stdout, _stderr = self._run(["registries", "list"])
        self.assertEqual(exitCode, 15, stdout)
        self.assertIn("Not signed in to lumesof.dev", stdout)

    def test_jsonOutputRendersPreconditionAsErrorJson(self) -> None:
        exitCode, stdout, _stderr = self._run(["--output", "json", "registries", "list"])

        self.assertEqual(exitCode, 15)
        payload = json.loads(stdout)
        self.assertEqual(payload["command"], "registries list")
        self.assertIs(payload["success"], False)
        self.assertEqual(payload["error"]["code"], "precondition.error")

    def test_fromProcessUsesTheRealClockAndNoWorkingDirectory(self) -> None:
        io_ = RegistriesIo.fromProcess(userAgent=lumectlUserAgent())
        self.assertIsNone(io_.workingDirectory)
        self.assertEqual(io_.sleep.__name__, "sleep")
        self.assertEqual(io_.monotonic.__name__, "monotonic")


if __name__ == "__main__":
    unittest.main()
