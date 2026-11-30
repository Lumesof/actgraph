"""`lumectl connections` through `runCli`, in process.

The parser wiring, `--help` signed out, and the signed-in gate as the real CLI
reaches it: no session, an expired one, a corrupt one, and one whose auth host
has no gateway to derive. Those cases stop before any request, so nothing
listens or connects. One case, `--purpose` on the wire, runs `create` and
`setup` against `_RecordingGateway`, a real HTTP peer on a Unix socket in the
test's directory.

Each test may `chdir` into its own empty temporary directory (the recording
peer's thread reads no relative path): `setup-script` writes relative to the
process's working directory, and an empty one afterwards shows nothing was
written.
"""

from __future__ import annotations

import base64
import contextlib
import dataclasses
import http.server
import io
import json
import logging
import os
from pathlib import Path
import re
import socketserver
import sys
import tempfile
import threading
import time
from typing import Any
import unittest
from urllib.parse import urlsplit
import uuid

from lumecode.actgraph.lumectl.auth.caller_token_source import ACCESS_TOKEN_FILE_ENV_VAR
from lumecode.actgraph.lumectl.auth.session_store import StoredSession, databasePath, writeSession
from lumecode.actgraph.lumectl.connections import parsers as connections_parsers
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.connections.client import (
    CLOUD_CONNECTIONS_PATH,
    Connection,
    ConnectionGatewayClient,
    gatewayOriginFor,
)
from lumecode.actgraph.lumectl.connections.commands import _details, _resolveTarget
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.local_state.local_state import CONFIG_DIR_ENV_VAR
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

logger = logging.getLogger(__name__)

_MALFORMED_CODE = "LUMESOF-SETUP-v3-NOPE-abc"

# Each subcommand's argv, with the handler and command path it must reach.
_SUBCOMMANDS = (
    ("list", ["connections", "list"], "_runListCommand"),
    ("describe", ["connections", "describe", "x"], "_runDescribeCommand"),
    ("create", ["connections", "create", "x", "--gcp-project", "p-123456", "--purpose", "platform"], "_runCreateCommand"),
    ("setup-script", ["connections", "setup-script", "x"], "_runSetupScriptCommand"),
    ("validate", ["connections", "validate", "x", "--setup-code", _MALFORMED_CODE], "_runValidateCommand"),
    ("delete", ["connections", "delete", "x"], "_runDeleteCommand"),
    ("setup", ["connections", "setup", "x", "--gcp-project", "p-123456", "--purpose", "workload"], "_runSetupCommand"),
)

_AUTH_URL = "https://auth.api.lumesof-staging.dev"
_EMAIL = "person@example.com"
_ACCOUNT_ID = "user:connections-cli-test"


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


def _connection() -> Connection:
    """A real `Connection` as the client parses one."""
    return Connection(
        id=str(uuid.uuid4()),
        customerId=str(uuid.uuid4()),
        displayName="removed-cwd",
        status="PENDING_CUSTOMER_SETUP",
        purpose="PLATFORM",
        projectId="p-removed-cwd",
        serviceAccountEmail="lumesof-abc123@p-removed-cwd.iam.gserviceaccount.com",
        serviceAccountSource="GENERATED",
        serviceAccountLocked=False,
        projectNumber=None,
        lastValidation=None,
    )


def _callerDetails(connection: Connection) -> dict[str, Any]:
    """What `runSetupScript` passes `_resolveTarget`: `_details` of a real client; nothing connects."""
    client = ConnectionGatewayClient(
        gatewayOrigin=gatewayOriginFor(_AUTH_URL),
        tokenSource=UserTokenSource(environ=os.environ, userAgent=lumectlUserAgent()),
    )
    return _details(client, connection)


def _workloadToken() -> str:
    """A workload token's shape; the access-token-file source reads its claims unverified."""
    claims = {
        "sub": f"service:{uuid.uuid4()}",
        "organization_id": str(uuid.uuid4()),
        "email": "etl@org-workloads.lumesof.dev",
        "exp": int(time.time()) + 3600,
    }
    return ".".join(
        base64.urlsafe_b64encode(json.dumps(part).encode("utf-8")).rstrip(b"=").decode("ascii")
        for part in ({"alg": "EdDSA", "typ": "lumesof-service-access+jwt"}, claims)
    ) + ".c2lnbmF0dXJl"


class _RecordingGateway:
    """A real HTTP peer on a Unix socket in place of Connection Gateway.

    The list is empty; a create is recorded and answered `201` with a
    connection of `purpose`; anything else is `404`.
    """

    def __init__(self, socketPath: str) -> None:
        self.bodies: list[dict[str, Any]] = []
        self.purpose = "PLATFORM"
        self._socketPath = socketPath
        peer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if urlsplit(self.path).path == CLOUD_CONNECTIONS_PATH:
                    self._answer(200, [])
                else:
                    self._answer(404, {"detail": "not here"})

            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                peer.bodies.append(body)
                self._answer(201, peer.connection(body))

            def _answer(self, status: int, payload: Any) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: Any) -> None:
                # The default reads `client_address[0]`, which a Unix socket has not.
                logger.info(f"recording gateway: {format % args}")

        self._server = socketserver.ThreadingUnixStreamServer(socketPath, Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def origin(self) -> str:
        return f"unix://{self._socketPath}"

    def connection(self, body: dict[str, Any]) -> dict[str, Any]:
        projectId = body["gcp_config"]["project_id"]
        return {
            "id": str(uuid.uuid4()),
            "customer_id": body["customer_id"],
            "display_name": body["display_name"],
            "status": "PENDING_CUSTOMER_SETUP",
            "purpose": self.purpose,
            "gcp_config": {
                "project_id": projectId,
                "customer_service_account_email": f"lumesof-abc123@{projectId}.iam.gserviceaccount.com",
                "service_account_source": "GENERATED",
                "service_account_locked": False,
                "project_number": None,
            },
            "validation_summary": None,
        }

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=30)


class ConnectionsCliTest(unittest.TestCase):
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
        # `setup --run` looks for `bash` and `gcloud` on `PATH`: an empty
        # directory, so no case here can reach the machine's own `gcloud`.
        emptyBin = tempfile.TemporaryDirectory()
        self.addCleanup(emptyBin.cleanup)
        path = _environ("PATH", emptyBin.name)
        path.__enter__()
        self.addCleanup(path.__exit__, None, None, None)

    def _run(self, argv: list[str], *, stdin: io.StringIO | None = None) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with _stdin(stdin or io.StringIO("")), contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            exitCode = runCli(argv)
        logger.info(f"lumectl {' '.join(argv)} -> {exitCode}: {_stripAnsi(stdout.getvalue()).strip()}")
        return exitCode, _stripAnsi(stdout.getvalue()), _stripAnsi(stderr.getvalue())

    def test_theParsersIoTakesTheAccessTokenFileTheRealParserParsed(self) -> None:
        """`connections.parsers._io`, as every `connections` command builds its io, over
        the real parser's arguments: the io's caller-token source is the file's token,
        though nobody is signed in."""
        claims = {
            "sub": f"service:{uuid.uuid4()}",
            "organization_id": str(uuid.uuid4()),
            "email": "etl@org-workloads.lumesof.dev",
            "exp": int(time.time()) + 3600,
        }
        # A workload token's shape; the source reads its claims unverified, as
        # every caller token's (the gateway verifies it).
        token = ".".join(
            base64.urlsafe_b64encode(json.dumps(part).encode("utf-8")).rstrip(b"=").decode("ascii")
            for part in ({"alg": "EdDSA", "typ": "lumesof-service-access+jwt"}, claims)
        ) + ".c2lnbmF0dXJl"
        with tempfile.TemporaryDirectory() as root, _environ(CONFIG_DIR_ENV_VAR, os.path.join(root, "config")):
            tokenFile = Path(root) / "token"
            tokenFile.write_text(f"{token}\n", encoding="ascii")
            previous = os.environ.pop(ACCESS_TOKEN_FILE_ENV_VAR, None)
            self.addCleanup(lambda: previous is not None and os.environ.__setitem__(ACCESS_TOKEN_FILE_ENV_VAR, previous))
            args = buildParser().parse_args(["--access-token-file", str(tokenFile), "connections", "list"])

            io = connections_parsers._io(args)
            source = io.tokenSourceFactory(io.environ, io.userAgent)
            caller = source.getToken()
            client = io.clientFactory(source)

            self.assertFalse(os.path.exists(os.path.join(root, "config")))
        self.assertEqual(source.kind, "access_token_file")
        self.assertTrue(caller.token == token, "the io's source did not take the file's token")
        self.assertEqual((caller.subject, caller.organizationId), (claims["sub"], claims["organization_id"]))
        # No session to derive the gateway from: the dev domain's.
        self.assertEqual(client.gatewayOrigin, "https://conngw.api.lumesof.dev")

    def test_buildParserWiresEverySubcommand(self) -> None:
        parser = buildParser()
        for verb, argv, handler in _SUBCOMMANDS:
            with self.subTest(verb):
                parsed = parser.parse_args(argv)
                self.assertEqual(parsed.top_level_command, "connections")
                self.assertEqual(parsed.connections_command, verb)
                self.assertEqual(parsed.runCommand.__name__, handler)
                self.assertEqual(parsed.runCommand.__module__, "lumecode.actgraph.lumectl.connections.parsers")
                self.assertEqual(parsed.commandPath, f"connections {verb}")
                self.assertEqual(parsed.userAgent, lumectlUserAgent())

        created = parser.parse_args(
            [
                "connections",
                "create",
                "n",
                "--gcp-project",
                "p-1",
                "--purpose",
                "workload",
                "--region",
                "us-east1",
                "--region",
                "eu-west1",
            ]
        )
        self.assertEqual(
            (created.name, created.gcp_project, created.purpose, created.region),
            ("n", "p-1", "workload", ["us-east1", "eu-west1"]),
        )
        self.assertIsNone(
            parser.parse_args(["connections", "create", "n", "--gcp-project", "p-1", "--purpose", "platform"]).region
        )
        self.assertIsNone(parser.parse_args(["connections", "list"]).purpose)
        self.assertEqual(parser.parse_args(["connections", "list", "--purpose", "workload"]).purpose, "workload")
        # `-o` must not overwrite the global `--output` mode.
        saved = parser.parse_args(["--output", "json", "connections", "setup-script", "n", "-o", "s.sh"])
        self.assertEqual((saved.output, saved.output_path), ("json", "s.sh"))
        self.assertIsNone(parser.parse_args(["connections", "setup-script", "n"]).output_path)
        self.assertIsNone(parser.parse_args(["connections", "validate", "n"]).setup_code)
        self.assertFalse(parser.parse_args(["connections", "delete", "n"]).yes)
        self.assertTrue(parser.parse_args(["connections", "delete", "n", "--yes"]).yes)
        setup = parser.parse_args(
            [
                "--output",
                "json",
                "connections",
                "setup",
                "n",
                "--gcp-project",
                "p-1",
                "--purpose",
                "platform",
                "--region",
                "us-east1",
                "--region",
                "eu-west1",
                "-o",
                "s.sh",
                "--run",
                "--yes",
            ]
        )
        self.assertEqual(
            (
                setup.name,
                setup.gcp_project,
                setup.purpose,
                setup.region,
                setup.output,
                setup.output_path,
                setup.run,
                setup.yes,
            ),
            ("n", "p-1", "platform", ["us-east1", "eu-west1"], "json", "s.sh", True, True),
        )
        bare = parser.parse_args(["connections", "setup", "n", "--gcp-project", "p-1", "--purpose", "workload"])
        self.assertEqual((bare.region, bare.output_path, bare.run, bare.yes), (None, None, False, False))

    def test_helpWorksSignedOut(self) -> None:
        for argv in (["connections", "--help"], *([*argv[:2], "--help"] for _verb, argv, _h in _SUBCOMMANDS)):
            with self.subTest(" ".join(argv)):
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout), self.assertRaises(SystemExit) as raised:
                    runCli(argv)
                self.assertEqual(raised.exception.code, 0)
                self.assertIn("usage:", stdout.getvalue())
        self.assertEqual(os.listdir(self._configDir), [])
        self.assertEqual(os.listdir(self._workDir), [])

    def test_connectionsHelpCarriesTheSetupHowTo(self) -> None:
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout), self.assertRaises(SystemExit) as raised:
            runCli(["connections", "--help"])
        text = _stripAnsi(stdout.getvalue())
        logger.info(f"lumectl connections --help:\n{text}")
        self.assertEqual(raised.exception.code, 0)
        self.assertIn("Set up a connection for a GCP project:", text)
        # Kept as written: the steps' line breaks and indentation survive.
        self.assertIn("  1. Sign in to Lumesof:\n       lumectl auth login --email <you>\n", text)
        self.assertIn("       gcloud auth login\n", text)
        self.assertIn(
            "       lumectl connections setup <name> --gcp-project <project-id> --purpose platform|workload\n", text
        )
        self.assertIn("       bash ./lumesof-setup-<connection-id>.sh\n", text)
        self.assertIn("Paste the last line the script prints (LUMESOF-SETUP-...)", text)
        self.assertIn(
            "  lumectl connections setup <name> --gcp-project <project-id> --purpose platform|workload --run\n", text
        )
        self.assertEqual(os.listdir(self._configDir), [])

    def test_setupYesWithoutRunIsValidationError(self) -> None:
        exitCode, stdout, stderr = self._run(
            ["connections", "setup", "x", "--gcp-project", "p-123456", "--purpose", "platform", "--yes"]
        )

        self.assertEqual(exitCode, 10, stdout)
        self.assertIn("[validation.error] --yes applies only to --run.", stdout)
        self.assertEqual(stderr, "")
        self.assertEqual(os.listdir(self._workDir), [])

    def test_setupRunSignedOutIsPrecondition(self) -> None:
        stdin = io.StringIO("y\n")
        exitCode, stdout, stderr = self._run(
            ["connections", "setup", "x", "--gcp-project", "p-123456", "--purpose", "platform", "--run"], stdin=stdin
        )

        self.assertEqual(exitCode, 15, stdout)
        self.assertIn("Not signed in to lumesof.dev: no session is stored at", stdout)
        self.assertEqual(stdin.tell(), 0, "stdin was read")
        self.assertEqual(stderr, "")
        self.assertEqual(os.listdir(self._workDir), [])

    def test_everySubcommandSignedOutIsPreconditionAndWritesNothing(self) -> None:
        for verb, argv, _handler in _SUBCOMMANDS:
            with self.subTest(verb):
                stdin = io.StringIO("y\n")
                exitCode, stdout, stderr = self._run(argv, stdin=stdin)
                # validate's malformed code is never checked before the gate (`10`).
                self.assertEqual(exitCode, 15, stdout)
                self.assertIn(f"[precondition.error] Not signed in to lumesof.dev: no session is stored at {databasePath(os.environ)}", stdout)
                self.assertEqual(os.listdir(self._workDir), [])
                self.assertEqual(os.listdir(self._configDir), [])
                self.assertEqual(stdin.tell(), 0, "stdin was read")
                self.assertEqual(stderr, "")

    def test_expiredSessionNamesTheSignInCommand(self) -> None:
        writeSession(_session(expiresAtUnix=int(time.time()) - 60), accountId=_ACCOUNT_ID, environ=os.environ)

        exitCode, stdout, _stderr = self._run(["connections", "list"])

        self.assertEqual(exitCode, 15)
        self.assertIn(f"The stored session for {_EMAIL} has expired.", stdout)
        self.assertIn(f"`lumectl auth login --auth-url {_AUTH_URL} --email {_EMAIL}`", stdout)

    def test_corruptSessionIsConfigError(self) -> None:
        databasePath(os.environ).write_text("not a SQLite database", encoding="utf-8")

        exitCode, stdout, _stderr = self._run(["connections", "describe", "x"])

        self.assertEqual(exitCode, 11)
        self.assertIn("Could not read the stored session", stdout)
        self.assertIn(str(databasePath(os.environ)), stdout)

    def test_authHostWithoutGatewayIsConfigErrorBeforeTheExchange(self) -> None:
        # Port 9 is never connected: the origin is derived, and refused, first.
        writeSession(_session(authUrl="http://127.0.0.1:9"), accountId=_ACCOUNT_ID, environ=os.environ)

        exitCode, stdout, _stderr = self._run(["connections", "list"])

        self.assertEqual(exitCode, 11, stdout)
        self.assertIn("127.0.0.1:9", stdout)
        self.assertIn("auth.api.", stdout)
        self.assertNotIn("Cannot reach", stdout)

    @contextlib.contextmanager
    def _inRemovedDirectory(self):
        """The process's working directory, removed under it; `self._workDir` again afterwards."""
        removed = self._workDir / "removed"
        removed.mkdir()
        os.chdir(removed)
        try:
            removed.rmdir()
            with self.assertRaises(FileNotFoundError):
                os.getcwd()
            yield
        finally:
            os.chdir(self._workDir)

    def test_listFromARemovedDirectoryReachesTheGate(self) -> None:
        # Signed out: the gate answers, not a traceback from reading the directory.
        with self._inRemovedDirectory():
            exitCode, stdout, _stderr = self._run(["connections", "list"])

        self.assertEqual(exitCode, 15, stdout)
        self.assertIn("Not signed in", stdout)

    def test_resolveTargetWithoutAWorkingDirectoryIsConfigError(self) -> None:
        connection = _connection()
        details = _callerDetails(connection)
        absolute = str(self._workDir / "absolute.sh")
        with self._inRemovedDirectory():
            with self.assertRaises(LumeCliError) as raised:
                _resolveTarget(None, None, connection, details=details)
            relativeError = None
            try:
                _resolveTarget(None, "relative.sh", connection, details=details)
            except LumeCliError as exc:
                relativeError = exc
            # An absolute `-o` needs no working directory.
            resolved = _resolveTarget(None, absolute, connection, details=details)

        error = raised.exception
        logger.info(f"lumectl error: exit={int(error.exitCode)} message={error.message!r}")
        self.assertEqual(error.exitCode, ExitCode.configError)
        self.assertEqual(error.message, "The current directory no longer exists; pass -o with an absolute path.")
        self.assertIsNone(error.__context__)
        self.assertEqual(error.details, details)
        self.assertEqual(error.details["gateway_origin"], "https://conngw.api.lumesof-staging.dev")
        self.assertIsNotNone(relativeError)
        self.assertEqual(relativeError.exitCode, ExitCode.configError)
        self.assertEqual(relativeError.details, details)
        self.assertEqual(resolved, Path(absolute))
        self.assertEqual(
            _resolveTarget(self._workDir, None, connection, details=details),
            self._workDir / f"lumesof-setup-{connection.id}.sh",
        )

    def test_resolveTargetWithoutAWorkingDirectoryJoinsTheProcessOne(self) -> None:
        """`fromProcess` leaves the working directory `None`: every real `setup-script` without an absolute `-o`."""
        connection = _connection()
        details = _callerDetails(connection)
        # setUp `chdir`ed into a fresh, empty, existing directory.
        self.assertEqual(Path.cwd(), self._workDir.resolve())
        self.assertEqual(os.listdir(Path.cwd()), [])

        defaultTarget = _resolveTarget(None, None, connection, details=details)
        relativeTarget = _resolveTarget(None, "relative.sh", connection, details=details)
        logger.info(f"Resolved without a working directory: {defaultTarget}, {relativeTarget}")

        self.assertEqual(defaultTarget, Path.cwd() / f"lumesof-setup-{connection.id}.sh")
        self.assertEqual(relativeTarget, Path.cwd() / "relative.sh")
        self.assertEqual(os.listdir(Path.cwd()), [], "resolving wrote something")

    def test_createWithoutGcpProjectIsUsageError(self) -> None:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            runCli(["connections", "create", "x", "--purpose", "platform"])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("--gcp-project", stderr.getvalue())

    def test_createAndSetupWithoutPurposeAreUsageErrors(self) -> None:
        for verb in ("create", "setup"):
            for purposeArgs, missing in (
                ([], "the following arguments are required: --purpose"),
                (["--purpose", "PLATFORM"], "invalid choice: 'PLATFORM'"),
            ):
                with self.subTest(verb=verb, purposeArgs=purposeArgs):
                    stderr = io.StringIO()
                    stdin = io.StringIO("y\n")
                    with _stdin(stdin), contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                        runCli(["connections", verb, "x", "--gcp-project", "p-123456", *purposeArgs])
                    logger.info(f"connections {verb} {purposeArgs}: {stderr.getvalue().strip()}")
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn(missing, stderr.getvalue())
                    self.assertEqual(stdin.tell(), 0, "stdin was read")
                    self.assertEqual(os.listdir(self._workDir), [])
                    self.assertEqual(os.listdir(self._configDir), [])

    def test_purposeReachesTheGatewayFromTheCommandLine(self) -> None:
        """`runCli` end to end -- the real parser, handler, command, token source and client -- against a
        recording peer on a Unix socket; only the gateway origin differs from lumectl's own io."""
        peer = _RecordingGateway(str(self._workDir / "gateway.sock"))
        peer.start()
        self.addCleanup(peer.stop)
        tokenFile = self._workDir / "token"
        tokenFile.write_text(f"{_workloadToken()}\n", encoding="ascii")
        realIo = connections_parsers._io

        def gatewayIo(args):
            return dataclasses.replace(
                realIo(args),
                clientFactory=lambda source: ConnectionGatewayClient(gatewayOrigin=peer.origin, tokenSource=source),
            )

        connections_parsers._io = gatewayIo
        self.addCleanup(setattr, connections_parsers, "_io", realIo)

        for verb, value, expected in (
            ("create", "platform", "PLATFORM"),
            ("create", "workload", "WORKLOAD"),
            ("setup", "platform", "PLATFORM"),
            ("setup", "workload", "WORKLOAD"),
        ):
            with self.subTest(verb=verb, purpose=value):
                peer.bodies.clear()
                peer.purpose = expected
                exitCode, stdout, _stderr = self._run(
                    [
                        "--access-token-file",
                        str(tokenFile),
                        "connections",
                        verb,
                        "x",
                        "--gcp-project",
                        "p-123456",
                        "--purpose",
                        value,
                    ]
                )
                # `create` succeeds; `setup` stops at the setup script the peer does not have.
                self.assertEqual(exitCode, 0 if verb == "create" else 15, stdout)
                self.assertEqual(len(peer.bodies), 1, peer.bodies)
                self.assertEqual(peer.bodies[0]["purpose"], expected)
                self.assertEqual(peer.bodies[0]["gcp_config"]["project_id"], "p-123456")
                if verb == "create":
                    self.assertIn(f"Purpose: {expected}", stdout)

    def test_jsonOutputRendersPreconditionAsErrorJson(self) -> None:
        exitCode, stdout, _stderr = self._run(["--output", "json", "connections", "list"])

        self.assertEqual(exitCode, 15)
        payload = json.loads(stdout)
        self.assertEqual(payload["command"], "connections list")
        self.assertIs(payload["success"], False)
        self.assertEqual(payload["error"]["code"], "precondition.error")
        self.assertIn("Not signed in", payload["error"]["message"])


if __name__ == "__main__":
    runTests()
