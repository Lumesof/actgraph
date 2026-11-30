from __future__ import annotations

import asyncio
import base64
import contextlib
import fcntl
import io
import json
import logging
import os
import platform
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from lumecode.actgraph.lumectl.auth.session_store import StoredSession, writeSession, writeWorkloadAccount
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.environments import (
    DEFAULT_DEV_DOMAIN,
    DEV_DOMAIN_ENV_VAR,
    resolveDevDomain,
)
from lumecode.actgraph.lumectl.core.errors import LumeCliError
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.core.version import VERSION
from lumecode.actgraph.lumectl.lumectl_main import main as lumectlMain
from lumecode.actgraph.lumectl.jobs.capability_token import signedInUserToken
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.local_state.local_state import CONFIG_DIR_ENV_VAR, LocalStateStore
from lumecode.actgraph.lumectl.requests.submit_sync import (
    _async_fileRequests,
    _async_streamLines,
    _FileProgress,
    _LineSplitter,
    _parsePayloadsLine,
    _pathLines,
)
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


# What `buildUserAgent` keeps unchanged in each `User-Agent` part
# (`auth/user_agent.py`); outside it, `buildUserAgent` rewrites the part and the
# literal below would not hold.
_VERSION_PART = re.compile(r"[0-9A-Za-z.+_-]{1,32}")
_PLATFORM_PART = re.compile(r"[0-9A-Za-z_.-]{1,32}")


class CliParserTest(unittest.TestCase):
    def setUp(self) -> None:
        self._parser = buildParser()

    def test_parseClustersCommands(self) -> None:
        commandPaths = [
            ["clusters", "create", "--provider", "local"],
            [
                "clusters",
                "create",
                "--provider",
                "kubeconfig",
                "--context",
                "minikube",
                "--public-host",
                "127.0.0.1",
            ],
            ["clusters", "redeploy", "dev"],
            ["clusters", "delete", "prod-a", "--provider", "gke"],
            ["clusters", "list"],
            ["clusters", "print-launch-command", "--provider", "gke"],
            ["clusters", "reconcile-host-routing", "--provider", "local"],
        ]

        for command in commandPaths:
            with self.subTest(command=command):
                parsed = self._parser.parse_args(command)
                self.assertEqual(parsed.top_level_command, "clusters")
                self.assertTrue(hasattr(parsed, "runCommand"))

    def test_parseTargetOverride(self) -> None:
        parsed = self._parser.parse_args(
            ["--target", "192.168.49.2", "jobs", "submit", "--dag-file", "/tmp/dag.json", "--app-id", "demo.app"]
        )
        self.assertEqual(parsed.target, "192.168.49.2")

    def test_parseFlowServerOverride(self) -> None:
        parsed = self._parser.parse_args(
            ["--flow-server", "tcp://10.0.0.1:50070", "jobs", "submit", "--dag-file", "/tmp/dag.json", "--app-id", "demo.app"]
        )
        self.assertEqual(parsed.flow_server, "tcp://10.0.0.1:50070")

    def test_parseJobSubmit(self) -> None:
        parsed = self._parser.parse_args(["jobs", "submit", "--dag-file", "/tmp/dag.json", "--app-id", "demo.app"])
        self.assertEqual(parsed.top_level_command, "jobs")
        self.assertEqual(parsed.job_command, "submit")
        self.assertEqual(parsed.app_id, "demo.app")
        self.assertTrue(hasattr(parsed, "runCommand"))

    def test_parseJobSubmitRequiresAppId(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(SystemExit):
                self._parser.parse_args(["jobs", "submit", "--dag-file", "/tmp/dag.json"])
        self.assertIn("--app-id", stderr.getvalue())

    def test_parseJobSubmitRefusesTheRemovedNodePool(self) -> None:
        # A job names no node pool (cluster shapes design §9).
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            with self.assertRaises(SystemExit):
                self._parser.parse_args(
                    ["jobs", "submit", "--dag-file", "/tmp/dag.json", "--app-id", "demo.app",
                     "--node-pool", "team-a"]
                )
        self.assertIn("--node-pool", stderr.getvalue())
        parsed = self._parser.parse_args(["jobs", "submit", "--dag-file", "/tmp/dag.json", "--app-id", "demo.app"])
        self.assertFalse(hasattr(parsed, "node_pool"))

    def test_parseJobList(self) -> None:
        parsed = self._parser.parse_args(["jobs", "list"])
        self.assertEqual(parsed.top_level_command, "jobs")
        self.assertEqual(parsed.job_command, "list")
        self.assertFalse(parsed.all)
        self.assertTrue(hasattr(parsed, "runCommand"))

    def test_parseJobListAll(self) -> None:
        parsed = self._parser.parse_args(["jobs", "list", "--all"])
        self.assertEqual(parsed.top_level_command, "jobs")
        self.assertEqual(parsed.job_command, "list")
        self.assertTrue(parsed.all)
        self.assertTrue(hasattr(parsed, "runCommand"))

    def test_parseJobDelete(self) -> None:
        parsed = self._parser.parse_args(
            ["jobs", "delete", "--job-id", "11111111-1111-1111-1111-111111111111"]
        )
        self.assertEqual(parsed.top_level_command, "jobs")
        self.assertEqual(parsed.job_command, "delete")
        self.assertEqual(parsed.job_id, "11111111-1111-1111-1111-111111111111")
        self.assertTrue(hasattr(parsed, "runCommand"))

    def test_profileFlagIsParsed(self) -> None:
        parsed = self._parser.parse_args(["--profile", "staging", "jobs", "submit", "--dag-file", "/tmp/dag.json", "--app-id", "demo.app"])
        self.assertEqual(parsed.profile, "staging")

    def test_parseSubmitSync(self) -> None:
        parsed = self._parser.parse_args(
            [
                "requests",
                "submit-sync",
                "--app-id",
                "app.example",
                "--payload",
                "{}",
                "--payload-type-url",
                "type.googleapis.com/lumecode.lumeflow.runtime.v1.NumberMessage",
            ]
        )
        self.assertEqual(parsed.top_level_command, "requests")
        self.assertEqual(parsed.requests_command, "submit-sync")
        self.assertTrue(hasattr(parsed, "runCommand"))

    def test_parseAuthLogin(self) -> None:
        parsed = self._parser.parse_args(["auth", "login", "--email", "person@example.com"])
        self.assertEqual(parsed.top_level_command, "auth")
        self.assertEqual(parsed.auth_command, "login")
        self.assertEqual(parsed.email, "person@example.com")
        # Derived from the dev domain when the command runs.
        self.assertIsNone(parsed.auth_url)
        self.assertIsNone(parsed.dev_domain)
        self.assertIsNone(parsed.app_url)
        self.assertFalse(parsed.no_browser)
        self.assertEqual(parsed.runCommand.__name__, "_runLoginCommand")

    def test_lumectlUserAgentIsThisBuildOnThisMachine(self) -> None:
        parts = (VERSION, platform.system(), platform.machine())
        if not (
            _VERSION_PART.fullmatch(VERSION)
            and _PLATFORM_PART.fullmatch(platform.system())
            and _PLATFORM_PART.fullmatch(platform.machine())
        ):
            self.skipTest(f"{parts} is outside buildUserAgent's alphabet; it rewrites it")
        self.assertEqual(
            lumectlUserAgent(),
            f"lumectl/{VERSION} ({platform.system()} {platform.machine()})",
        )

    def test_buildParserWiresTheUserAgentIntoAuthLogin(self) -> None:
        parsed = self._parser.parse_args(["auth", "login", "--email", "person@example.com"])
        self.assertEqual(parsed.runCommand.__name__, "_runLoginCommand")
        self.assertEqual(parsed.userAgent, lumectlUserAgent())

    def test_parseAuthLoginFlags(self) -> None:
        parsed = self._parser.parse_args(
            [
                "auth",
                "login",
                "--email",
                "person@example.com",
                "--auth-url",
                "https://auth.api.lumesof-staging.dev",
                "--app-url",
                "https://app.lumesof-staging.dev",
                "--no-browser",
            ]
        )
        self.assertEqual(parsed.auth_url, "https://auth.api.lumesof-staging.dev")
        self.assertEqual(parsed.app_url, "https://app.lumesof-staging.dev")
        self.assertTrue(parsed.no_browser)

    def test_parseAuthLoginRequiresEmail(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self._parser.parse_args(["auth", "login"])

    def test_parseAuthLoginWithACredFile(self) -> None:
        parsed = self._parser.parse_args(["auth", "login", "--cred-file", "ci.json"])
        self.assertEqual(parsed.cred_file, "ci.json")
        self.assertIsNone(parsed.email)
        self.assertEqual(parsed.runCommand.__name__, "_runLoginCommand")

    def test_parseAuthLoginRefusesAnEmailAndACredFileTogether(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self._parser.parse_args(["auth", "login", "--email", "a@example.com", "--cred-file", "ci.json"])

    def test_runCliAuthLoginRefusesBrowserFlagsWithACredFile(self) -> None:
        stdout = io.StringIO()
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            with contextlib.redirect_stdout(stdout):
                exitCode = runCli(["auth", "login", "--cred-file", "ci.json", "--no-browser"])
            self.assertEqual(os.listdir(configDir), [])
        self.assertEqual(exitCode, 10, stdout.getvalue())
        self.assertIn("--no-browser applies to a browser sign-in", stdout.getvalue())

    def test_parseAccessTokenFileIsGlobal(self) -> None:
        parsed = self._parser.parse_args(["--access-token-file", "/run/token", "auth", "list"])
        self.assertEqual(parsed.access_token_file, "/run/token")
        self.assertIsNone(self._parser.parse_args(["auth", "list"]).access_token_file)

    def test_parseExternalTokenAndWorkloadIdentityAreGlobal(self) -> None:
        identity = "6f1d2c3b-4a5e-4f60-8172-839405a6b7c8"
        parsed = self._parser.parse_args(
            ["--external-token", "-", "--workload-identity", identity, "iam", "federation-grants", "list"]
        )
        self.assertEqual((parsed.external_token, parsed.workload_identity_selector), ("-", identity))
        # The subcommand's own --workload-identity (a name or service: principal) is another value.
        grant = self._parser.parse_args([
            "--workload-identity", identity, "iam", "federation-grants", "create", "--workload-identity", "deployer",
            "--issuer", "https://token.actions.githubusercontent.com", "--subject", "repo:acme/app",
        ])
        self.assertEqual((grant.workload_identity_selector, grant.workload_identity), (identity, "deployer"))
        login = self._parser.parse_args(
            ["auth", "login", "--cred-file", "ci.json", "--workload-identity", f"service:{identity}"]
        )
        self.assertEqual(login.workload_identity_selector, f"service:{identity}")

    def _runRefused(self, argv: list[str], environ: dict[str, str] | None = None) -> tuple[int, str]:
        stdout = io.StringIO()
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            previous = {name: os.environ.get(name) for name in (environ or {})}
            os.environ.update(environ or {})
            try:
                with contextlib.redirect_stdout(stdout):
                    exitCode = runCli(argv)
            finally:
                for name, value in previous.items():
                    if value is None:
                        os.environ.pop(name, None)
                    else:
                        os.environ[name] = value
            self.assertFalse(os.path.exists(os.path.join(configDir, "lumectl.db")), "nothing is stored")
        return exitCode, _stripAnsi(stdout.getvalue())

    def test_runCliRefusesAnExternalTokenGivenOnTheCommandLine(self) -> None:
        # A JWT as the flag's value would sit in shell history and the process list.
        token = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJyZXBvOmFjbWUvYXBwIn0.c2lnbmF0dXJl"
        exitCode, out = self._runRefused(
            ["--external-token", token, "--workload-identity", "6f1d2c3b-4a5e-4f60-8172-839405a6b7c8",
             "iam", "federation-grants", "list"]
        )
        self.assertEqual(exitCode, 10, out)
        self.assertIn("never the token itself", out)
        self.assertIn("--external-token -", out)
        self.assertNotIn(token, out)

    def test_runCliRefusesARealSizeTokenOnTheCommandLineWithoutATraceback(self) -> None:
        # A realistic JWT: over 1,000 characters, one segment past the 255 a
        # file name may have, so asking whether it is a file fails in the OS.
        payload = base64.urlsafe_b64encode(json.dumps({"sub": "repo:acme/app", "pad": "x" * 600}).encode()).rstrip(b"=")
        token = f"eyJhbGciOiJSUzI1NiJ9.{payload.decode()}.{'s' * 342}"
        self.assertGreater(len(token), 1000)
        self.assertGreater(max(len(part) for part in token.split(".")), 255)
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            exitCode, out = self._runRefused(
                ["--external-token", token, "--workload-identity", "6f1d2c3b-4a5e-4f60-8172-839405a6b7c8",
                 "iam", "federation-grants", "list"]
            )
        self.assertEqual(exitCode, 10, out)
        self.assertIn("never the token itself", out)
        for stream in (out, stderr.getvalue()):
            self.assertNotIn(token, stream)
            self.assertNotIn(payload.decode(), stream)
            self.assertNotIn("Traceback", stream)

    def test_runCliRefusesAPromptWhenTheTokenIsOnStdin(self) -> None:
        exitCode, out = self._runRefused(
            ["--external-token", "-", "--workload-identity", "6f1d2c3b-4a5e-4f60-8172-839405a6b7c8",
             "iam", "workload-identities", "delete", "ci-runner"]
        )
        self.assertEqual(exitCode, 10, out)
        self.assertIn("--yes", out)
        self.assertIn("a file holding the token", out)

    def test_identityApiUrlRefusesPlainHttpOffLoopback(self) -> None:
        # `clusters list` builds Cluster Manager's caller source from argv; the
        # override is an origin, plain http only on loopback, checked before any
        # sign-in state is read or any request is made.
        exitCode, out = self._runRefused(["--identity-api-url", "http://example.com", "clusters", "list"])
        self.assertEqual(exitCode, 10, out)
        self.assertIn("--identity-api-url must use https", out)
        self.assertIn("http://example.com", out)

    def test_identityApiUrlBlankIsAbsentAtIamAndJobsAlike(self) -> None:
        # A whitespace-only value is no override at every site: the command goes
        # on to its own refusal (no account signed in), never the flag's.
        exitCode, out = self._runRefused(["--identity-api-url", "  ", "iam", "federation-grants", "list"])
        self.assertNotEqual(exitCode, 0, out)
        self.assertNotIn("--identity-api-url", out)
        self.assertIn("Not signed in", out)
        # The launch mint's caller source, from the same argv shape.
        args = buildParser().parse_args(
            ["--identity-api-url", "  ", "jobs", "submit", "--app-id", "a", "--dag-file", "d.json"]
        )
        with tempfile.TemporaryDirectory() as configDir:
            with self.assertRaises(LumeCliError) as refused:
                signedInUserToken(args, environ={CONFIG_DIR_ENV_VAR: configDir})
        self.assertNotIn("--identity-api-url", refused.exception.message)
        self.assertIn("Not signed in", refused.exception.message)

    def test_runCliRefusesTheFederatedOptionsWhereTheyCannotApply(self) -> None:
        identity = "6f1d2c3b-4a5e-4f60-8172-839405a6b7c8"
        for label, argv, environ in (
            ("an external token with no target identity", ["--external-token", "-", "iam", "federation-grants", "list"], {}),
            ("a target identity alone, no federated account",
             ["--workload-identity", identity, "iam", "federation-grants", "list"], {}),
            ("the identity variable alone", ["iam", "federation-grants", "list"], {"LUMECTL_WORKLOAD_IDENTITY": identity}),
            ("an identity that is no UUID", ["--external-token", "-", "--workload-identity", "deployer",
                                             "iam", "federation-grants", "list"], {}),
            ("an external token beside an access token file",
             ["--external-token", "-", "--workload-identity", identity, "--access-token-file", "/nonexistent",
              "iam", "federation-grants", "list"], {}),
        ):
            with self.subTest(label):
                exitCode, out = self._runRefused(argv, environ)
                self.assertEqual(exitCode, 10, out)

    def test_runCliAuthListShowsAWorkloadWithoutSessionColumns(self) -> None:
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            writeWorkloadAccount(
                accountId="service:6f1d2c3b-4a5e-4f60-8172-839405a6b7c8",
                displayEmail="ci@org-workloads.lumesof.dev",
                kind="workload_key",
                credentialConfig={"cred_file": "/keys/ci.json"},
                environ=os.environ,
                devDomain="lumesof.dev",
            )
            jsonStdout = io.StringIO()
            with contextlib.redirect_stdout(jsonStdout):
                jsonExitCode = runCli(["--output", "json", "auth", "list"])
            textStdout = io.StringIO()
            with contextlib.redirect_stdout(textStdout):
                textExitCode = runCli(["auth", "list"])
            printStdout = io.StringIO()
            with contextlib.redirect_stdout(printStdout):
                printExitCode = runCli(["auth", "print-session"])

        self.assertEqual((jsonExitCode, textExitCode), (0, 0), textStdout.getvalue())
        self.assertEqual(
            json.loads(jsonStdout.getvalue())["data"]["accounts"],
            [
                {
                    "dev_domain": "lumesof.dev",
                    "kind": "workload",
                    "account_id": "service:6f1d2c3b-4a5e-4f60-8172-839405a6b7c8",
                    "display_email": "ci@org-workloads.lumesof.dev",
                    "auth_url": None,
                    "active": True,
                    "expired": False,
                    "expires_at_unix": None,
                    "current_dev_domain": True,
                }
            ],
        )
        lines = _stripAnsi(textStdout.getvalue()).splitlines()
        self.assertEqual(
            lines[2].split(),
            [
                "*",
                "lumesof.dev",
                "workload",
                "ci@org-workloads.lumesof.dev",
                "yes",
                "-",
                "-",
                "-",
                "service:6f1d2c3b-4a5e-4f60-8172-839405a6b7c8",
            ],
        )
        # A workload has no session: print-session refuses it, printing no cookie line.
        self.assertEqual(printExitCode, 15, printStdout.getvalue())
        self.assertIn("is a workload (workload_key): it has no session to print", printStdout.getvalue())

    def test_runCliAuthListUpgradesAVersionOneDatabaseWhoseAccountsAreUsers(self) -> None:
        # A `lumectl.db` exactly as a lumectl before workload accounts left it
        # (schema version 1), with one signed-in user.
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            connection = sqlite3.connect(os.path.join(configDir, "lumectl.db"), isolation_level=None)
            try:
                for statement in local_state._SCHEMA_STEPS[0]:
                    connection.execute(statement)
                connection.execute(
                    "INSERT INTO tab_accounts (account_id, dev_domain, auth_url, display_email, cookie_name, "
                    "session_cookie, expires_at_unix, is_active, created_at) VALUES ('user:old', 'lumesof.dev', "
                    "'https://auth.api.lumesof.dev', 'old@example.com', 'actgraph_session', 'v1.old.secret', "
                    "4000000000, 1, 1)"
                )
                connection.execute("PRAGMA user_version=1")
            finally:
                connection.close()
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exitCode = runCli(["--output", "json", "auth", "list"])
            connection = sqlite3.connect(os.path.join(configDir, "lumectl.db"))
            try:
                version = connection.execute("PRAGMA user_version").fetchone()[0]
            finally:
                connection.close()

        self.assertEqual(exitCode, 0, stdout.getvalue())
        self.assertEqual(version, local_state.SCHEMA_VERSION)
        (account,) = json.loads(stdout.getvalue())["data"]["accounts"]
        self.assertEqual((account["account_id"], account["kind"], account["expired"]), ("user:old", "user", False))
        self.assertNotIn("v1.old.secret", stdout.getvalue())

    def test_parseIamCommands(self) -> None:
        keyCreate = self._parser.parse_args(
            ["iam", "workload-identities", "keys", "create", "ci-runner", "--key-file", "ci.json"]
        )
        self.assertEqual(
            (keyCreate.workload_identity, keyCreate.key_file, keyCreate.lifetime_days, keyCreate.force),
            ("ci-runner", "ci.json", 180, False),
        )
        self.assertEqual(keyCreate.commandPath, "iam workload-identities keys create")
        self.assertEqual(keyCreate.runCommand.__name__, "_keysCreate")
        grant = self._parser.parse_args([
            "iam", "federation-grants", "create", "--workload-identity", "ci-runner",
            "--issuer", "https://token.actions.githubusercontent.com", "--subject", "repo:acme/app",
        ])
        self.assertEqual((grant.workload_identity, grant.description), ("ci-runner", None))
        listing = self._parser.parse_args(["iam", "workload-identities", "list", "--include-deleted"])
        self.assertTrue(listing.include_deleted)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self._parser.parse_args(["iam", "workload-identities", "keys", "create", "ci-runner"])

    def test_iamKeysHelpPointsToFederationFirst(self) -> None:
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout), self.assertRaises(SystemExit):
            self._parser.parse_args(["iam", "workload-identities", "keys", "--help"])
        helpText = " ".join(stdout.getvalue().split())
        self.assertIn("Prefer federation", helpText)
        self.assertIn("lumectl iam federation-grants create", helpText)

    def test_parseAuthPrintSession(self) -> None:
        parsed = self._parser.parse_args(["auth", "print-session"])
        self.assertEqual(parsed.top_level_command, "auth")
        self.assertEqual(parsed.auth_command, "print-session")
        self.assertIsNone(parsed.auth_url)
        self.assertEqual(parsed.runCommand.__name__, "_runPrintSessionCommand")

    def test_parseAuthList(self) -> None:
        parsed = self._parser.parse_args(["auth", "list"])
        self.assertEqual(parsed.top_level_command, "auth")
        self.assertEqual(parsed.auth_command, "list")
        self.assertEqual(parsed.commandPath, "auth list")
        self.assertEqual(parsed.runCommand.__name__, "_runListCommand")

    def test_runCliAuthListShowsEveryDevDomainActiveAndExpiredWithoutCookies(self) -> None:
        # Through the real store: production has an older valid account and a
        # newer active one whose session has expired; staging one active
        # valid account. Staging is the current dev domain.
        cookies = ("v1.prod-old.secret", "v1.prod-new.secret", "v1.staging.secret")
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            for devDomain, accountId, email, cookie, expiresAtUnix in (
                ("lumesof.dev", "user:prod-old", "old@example.com", cookies[0], 4_000_000_000),
                ("lumesof.dev", "user:prod-new", "new@example.com", cookies[1], 1_000_000_000),
                ("lumesof-staging.dev", "user:staging", "stage@example.com", cookies[2], 4_000_000_000),
            ):
                writeSession(
                    StoredSession(
                        authUrl=f"https://auth.api.{devDomain}",
                        cookieName="actgraph_session",
                        sessionCookie=cookie,
                        expiresAtUnix=expiresAtUnix,
                        displayEmail=email,
                    ),
                    accountId=accountId,
                    environ=os.environ,
                    devDomain=devDomain,
                )

            jsonStdout = io.StringIO()
            with contextlib.redirect_stdout(jsonStdout):
                jsonExitCode = runCli(
                    ["--dev-domain", "lumesof-staging.dev", "--output", "json", "auth", "list"]
                )
            textStdout = io.StringIO()
            with contextlib.redirect_stdout(textStdout):
                textExitCode = runCli(["--dev-domain", "lumesof-staging.dev", "auth", "list"])

        self.assertEqual(jsonExitCode, 0, jsonStdout.getvalue())
        self.assertEqual(textExitCode, 0, textStdout.getvalue())
        for cookie in cookies:
            self.assertNotIn(cookie, jsonStdout.getvalue())
            self.assertNotIn(cookie, textStdout.getvalue())

        payload = json.loads(jsonStdout.getvalue())
        self.assertEqual(payload["command"], "auth list")
        self.assertTrue(payload["success"])
        self.assertEqual(payload["data"]["current_dev_domain"], "lumesof-staging.dev")
        self.assertEqual(
            payload["data"]["accounts"],
            [
                {
                    "dev_domain": "lumesof-staging.dev",
                    "kind": "user",
                    "account_id": "user:staging",
                    "display_email": "stage@example.com",
                    "auth_url": "https://auth.api.lumesof-staging.dev",
                    "active": True,
                    "expired": False,
                    "expires_at_unix": 4_000_000_000,
                    "current_dev_domain": True,
                },
                {
                    "dev_domain": "lumesof.dev",
                    "kind": "user",
                    "account_id": "user:prod-new",
                    "display_email": "new@example.com",
                    "auth_url": "https://auth.api.lumesof.dev",
                    "active": True,
                    "expired": True,
                    "expires_at_unix": 1_000_000_000,
                    "current_dev_domain": False,
                },
                {
                    "dev_domain": "lumesof.dev",
                    "kind": "user",
                    "account_id": "user:prod-old",
                    "display_email": "old@example.com",
                    "auth_url": "https://auth.api.lumesof.dev",
                    "active": False,
                    "expired": False,
                    "expires_at_unix": 4_000_000_000,
                    "current_dev_domain": False,
                },
            ],
        )

        lines = _stripAnsi(textStdout.getvalue()).splitlines()
        self.assertEqual(lines[0], "[auth list] 3 stored sign-ins (* = current dev domain, lumesof-staging.dev):")
        self.assertEqual(
            [line.split() for line in lines[1:]],
            [
                ["DEV", "DOMAIN", "KIND", "EMAIL", "ACTIVE", "STATUS", "EXPIRES", "(UTC)", "AUTH", "URL", "ACCOUNT", "ID"],
                [
                    "*",
                    "lumesof-staging.dev",
                    "user",
                    "stage@example.com",
                    "yes",
                    "valid",
                    "2096-10-02",
                    "07:06:40",
                    "https://auth.api.lumesof-staging.dev",
                    "user:staging",
                ],
                [
                    "lumesof.dev",
                    "user",
                    "new@example.com",
                    "yes",
                    "expired",
                    "2001-09-09",
                    "01:46:40",
                    "https://auth.api.lumesof.dev",
                    "user:prod-new",
                ],
                [
                    "lumesof.dev",
                    "user",
                    "old@example.com",
                    "no",
                    "valid",
                    "2096-10-02",
                    "07:06:40",
                    "https://auth.api.lumesof.dev",
                    "user:prod-old",
                ],
            ],
        )

    def test_runCliAuthListPrintsControlCharactersInACellAsSpaces(self) -> None:
        # The email is the Auth API Server's; an escape sequence or a line
        # break in it must neither reach the terminal nor break the row.
        hostile = "evil\x1b[2J\nname@example.com"
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            writeSession(
                StoredSession(
                    authUrl="https://auth.api.lumesof-staging.dev",
                    cookieName="actgraph_session",
                    sessionCookie="v1.hostile.secret",
                    expiresAtUnix=4_000_000_000,
                    displayEmail=hostile,
                ),
                accountId="user:hostile",
                environ=os.environ,
                devDomain="lumesof-staging.dev",
            )
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exitCode = runCli(["--dev-domain", "lumesof-staging.dev", "auth", "list"])

        self.assertEqual(exitCode, 0, stdout.getvalue())
        self.assertNotIn("\x1b[2J", stdout.getvalue())
        lines = _stripAnsi(stdout.getvalue()).splitlines()
        self.assertEqual(len(lines), 3, lines)
        self.assertEqual(
            lines[2].split(),
            [
                "*",
                "lumesof-staging.dev",
                "user",
                "evil",
                "[2J",
                "name@example.com",
                "yes",
                "valid",
                "2096-10-02",
                "07:06:40",
                "https://auth.api.lumesof-staging.dev",
                "user:hostile",
            ],
        )

    def test_runCliAuthListWithNoDatabaseListsNoneAndCreatesNothing(self) -> None:
        with tempfile.TemporaryDirectory() as configDir:
            stateDir = os.path.join(configDir, "lumesof")
            with _environ(CONFIG_DIR_ENV_VAR, stateDir):
                for output in ("text", "json"):
                    with self.subTest(output=output):
                        stdout = io.StringIO()
                        with contextlib.redirect_stdout(stdout):
                            exitCode = runCli(["--output", output, "auth", "list"])
                        self.assertEqual(exitCode, 0, stdout.getvalue())
                        if output == "json":
                            payload = json.loads(stdout.getvalue())
                            self.assertEqual(payload["message"], "No stored sign-ins.")
                            self.assertEqual(payload["data"]["accounts"], [])
                        else:
                            self.assertEqual(
                                _stripAnsi(stdout.getvalue()).strip(), "[auth list] No stored sign-ins."
                            )
            self.assertFalse(os.path.exists(stateDir))
            self.assertEqual(os.listdir(configDir), [])

    def test_runCliPrintSessionStdoutIsExactlyOneLine(self) -> None:
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            writeSession(
                StoredSession(
                    authUrl="https://auth.api.lumesof.dev",
                    cookieName="actgraph_session",
                    sessionCookie="v1.c2Vzc2lvbg.sig",
                    expiresAtUnix=4_000_000_000,
                    displayEmail="person@example.com",
                ),
                accountId="account-print-session",
                environ=os.environ,
            )
            for output in ("text", "json"):
                with self.subTest(output=output):
                    stdout = io.StringIO()
                    with contextlib.redirect_stdout(stdout):
                        exitCode = runCli(["--output", output, "auth", "print-session"])
                    self.assertEqual(exitCode, 0)
                    self.assertEqual(stdout.getvalue(), "actgraph_session=v1.c2Vzc2lvbg.sig\n")

    def test_eachDevDomainReadsItsOwnActiveAccount(self) -> None:
        # Staging and production signed in at once, through the real store:
        # every print-session reads the current dev domain's active account.
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            for devDomain, cookie in (("lumesof.dev", "v1.prod.sig"), ("lumesof-staging.dev", "v1.staging.sig")):
                writeSession(
                    StoredSession(
                        authUrl=f"https://auth.api.{devDomain}",
                        cookieName="actgraph_session",
                        sessionCookie=cookie,
                        expiresAtUnix=4_000_000_000,
                        displayEmail="person@example.com",
                    ),
                    accountId=f"user:{devDomain}",
                    environ=os.environ,
                    devDomain=devDomain,
                )
            with LocalStateStore.open() as store:
                self.assertEqual(store.readActiveAccount("lumesof.dev").accountId, "user:lumesof.dev")
                self.assertEqual(
                    store.readActiveAccount("lumesof-staging.dev").accountId, "user:lumesof-staging.dev"
                )

            cases = [
                ("default", {}, [], "v1.prod.sig"),
                ("flag", {}, ["--dev-domain", "lumesof-staging.dev"], "v1.staging.sig"),
                ("env var", {DEV_DOMAIN_ENV_VAR: "lumesof-staging.dev"}, [], "v1.staging.sig"),
                (
                    "flag beats env var",
                    {DEV_DOMAIN_ENV_VAR: "lumesof-staging.dev"},
                    ["--dev-domain", "lumesof.dev"],
                    "v1.prod.sig",
                ),
            ]
            for name, env, flags, expectedCookie in cases:
                with self.subTest(case=name), contextlib.ExitStack() as stack:
                    for key, value in env.items():
                        stack.enter_context(_environ(key, value))
                    stdout = io.StringIO()
                    with contextlib.redirect_stdout(stdout):
                        exitCode = runCli([*flags, "auth", "print-session"])
                    self.assertEqual(exitCode, 0, stdout.getvalue())
                    self.assertEqual(stdout.getvalue(), f"actgraph_session={expectedCookie}\n")

    def test_malformedDevDomainIsAValidationError(self) -> None:
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            for name, env, flags in (
                ("flag with a scheme", {}, ["--dev-domain", "https://lumesof.dev"]),
                ("flag with one label", {}, ["--dev-domain", "localhost"]),
                ("env var with a path", {DEV_DOMAIN_ENV_VAR: "lumesof.dev/x"}, []),
            ):
                with self.subTest(case=name), contextlib.ExitStack() as stack:
                    for key, value in env.items():
                        stack.enter_context(_environ(key, value))
                    stdout = io.StringIO()
                    with contextlib.redirect_stdout(stdout):
                        exitCode = runCli([*flags, "auth", "print-session"])
                    self.assertEqual(exitCode, 10, stdout.getvalue())
                    self.assertIn("must be a bare DNS name", stdout.getvalue())
            # A malformed flag is refused even on a command that reads no account.
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exitCode = runCli(["--dev-domain", "not a domain", "jobs", "list"])
            self.assertEqual(exitCode, 10, stdout.getvalue())
            self.assertEqual(os.listdir(configDir), [])

    def test_aBlankDevDomainFlagIsRefusedButABlankVariableIsUnset(self) -> None:
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            for blank in ("", "  "):
                with self.subTest(flag=blank):
                    stdout = io.StringIO()
                    with contextlib.redirect_stdout(stdout):
                        exitCode = runCli(["--dev-domain", blank, "jobs", "list"])
                    self.assertEqual(exitCode, 10, stdout.getvalue())
                    self.assertIn("--dev-domain must be a bare DNS name", stdout.getvalue())
                    with self.assertRaises(LumeCliError) as raised:
                        resolveDevDomain(buildParser().parse_args(["--dev-domain", blank, "jobs", "list"]), {})
                    self.assertEqual(raised.exception.exitCode, 10)
            self.assertEqual(os.listdir(configDir), [])
        unset = buildParser().parse_args(["jobs", "list"])
        self.assertEqual(resolveDevDomain(unset, {DEV_DOMAIN_ENV_VAR: "  "}), DEFAULT_DEV_DOMAIN)

    def test_runCliPrintSessionWithoutSessionFails(self) -> None:
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exitCode = runCli(["--output", "json", "auth", "print-session"])
            textStdout = io.StringIO()
            with contextlib.redirect_stdout(textStdout):
                textExitCode = runCli(["--output", "text", "auth", "print-session"])
        self.assertEqual(exitCode, 15)
        payload = json.loads(stdout.getvalue())
        self.assertEqual(payload["command"], "auth print-session")
        self.assertIn("Not signed in", payload["error"]["message"])
        self.assertEqual(textExitCode, 15)
        self.assertIn("Not signed in", textStdout.getvalue())

    def test_runCliLoginWithMalformedAuthUrlIsAValidationErrorWithoutTraceback(self) -> None:
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            stdout = io.StringIO()
            stderr = io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                exitCode = runCli(["auth", "login", "--auth-url", "https://[", "--email", "a@b.c"])
            self.assertEqual(os.listdir(configDir), [])
        self.assertEqual(exitCode, 10)
        self.assertIn("--auth-url is not a valid URL", stdout.getvalue() + stderr.getvalue())
        self.assertNotIn("Traceback", stdout.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())

    def test_runCliRefusesPayloadsFileMistakesBeforeReachingAnyCluster(self) -> None:
        # No --cluster-api-url: a command that got past validation would fail
        # with the configuration error (exit 11), so exit 10 is validation's.
        good = json.dumps({"payload_base64": "CAc="})
        cases = [
            ([good, '{"payload_base64": 7}'], (),
             "--payloads-file line 2: payload_base64 must be a string of standard base64."),
            ([good, "", "[1]"], (),
             "--payloads-file line 3: must be a JSON object with payload_base64."),
            (["{"], (), "--payloads-file line 1: not JSON: Expecting property name enclosed "
                        "in double quotes."),
            ([json.dumps({"payload_base64": "CAc=", "payload_type": "x"})], (),
             "--payloads-file line 1: unknown key payload_type; a line has payload_base64 and, "
             "optionally, payload_type_url."),
            ([json.dumps({"payload_base64": "CAc=", "payload_type_url": ""})], (),
             "--payloads-file line 1: payload_type_url must be a non-empty string."),
            # Blank after strip, the SDK's own rule: refused before line 1 is sent.
            ([good, json.dumps({"payload_base64": "CAc=", "payload_type_url": " \t "})], (),
             "--payloads-file line 2: payload_type_url must be a non-empty string."),
            (["", "  "], (), "--payloads-file has no requests; every line is blank."),
            ([good], ("--idempotency-key", "k"),
             "--idempotency-key names one call; with --payloads-file use "
             "--idempotency-key-prefix."),
            ([good], ("--idempotency-key-prefix", ""),
             "--idempotency-key-prefix must not be empty."),
            ([good], ("--idempotency-key-prefix", "k" * 255),
             "--idempotency-key-prefix's key for line 1 must be 1 to 256 bytes of UTF-8; "
             "it is 257."),
        ]
        with tempfile.TemporaryDirectory() as directory, _environ(CONFIG_DIR_ENV_VAR, directory):
            path = os.path.join(directory, "payloads.jsonl")
            for lines, extra, expected in cases:
                with self.subTest(expected=expected):
                    with open(path, "w", encoding="utf-8") as handle:
                        handle.write("\n".join(lines) + "\n")
                    exitCode, stdout, stderr = _runCliCaptured(
                        ["--output", "json", "requests", "submit-sync", "--app-id", "a",
                         "--payloads-file", path, "--payload-type-url", "t", *extra]
                    )
                    self.assertEqual(exitCode, 10, stderr)
                    # A batch's error is on stderr; its stdout is records only.
                    self.assertEqual(stdout, "")
                    self.assertEqual(json.loads(stderr)["error"]["message"], expected)
            # The file-only flags need a file.
            for extra, flag in (
                (("--parallelism", "2"), "--parallelism"),
                (("--idempotency-key-prefix", "k"), "--idempotency-key-prefix"),
            ):
                with self.subTest(flag=flag):
                    stdout = io.StringIO()
                    with contextlib.redirect_stdout(stdout):
                        exitCode = runCli(
                            ["--output", "json", "requests", "submit-sync", "--app-id", "a",
                             "--payload", "p", "--payload-type-url", "t", *extra]
                        )
                    self.assertEqual(exitCode, 10, stdout.getvalue())
                    self.assertEqual(
                        json.loads(stdout.getvalue())["error"]["message"],
                        f"{flag} needs --payloads-file.",
                    )

    def test_runCliRefusesAnUnkeyedTimeoutPastTheRequestCeilingBeforeAnyRequest(self) -> None:
        # No --cluster-api-url: a command that got past validation would fail
        # with the configuration error (exit 11), so exit 10 is validation's.
        with tempfile.TemporaryDirectory() as directory, _environ(CONFIG_DIR_ENV_VAR, directory):
            path = os.path.join(directory, "payloads.jsonl")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(json.dumps({"payload_base64": "CAc="}) + "\n")
            single = ("--payload", "p")
            batch = ("--payloads-file", path)
            for mode in ((), ("--async-mode",)):
                for source, keyFlag, keyArgs in (
                    (single, "--idempotency-key", ("--idempotency-key", "k")),
                    (batch, "--idempotency-key-prefix", ("--idempotency-key-prefix", "k")),
                ):
                    argv = ["--output", "json", "requests", "submit-sync", "--app-id", "a",
                            *source, "--payload-type-url", "t", *mode]
                    with self.subTest(mode=mode, source=source[0], timeout="120 unkeyed"):
                        exitCode, stdout, stderr = _runCliCaptured([*argv, "--timeout", "120"])
                        self.assertEqual(exitCode, 10, stdout + stderr)
                        self.assertNotIn("Traceback", stdout + stderr)
                        # A batch's error is on stderr; a single call's on stdout.
                        rendered = json.loads(stderr if source is batch else stdout)
                        self.assertEqual(rendered["error"]["code"], "validation.error")
                        self.assertEqual(
                            rendered["error"]["message"],
                            f"--timeout above 90 needs {keyFlag}: the cluster API holds a request "
                            "at most 90 s, and only a call with an idempotency key is resent past it.",
                        )
                    # 90 s unkeyed, and 120 s keyed, pass validation and reach
                    # the missing cluster (exit 11).
                    for extra in (("--timeout", "90"), ("--timeout", "120", *keyArgs)):
                        with self.subTest(mode=mode, source=source[0], timeout=extra):
                            exitCode, stdout, stderr = _runCliCaptured([*argv, *extra])
                            self.assertEqual(exitCode, 11, stdout + stderr)

    def test_runCliRefusesOutputFileMistakesBeforeAnyRequest(self) -> None:
        # No --cluster-api-url: a command that got past validation would fail
        # with the configuration error (exit 11), so exit 10 is validation's.
        with tempfile.TemporaryDirectory() as directory, _environ(CONFIG_DIR_ENV_VAR, directory):
            path = os.path.join(directory, "payloads.jsonl")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(json.dumps({"payload_base64": "CAc="}) + "\n")
            os.symlink(path, os.path.join(directory, "alias.jsonl"))
            cases = [
                (("--payload", "p", "--output-file", os.path.join(directory, "out.jsonl")),
                 "--output-file needs --payloads-file."),
                (("--payloads-file", path, "--output-file", path),
                 f"--output-file {path} is the --payloads-file; writing it would destroy the input."),
                # The same file under another name.
                (("--payloads-file", path, "--output-file", os.path.join(directory, "alias.jsonl")),
                 f"--output-file {os.path.join(directory, 'alias.jsonl')} is the --payloads-file; "
                 "writing it would destroy the input."),
            ]
            for extra, expected in cases:
                with self.subTest(expected=expected):
                    exitCode, stdout, stderr = _runCliCaptured(
                        ["--output", "json", "requests", "submit-sync", "--app-id", "a",
                         "--payload-type-url", "t", *extra]
                    )
                    self.assertEqual(exitCode, 10, stdout + stderr)
                    # A lone --payload's error is on stdout as every command's
                    # is; a batch's on stderr.
                    document, other = (stderr, stdout) if "--payloads-file" in extra else (stdout, stderr)
                    self.assertEqual(other, "")
                    self.assertEqual(json.loads(document)["error"]["message"], expected)
            with open(path, encoding="utf-8") as handle:
                self.assertEqual(handle.read(), json.dumps({"payload_base64": "CAc="}) + "\n")

            # A directory cannot be opened for writing. A cluster API URL is
            # given and nothing listens on it: no request is ever made.
            exitCode, stdout, stderr = _runCliCaptured(
                ["--output", "json", "--cluster-api-url", f"unix://{directory}/none.sock",
                 "requests", "submit-sync", "--app-id", "a", "--payload-type-url", "t",
                 "--payloads-file", path, "--output-file", directory]
            )
            self.assertEqual(exitCode, 10, stderr)
            self.assertEqual(stdout, "")
            error = json.loads(stderr)["error"]
            self.assertTrue(
                error["message"].startswith(f"--output-file {directory} cannot be opened for writing:"),
                error["message"],
            )
            self.assertEqual(error["details"], {"path": directory})

    def test_anUndecodableLineIsAValidationErrorNamingIt(self) -> None:
        # The whole stdin run is `submit_sync_invoke_test`'s: reaching the
        # cluster API needs the SDK, which this target does not load.
        with self.assertRaises(LumeCliError) as raised:
            _parsePayloadsLine(4, b'{"payload_base64": "\xff\xfe"}', defaultTypeUrl="t", keyPrefix=None)
        self.assertEqual(raised.exception.code, "validation.error")
        self.assertTrue(
            raised.exception.message.startswith("--payloads-file line 4: not UTF-8: 'utf-8' codec"),
            raised.exception.message,
        )
        self.assertEqual(raised.exception.details, {"line": 4})

    def test_payloadsFileLinesEndOnlyAtANewline(self) -> None:
        def line(typeUrl: str) -> bytes:
            return json.dumps(
                {"payload_base64": "CAc=", "payload_type_url": typeUrl}, ensure_ascii=False
            ).encode("utf-8")

        # U+2028 and U+0085 are legal raw inside a JSON string; `splitlines`
        # would end a line at each. A bare "\r" inside a line is not a line
        # break; a CRLF line ends at its "\n"; a blank line is counted; the
        # last line has no "\n".
        source = (
            line("t/a b") + b"\n" + line("t/c\u0085d") + b"\r\n\n"
            + b'{"payload_base64": "CAc=",\r "payload_type_url": "t/e"}\n' + line("t/f")
        )
        expected = [
            (1, "t/a b", "k-1", b"\x08\x07"), (2, "t/c\u0085d", "k-2", b"\x08\x07"),
            (4, "t/e", "k-4", b"\x08\x07"), (5, "t/f", "k-5", b"\x08\x07"),
        ]

        def parsed(lines) -> list:
            requests = [
                _parsePayloadsLine(number, raw, defaultTypeUrl="t", keyPrefix="k")
                for number, raw in lines
            ]
            return [(r.line, r.typeUrl, r.idempotencyKey, r.payload) for r in requests if r]

        # Fed one byte at a time and whole: chunk edges change nothing.
        splitter = _LineSplitter()
        byByte = [item for i in range(len(source)) for item in splitter.feed(source[i:i + 1])]
        self.assertEqual(parsed(byByte + splitter.end()), expected)
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "payloads.jsonl")
            with open(path, "wb") as handle:
                handle.write(source)
            self.assertEqual(parsed(_pathLines(path)), expected)

        # Through a real pipe, as stdin is read: the asyncio pipe reader.
        async def async_pipeLines() -> list:
            readFd, writeFd = os.pipe()
            with os.fdopen(readFd, "rb", buffering=0) as reader:
                lines = _async_streamLines(reader)
                writer = asyncio.create_task(asyncio.to_thread(_writeAndClose, writeFd, source))
                collected = [item async for item in lines]
                await writer
            return collected

        self.assertEqual(parsed(asyncio.run(async_pipeLines())), expected)

        # A raw form feed inside a JSON string is not JSON (RFC 8259 §7); the
        # line is refused whole, under its own number.
        with self.assertRaises(LumeCliError) as raised:
            _parsePayloadsLine(
                3, b'{"payload_base64": "CAc=", "payload_type_url": "t/f\x0cg"}',
                defaultTypeUrl="t", keyPrefix=None,
            )
        self.assertEqual(raised.exception.details, {"line": 3})
        self.assertEqual(
            raised.exception.message, "--payloads-file line 3: not JSON: Invalid control character at."
        )

    def test_aPayloadsFileSplitsLinesExactlyAsStdinDoes(self) -> None:
        # A bare "\r" is not a line break, so these bytes are one line that is
        # not JSON, from a file and from stdin alike.
        good = b'{"payload_base64": "CAc="}'
        bareCr = good + b"\r" + good + b"\n"
        crlf = good + b"\r\n" + good + b"\r\n"

        async def async_stdinLines(data: bytes) -> list:
            return [item async for item in _async_streamLines(io.BytesIO(data))]

        with tempfile.TemporaryDirectory() as directory, _environ(CONFIG_DIR_ENV_VAR, directory):
            path = os.path.join(directory, "payloads.jsonl")
            with open(path, "wb") as handle:
                handle.write(bareCr)
            self.assertEqual(list(_pathLines(path)), [(1, bareCr[:-1])])
            self.assertEqual(asyncio.run(async_stdinLines(bareCr)), [(1, bareCr[:-1])])
            # The path's pass 1 refuses it before reaching any cluster (no
            # --cluster-api-url: past validation it would be exit 11).
            exitCode, stdout, stderr = _runCliCaptured(
                ["--output", "json", "requests", "submit-sync", "--app-id", "a",
                 "--payloads-file", path, "--payload-type-url", "t"]
            )
            self.assertEqual(exitCode, 10, stderr)
            self.assertEqual(stdout, "")
            error = json.loads(stderr)["error"]
            self.assertEqual(error["details"], {"line": 1})
            self.assertEqual(error["message"], "--payloads-file line 1: not JSON: Extra data.")
            # CRLF still ends a line at each "\r\n".
            with open(path, "wb") as handle:
                handle.write(crlf)
            self.assertEqual(list(_pathLines(path)), [(1, good), (2, good)])
            self.assertEqual(asyncio.run(async_stdinLines(crlf)), [(1, good), (2, good)])

    def test_aStoppedStdinBatchClosesItsReaderAndRestoresBlockingAtOnce(self) -> None:
        # A real pipe as stdin. The reader works on a duplicate of its
        # descriptor and sets the shared open file non-blocking; a malformed
        # line 2 stops the batch, and by the time that error reaches the
        # caller the duplicate is closed and blocking mode is back.
        readFd, writeFd = os.pipe()

        def isNonBlocking() -> bool:
            return bool(fcntl.fcntl(readFd, fcntl.F_GETFL) & os.O_NONBLOCK)

        def duplicates() -> list[int]:
            pipe = os.fstat(readFd)
            found = []
            for name in os.listdir("/proc/self/fd"):
                descriptor = int(name)
                if descriptor in (readFd, writeFd):
                    continue
                try:
                    other = os.fstat(descriptor)
                except OSError:
                    continue
                if (other.st_dev, other.st_ino) == (pipe.st_dev, pipe.st_ino):
                    found.append(descriptor)
            return found

        async def async_scenario() -> None:
            requests = _async_fileRequests(
                _async_streamLines(reader), defaultTypeUrl="t", keyPrefix=None
            )
            first = await anext(requests)
            self.assertEqual(first.line, 1)
            # Reading: one duplicate, stdin non-blocking.
            self.assertEqual(len(duplicates()), 1)
            self.assertTrue(isNonBlocking())
            with self.assertRaises(LumeCliError) as raised:
                await anext(requests)
            self.assertEqual(raised.exception.details, {"line": 2})
            # Stopped: no turn of the loop has run since.
            self.assertEqual(duplicates(), [])
            self.assertFalse(isNonBlocking())

        try:
            os.write(writeFd, b'{"payload_base64": "CAc="}\n[2]\n{"payload_base64": "CAc="}\n')
            with os.fdopen(readFd, "rb", buffering=0) as reader:
                self.assertFalse(isNonBlocking())
                asyncio.run(async_scenario())
        finally:
            os.close(writeFd)

    def test_stdinRedirectedFromTheOutputFileIsRefusedBeforeItIsTruncated(self) -> None:
        # lumectl's own process with `< payloads.jsonl --output-file payloads.jsonl`:
        # refused (exit 10, not the configuration error 11 a command past
        # validation would hit with no --cluster-api-url) with the file intact.
        content = json.dumps({"payload_base64": "CAc="}) + "\n"
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "payloads.jsonl")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(content)
            os.symlink(path, os.path.join(directory, "alias.jsonl"))
            env = dict(os.environ)
            env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
            env[CONFIG_DIR_ENV_VAR] = directory
            for output in (path, os.path.join(directory, "alias.jsonl")):
                with self.subTest(output=output), open(path, "rb") as stdin:
                    child = subprocess.run(
                        [sys.executable, "-c",
                         "import sys\n"
                         "from lumecode.actgraph.lumectl.lumectl_main import main\n"
                         "sys.exit(main(sys.argv[1:]))\n",
                         "--output", "json", "requests", "submit-sync", "--app-id", "a",
                         "--payloads-file", "-", "--payload-type-url", "t", "--output-file",
                         output],
                        stdin=stdin,
                        capture_output=True,
                        env=env,
                        timeout=120,
                        check=False,
                    )
                    stderr = child.stderr.decode("utf-8")
                    self.assertEqual(child.returncode, 10, stderr)
                    self.assertEqual(child.stdout, b"")
                    self.assertEqual(
                        json.loads(stderr.strip().splitlines()[-1])["error"]["message"],
                        f"--output-file {output} is the --payloads-file; writing it would "
                        "destroy the input.",
                    )
                with open(path, encoding="utf-8") as handle:
                    self.assertEqual(handle.read(), content)

    def test_stdinAndOutputSharingACharacterDeviceAreNotRefused(self) -> None:
        # `--payloads-file - --output-file /dev/null` with stdin on /dev/null:
        # the same inode, but a character device cannot be truncated under the
        # reader, so validation passes and the command reaches the missing
        # --cluster-api-url (configuration error 11), not the refusal (10).
        with tempfile.TemporaryDirectory() as directory:
            env = dict(os.environ)
            env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
            env[CONFIG_DIR_ENV_VAR] = directory
            with open(os.devnull, "rb") as stdin:
                child = subprocess.run(
                    [sys.executable, "-c",
                     "import sys\n"
                     "from lumecode.actgraph.lumectl.lumectl_main import main\n"
                     "sys.exit(main(sys.argv[1:]))\n",
                     "--output", "json", "requests", "submit-sync", "--app-id", "a",
                     "--payloads-file", "-", "--payload-type-url", "t", "--output-file",
                     os.devnull],
                    stdin=stdin,
                    capture_output=True,
                    env=env,
                    timeout=120,
                    check=False,
                )
        stderr = child.stderr.decode("utf-8")
        self.assertNotIn("is the --payloads-file", stderr)
        self.assertEqual(child.returncode, 11, stderr)

    def test_payloadsFileProgressIsOneLineOnATerminalThenTheCounts(self) -> None:
        for stopped, word in ((False, "done."), (True, "stopped."), (None, "interrupted.")):
            stream = io.StringIO()
            progress = _FileProgress(stream=stream, animate=True, total=2, parallelism=3)
            progress.start()
            progress.turn()
            progress.advance(failed=False)
            progress.advance(failed=True)
            if stopped is None:
                progress.interrupt()
            else:
                progress.finish(stopped=stopped)
            frames = stream.getvalue().split("\r")[1:]
            self.assertEqual(
                [_stripAnsiAndClear(frame) for frame in frames],
                [
                    "Sending 2 requests (3 at a time)... | 0/2",
                    "Sending 2 requests (3 at a time)... / 0/2",
                    "Sending 2 requests (3 at a time)... - 1/2",
                    "Sending 2 requests (3 at a time)... \\ 2/2",
                    f"Sending 2 requests (3 at a time)... 2/2 {word}\nsent=2 errors=1\n",
                ],
            )
        # stdin: no total, the count runs on alone.
        stream = io.StringIO()
        progress = _FileProgress(stream=stream, animate=True, total=None, parallelism=2)
        progress.start()
        progress.advance(failed=False)
        progress.finish()
        self.assertEqual(
            [_stripAnsiAndClear(frame) for frame in stream.getvalue().split("\r")[1:]],
            [
                "Sending requests (2 at a time)... | 0",
                "Sending requests (2 at a time)... / 1",
                "Sending requests (2 at a time)... 1 done.\nsent=1 errors=0\n",
            ],
        )
        # Off a terminal: only the counts.
        stream = io.StringIO()
        progress = _FileProgress(stream=stream, animate=False, total=2, parallelism=1)
        progress.start()
        progress.advance(failed=False)
        progress.finish()
        self.assertEqual(stream.getvalue(), "sent=1 errors=0\n")

    def test_everyPreGatewayJobFlagStillParses(self) -> None:
        """Each `jobs` / `requests` flag main's lumectl had, with its name and default."""
        jobId = "11111111-1111-1111-1111-111111111111"
        cases = [
            (
                ["jobs", "submit", "--owner", "a", "--dag-file", "/d.json", "--allow-loop",
                 "--app-id", "x", "--capability-token-file", "/t"],
                {"owner": "a", "dag_file": "/d.json", "allow_loop": True, "app_id": "x"},
            ),
            (["jobs", "start", "--job-id", jobId], {"job_id": jobId}),
            (["jobs", "status", "--job-id", jobId], {"job_id": jobId}),
            (["jobs", "delete", "--job-id", jobId], {"job_id": jobId}),
            (["jobs", "list", "--all"], {"all": True}),
            (
                ["jobs", "wait", "--job-id", jobId, "--for", "started", "--poll-interval", "0.5",
                 "--timeout", "9"],
                {"wait_for": "started", "poll_interval": 0.5, "timeout": 9.0},
            ),
            (["jobs", "wait", "--job-id", jobId], {"wait_for": "terminal", "poll_interval": None,
                                                    "timeout": None}),
            (
                ["jobs", "cancel", "--job-id", jobId, "--reason", "r", "--delete",
                 "--delete-timeout", "7"],
                {"reason": "r", "delete_after_cancel": True, "delete_timeout": 7.0},
            ),
            (["jobs", "cancel", "--job-id", jobId], {"delete_after_cancel": False,
                                                      "delete_timeout": None}),
            (
                ["jobs", "logs", "--job-id", jobId, "--tail", "10", "--since", "5m"],
                {"tail": 10, "since": "5m"},
            ),
            (
                ["requests", "submit-sync", "--app-id", "a", "--payload", "p",
                 "--payload-type-url", "t", "--async-mode"],
                {"app_id": "a", "payload": "p", "payload_type_url": "t", "async_mode": True},
            ),
        ]
        for argv, expected in cases:
            with self.subTest(argv=argv):
                parsed = self._parser.parse_args(argv)
                self.assertTrue(hasattr(parsed, "runCommand"))
                for name, value in expected.items():
                    self.assertEqual(getattr(parsed, name), value, name)

    def test_newJobFlagsAndTheirDefaults(self) -> None:
        jobId = "11111111-1111-1111-1111-111111111111"
        submit = ["jobs", "submit", "--dag-file", "/d.json", "--app-id", "x"]
        parsed = self._parser.parse_args(submit)
        self.assertEqual(
            (parsed.submit_wait_timeout, parsed.poll_interval, parsed.debug_hold,
             parsed.enable_debug, parsed.request_timeout),
            (None, None, None, False, None),
        )
        parsed = self._parser.parse_args(
            submit + ["--submit-wait-timeout", "1", "--poll-interval", "0.2", "--debug-hold", "30",
                      "--request-timeout", "2"]
        )
        self.assertEqual(
            (parsed.submit_wait_timeout, parsed.poll_interval, parsed.debug_hold,
             parsed.request_timeout),
            (1.0, 0.2, 30, 2.0),
        )
        self.assertTrue(self._parser.parse_args(submit + ["--enable-debug"]).enable_debug)
        parsed = self._parser.parse_args(["jobs", "start", "--job-id", jobId, "--debug-hold", "0"])
        self.assertEqual(parsed.debug_hold, 0)
        for command in (
            ["jobs", "list"],
            ["jobs", "status", "--job-id", jobId],
            ["jobs", "wait", "--job-id", jobId],
            ["jobs", "cancel", "--job-id", jobId],
            ["jobs", "delete", "--job-id", jobId],
            ["jobs", "start", "--job-id", jobId],
            ["jobs", "logs", "--job-id", jobId],
        ):
            with self.subTest(command=command):
                self.assertIsNone(self._parser.parse_args(command).request_timeout)
                self.assertEqual(
                    self._parser.parse_args(command + ["--request-timeout", "2"]).request_timeout,
                    2.0,
                )
        parsed = self._parser.parse_args(
            ["requests", "submit-sync", "--app-id", "a", "--payload", "p", "--payload-type-url", "t"]
        )
        self.assertEqual((parsed.timeout, parsed.ready_wait_timeout), (60.0, 60.0))
        parsed = self._parser.parse_args(
            ["requests", "submit-sync", "--app-id", "a", "--payload", "p", "--payload-type-url", "t",
             "--timeout", "1.5", "--ready-wait-timeout", "0"]
        )
        self.assertEqual((parsed.timeout, parsed.ready_wait_timeout), (1.5, 0.0))
        self.assertEqual(
            (parsed.payloads_file, parsed.parallelism, parsed.idempotency_key_prefix),
            (None, None, None),
        )
        parsed = self._parser.parse_args(
            ["requests", "submit-sync", "--app-id", "a", "--payloads-file", "-",
             "--payload-type-url", "t", "--parallelism", "64", "--idempotency-key-prefix", "k"]
        )
        self.assertEqual(
            (parsed.payload, parsed.payloads_file, parsed.parallelism,
             parsed.idempotency_key_prefix, parsed.idempotency_key),
            (None, "-", 64, "k", None),
        )

    def test_flagShapeErrorsAreUsageErrors(self) -> None:
        jobId = "11111111-1111-1111-1111-111111111111"
        submit = ["jobs", "submit", "--dag-file", "/d.json", "--app-id", "x"]
        for argv in (
            submit + ["--debug-hold", "30", "--enable-debug"],
            ["jobs", "start", "--job-id", jobId, "--debug-hold", "5", "--enable-debug"],
            submit + ["--debug-hold", "-1"],
            submit + ["--debug-hold", "1.5"],
            ["jobs", "list", "--request-timeout", "0"],
            ["jobs", "start"],
            ["jobs", "delete"],
            ["jobs", "logs"],
            ["requests", "submit-sync", "--payload", "p", "--payload-type-url", "t"],
            ["requests", "submit-sync", "--app-id", "a", "--payload", "p", "--payload-type-url", "t",
             "--ready-wait-timeout", "inf"],
            ["requests", "submit-sync", "--app-id", "a", "--payload", "p", "--payload-type-url", "t",
             "--ready-wait-timeout", "nan"],
            ["requests", "submit-sync", "--app-id", "a", "--job-id", jobId, "--payload", "p",
             "--payload-type-url", "t"],
            # A payload or a file of them, exactly one.
            ["requests", "submit-sync", "--app-id", "a", "--payload-type-url", "t"],
            ["requests", "submit-sync", "--app-id", "a", "--payload", "p", "--payloads-file", "f",
             "--payload-type-url", "t"],
            ["requests", "submit-sync", "--app-id", "a", "--payloads-file", "f",
             "--payload-type-url", "t", "--parallelism", "0"],
            ["requests", "submit-sync", "--app-id", "a", "--payloads-file", "f",
             "--payload-type-url", "t", "--parallelism", "65"],
            ["requests", "submit-sync", "--app-id", "a", "--payloads-file", "f",
             "--payload-type-url", "t", "--parallelism", "2.5"],
            ["requests", "submit-sync", "--app-id", "a", "--payloads-file", "f",
             "--payload-type-url", "t", "--idempotency-key", "k", "--idempotency-key-prefix", "p"],
        ):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit):
                        self._parser.parse_args(argv)


def _stripAnsiAndClear(text: str) -> str:
    return text.replace("\x1b[K", "")


def _stripAnsi(text: str) -> str:
    return re.sub(r"\x1b\[[0-9;]*m", "", text)


class VerbosityTest(unittest.TestCase):
    """`--verbosity`, as the binary's `main` applies it: the root level, and the request loggers."""

    _LOGGERS = ("", "httpx", "httpcore", "lumecode.iam.capability_token_service.api.client")

    def setUp(self) -> None:
        # Restored after each case: `main` sets them for the whole process.
        saved = {name: logging.getLogger(name).level for name in self._LOGGERS}

        def _restore() -> None:
            for name, level in saved.items():
                logging.getLogger(name).setLevel(level)

        self.addCleanup(_restore)

    def _runMain(self, *flags: str) -> None:
        """`lumectl <flags> auth print-session` through `main`: no session, so no request."""
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exitCode = lumectlMain(["--output", "json", *flags, "auth", "print-session"])
        self.assertEqual(exitCode, 15, stdout.getvalue())

    def _effectiveLevels(self) -> dict[str, str]:
        return {
            name or "root": logging.getLevelName(logging.getLogger(name).getEffectiveLevel())
            for name in self._LOGGERS
        }

    def test_byDefaultTheRequestLoggersAreKeptOffTheTerminal(self) -> None:
        self._runMain()
        self.assertEqual(
            self._effectiveLevels(),
            {
                "root": "INFO",
                "httpx": "WARNING",
                "httpcore": "WARNING",
                "lumecode.iam.capability_token_service.api.client": "WARNING",
            },
        )

    def test_verbosityDebugShowsEveryRequest(self) -> None:
        self._runMain("--verbosity", "debug")
        self.assertEqual(
            set(self._effectiveLevels().values()), {"DEBUG"}, self._effectiveLevels()
        )

    def test_verbosityErrorRaisesEveryLevel(self) -> None:
        self._runMain("--verbosity", "error")
        self.assertEqual(
            set(self._effectiveLevels().values()), {"ERROR"}, self._effectiveLevels()
        )

    def test_anUnknownVerbosityIsAUsageError(self) -> None:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as caught:
            buildParser().parse_args(["--verbosity", "loud", "auth", "print-session"])
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("--verbosity", stderr.getvalue())


def _writeAndClose(descriptor: int, data: bytes) -> None:
    """Write `data` to a pipe a few bytes at a time, then close it."""
    try:
        for start in range(0, len(data), 7):
            os.write(descriptor, data[start:start + 7])
    finally:
        os.close(descriptor)


def _runCliCaptured(argv: list[str]) -> tuple[int, str, str]:
    """`runCli`'s exit code, stdout and stderr."""
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        exitCode = runCli(argv)
    return exitCode, stdout.getvalue(), stderr.getvalue()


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


if __name__ == "__main__":
    runTests()
