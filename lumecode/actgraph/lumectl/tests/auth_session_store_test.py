from __future__ import annotations

import base64
import http.server
import io
import json
import logging
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
import threading
import unittest
import urllib.request
from urllib.parse import urlsplit

from lumecode.actgraph.local_state.local_state import (
    CONFIG_DIR_ENV_VAR,
    DATABASE_FILE_NAME,
    SCHEMA_VERSION,
    LocalStateStore,
)
from lumecode.actgraph.lumectl.auth import session_store
from lumecode.actgraph.lumectl.auth.login import (
    LoginIo,
    normalizeServiceUrl,
    runLogin,
    runPrintSession,
)
from lumecode.actgraph.lumectl.auth.session_store import (
    StoredAccount,
    StoredSession,
    databasePath,
    listSessions,
    readSession,
    requireUsableSession,
    writeSession,
)
from lumecode.actgraph.lumectl.core.environments import DEV_DOMAIN_ENV_VAR
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.types import RawOutput
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

_DEV_DOMAIN = "lumesof-staging.dev"
_AUTH_URL = "https://auth.api.lumesof-staging.dev"
_ACCOUNT_ID = "user:0b8f6a3e-2f8c-4d36-9a57-1c2e5d4f6a7b"
_NOW_UNIX = 1_800_000_000


def _session(**overrides) -> StoredSession:
    values = {
        "authUrl": _AUTH_URL,
        "cookieName": "actgraph_session",
        "sessionCookie": "v1.c2Vzc2lvbi1pZA.signature-bytes",
        "expiresAtUnix": _NOW_UNIX + 3600,
        "displayEmail": "Person@Example.com",
    }
    values.update(overrides)
    return StoredSession(**values)


class AuthSessionStoreTest(unittest.TestCase):
    """`session_store` over the real local state database in a throwaway directory."""

    def setUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tempDir.cleanup)
        # A config directory that does not exist yet, two levels down, so the
        # store has to create it.
        self._configDir = Path(self._tempDir.name) / "home" / "lumesof"
        self._environ = {
            CONFIG_DIR_ENV_VAR: str(self._configDir),
            DEV_DOMAIN_ENV_VAR: _DEV_DOMAIN,
        }
        # The common default; a store that relied on the umask to get 0600
        # would produce 0644 under it.
        previousUmask = os.umask(0o022)
        self.addCleanup(os.umask, previousUmask)

    def test_writeCreatesDatabase0600AndMissingDirectory0700(self) -> None:
        path = self._write(_session())

        self.assertEqual(path, self._configDir / DATABASE_FILE_NAME)
        self.assertEqual(path, databasePath(self._environ))
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(os.stat(self._configDir).st_mode), 0o700)

    def test_writeLeavesAnExistingDirectoryAlone(self) -> None:
        self._configDir.mkdir(parents=True, mode=0o755)
        os.chmod(self._configDir, 0o755)

        path = self._write(_session())

        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(os.stat(self._configDir).st_mode), 0o755)

    def test_sessionIsTheActiveAccountsRowOfTabAccounts(self) -> None:
        path = self._write(_session())

        connection = sqlite3.connect(path)
        self.addCleanup(connection.close)
        rows = connection.execute(
            "SELECT account_id, dev_domain, auth_url, cookie_name, session_cookie, "
            "expires_at_unix, display_email, is_active FROM tab_accounts"
        ).fetchall()
        self.assertEqual(
            rows,
            [
                (
                    _ACCOUNT_ID,
                    _DEV_DOMAIN,
                    _AUTH_URL,
                    "actgraph_session",
                    "v1.c2Vzc2lvbi1pZA.signature-bytes",
                    _NOW_UNIX + 3600,
                    "Person@Example.com",
                    1,
                )
            ],
        )
        self.assertEqual(readSession(environ=self._environ), _session())

    def test_reloginReplacesTheSession(self) -> None:
        first = self._write(_session())
        second = self._write(_session(sessionCookie="v1.bmV3.other", displayEmail="other@example.com"))

        self.assertEqual(first, second)
        self.assertEqual(stat.S_IMODE(os.stat(second).st_mode), 0o600)
        self.assertEqual(
            readSession(environ=self._environ),
            _session(sessionCookie="v1.bmV3.other", displayEmail="other@example.com"),
        )
        connection = sqlite3.connect(second)
        self.addCleanup(connection.close)
        self.assertEqual(connection.execute("SELECT COUNT(*) FROM tab_accounts").fetchone(), (1,))

    def test_secondAccountDeactivatesTheFirstInItsDevDomainOnly(self) -> None:
        self._write(_session(), accountId="user:first")
        production = _session(authUrl="https://auth.api.lumesof.dev", sessionCookie="v1.cHJvZA.sig")
        writeSession(production, accountId="user:prod", environ=self._environ, devDomain="lumesof.dev")
        second = _session(sessionCookie="v1.c2Vjb25k.sig", displayEmail="second@example.com")
        path = self._write(second, accountId="user:second")

        self.assertEqual(readSession(environ=self._environ), second)
        self.assertEqual(readSession(environ=self._environ, devDomain="lumesof.dev"), production)
        connection = sqlite3.connect(path)
        self.addCleanup(connection.close)
        self.assertEqual(
            connection.execute(
                "SELECT account_id, dev_domain, is_active FROM tab_accounts ORDER BY account_id"
            ).fetchall(),
            [
                ("user:first", _DEV_DOMAIN, 0),
                ("user:prod", "lumesof.dev", 1),
                ("user:second", _DEV_DOMAIN, 1),
            ],
        )

    def test_readingAnotherDevDomainWithNoAccountIsNotSignedIn(self) -> None:
        self._write(_session())

        self.assertIsNone(readSession(environ=self._environ, devDomain="lumesof.dev"))
        with self.assertRaises(LumeCliError) as raised:
            requireUsableSession(
                authUrl=_AUTH_URL, nowUnix=_NOW_UNIX, environ=self._environ, devDomain="lumesof.dev"
            )
        self.assertEqual(raised.exception.exitCode, ExitCode.preconditionError)
        self.assertIn("Not signed in to lumesof.dev", raised.exception.message)

    def test_readWithNoDatabaseIsNoneAndCreatesNothing(self) -> None:
        self.assertIsNone(readSession(environ=self._environ))
        self.assertFalse(self._configDir.exists())

    def test_listSessionsReturnsEveryDevDomainsAccountsWithoutCookies(self) -> None:
        self._write(_session(displayEmail="first@example.com"), accountId="user:first")
        writeSession(
            _session(authUrl="https://auth.api.lumesof.dev", sessionCookie="v1.cHJvZA.sig"),
            accountId="user:prod",
            environ=self._environ,
            devDomain="lumesof.dev",
        )
        self._write(
            _session(sessionCookie="v1.c2Vjb25k.sig", displayEmail="second@example.com"),
            accountId="user:second",
        )

        accounts = listSessions(environ=self._environ)

        self.assertEqual(
            accounts,
            [
                StoredAccount(
                    devDomain="lumesof-staging.dev",
                    accountId="user:second",
                    displayEmail="second@example.com",
                    authUrl=_AUTH_URL,
                    expiresAtUnix=_NOW_UNIX + 3600,
                    isActive=True,
                ),
                StoredAccount(
                    devDomain="lumesof-staging.dev",
                    accountId="user:first",
                    displayEmail="first@example.com",
                    authUrl=_AUTH_URL,
                    expiresAtUnix=_NOW_UNIX + 3600,
                    isActive=False,
                ),
                StoredAccount(
                    devDomain="lumesof.dev",
                    accountId="user:prod",
                    displayEmail="Person@Example.com",
                    authUrl="https://auth.api.lumesof.dev",
                    expiresAtUnix=_NOW_UNIX + 3600,
                    isActive=True,
                ),
            ],
        )
        for account in accounts:
            for cookie in ("signature-bytes", "v1.cHJvZA.sig", "v1.c2Vjb25k.sig"):
                self.assertNotIn(cookie, repr(account))

    def test_listSessionsWithNoDatabaseIsEmptyAndCreatesNothing(self) -> None:
        self.assertEqual(listSessions(environ=self._environ), [])
        self.assertFalse(self._configDir.exists())

    def test_reprOmitsTheCookie(self) -> None:
        self.assertNotIn("signature-bytes", repr(_session()))

    def test_requireUsableSessionErrors(self) -> None:
        cases = [
            ("missing", None, _AUTH_URL, "Not signed in to lumesof-staging.dev"),
            ("other auth URL", _session(authUrl="https://auth.api.lumesof.dev"), _AUTH_URL, "is for https://auth.api.lumesof.dev"),
            ("expired", _session(expiresAtUnix=_NOW_UNIX - 1), _AUTH_URL, "has expired"),
            ("expires this second", _session(expiresAtUnix=_NOW_UNIX), _AUTH_URL, "has expired"),
        ]
        for name, stored, authUrl, expectedText in cases:
            with self.subTest(case=name):
                path = databasePath(self._environ)
                if path.exists():
                    path.unlink()
                if stored is not None:
                    self._write(stored)
                with self.assertRaises(LumeCliError) as raised:
                    requireUsableSession(authUrl=authUrl, nowUnix=_NOW_UNIX, environ=self._environ)
                self.assertIn(expectedText, raised.exception.message)
                self.assertEqual(raised.exception.exitCode, ExitCode.preconditionError)
                self.assertNotIn("signature-bytes", raised.exception.message)

    def test_notSignedInNamesTheDatabase(self) -> None:
        with self.assertRaises(LumeCliError) as raised:
            requireUsableSession(authUrl=_AUTH_URL, nowUnix=_NOW_UNIX, environ=self._environ)
        self.assertIn(f"no session is stored at {databasePath(self._environ)}", raised.exception.message)

    @unittest.skipIf(os.geteuid() == 0, "root writes through directory permissions")
    def test_writeSessionInUnwritableDirRaisesConfigError(self) -> None:
        self._configDir.mkdir(parents=True)
        os.chmod(self._configDir, 0o500)
        self.addCleanup(os.chmod, self._configDir, 0o700)

        with self.assertRaises(LumeCliError) as raised:
            self._write(_session())

        self._assertConfigError(raised.exception, action="save the session")
        self.assertEqual(os.listdir(self._configDir), [])

    def test_writeSessionWhenConfigPathIsAFileRaisesConfigError(self) -> None:
        self._configDir.parent.mkdir(parents=True)
        self._configDir.write_text("not a directory")

        with self.assertRaises(LumeCliError) as raised:
            self._write(_session())

        self._assertConfigError(raised.exception, action="save the session")
        self.assertEqual(os.listdir(self._configDir.parent), [self._configDir.name])
        self.assertEqual(self._configDir.read_text(), "not a directory")

    def test_corruptDatabaseIsAConfigErrorNamingThePath(self) -> None:
        self._configDir.mkdir(parents=True)
        databasePath(self._environ).write_text("this is not a SQLite database, it is long enough")

        with self.assertRaises(LumeCliError) as raised:
            readSession(environ=self._environ)
        self._assertConfigError(raised.exception, action="read the stored session")

        with self.assertRaises(LumeCliError) as raised:
            self._write(_session())
        self._assertConfigError(raised.exception, action="save the session")

    def test_newerSchemaVersionIsAConfigErrorNamingThePath(self) -> None:
        path = self._write(_session())
        connection = sqlite3.connect(path)
        connection.execute(f"PRAGMA user_version={SCHEMA_VERSION + 1}")
        connection.close()

        with self.assertRaises(LumeCliError) as raised:
            readSession(environ=self._environ)
        self._assertConfigError(raised.exception, action="read the stored session")
        self.assertIn(f"schema version {SCHEMA_VERSION + 1}", raised.exception.message)

    def test_lockedDatabaseIsADependencyError(self) -> None:
        path = self._write(_session())
        # Another process mid-write: an exclusive lock blocks readers and
        # writers alike. A short busy timeout, through the store-open seam, so
        # the wait is the store's own and not a sleep here.
        previousTimeout = session_store._busyTimeoutMs
        session_store._busyTimeoutMs = 50
        self.addCleanup(setattr, session_store, "_busyTimeoutMs", previousTimeout)
        holder = sqlite3.connect(path, isolation_level=None, timeout=0)
        self.addCleanup(holder.close)
        holder.execute("BEGIN EXCLUSIVE")
        self.addCleanup(holder.execute, "ROLLBACK")

        for name, call, action in (
            ("read", lambda: readSession(environ=self._environ), "read the stored session"),
            ("write", lambda: self._write(_session()), "save the session"),
        ):
            with self.subTest(name):
                with self.assertRaises(LumeCliError) as raised:
                    call()
                self.assertEqual(raised.exception.code, ErrorType.dependency.code)
                self.assertEqual(raised.exception.exitCode, ExitCode.dependencyError)
                self.assertIn(f"Could not {action}", raised.exception.message)
                self.assertIn(str(path), raised.exception.message)
                self.assertNotIn("signature-bytes", raised.exception.message)

    def _write(self, session: StoredSession, *, accountId: str = None) -> Path:
        return writeSession(
            session, accountId=accountId or _ACCOUNT_ID, environ=self._environ, nowUnix=_NOW_UNIX
        )

    def _assertConfigError(self, error: LumeCliError, *, action: str) -> None:
        self.assertEqual(error.code, ErrorType.config.code)
        self.assertEqual(error.exitCode, ExitCode.configError)
        self.assertIn(f"Could not {action}", error.message)
        self.assertIn(str(databasePath(self._environ)), error.message)
        self.assertNotIn("signature-bytes", error.message)

    def test_printSessionReturnsNameEqualsValueAsOneRawLine(self) -> None:
        self._write(_session())

        output = runPrintSession(
            authUrl=f"{_AUTH_URL}/",
            environ=self._environ,
            nowUnix=_NOW_UNIX,
            devDomain=_DEV_DOMAIN,
        )

        self.assertEqual(
            output,
            RawOutput(text="actgraph_session=v1.c2Vzc2lvbi1pZA.signature-bytes\n"),
        )

    def test_printSessionRefusesExpiredSession(self) -> None:
        self._write(_session(expiresAtUnix=_NOW_UNIX - 60))

        with self.assertRaises(LumeCliError) as raised:
            runPrintSession(authUrl=_AUTH_URL, environ=self._environ, nowUnix=_NOW_UNIX, devDomain=_DEV_DOMAIN)
        self.assertEqual(raised.exception.exitCode, ExitCode.preconditionError)

    def test_normalizeServiceUrlRejectsMalformedUrlsAsValidationErrors(self) -> None:
        for raw in ("https://[", "https://[::1", "https://host:99999", "https://host:abc"):
            with self.subTest(raw=raw):
                with self.assertRaises(LumeCliError) as raised:
                    normalizeServiceUrl(raw, flag="--auth-url")
                self.assertEqual(raised.exception.code, ErrorType.validation.code)
                self.assertEqual(raised.exception.exitCode, ExitCode.validationError)
                self.assertEqual(raised.exception.message, f"--auth-url is not a valid URL: {raw!r}.")

    def test_normalizeServiceUrlKeepsAValidOrigin(self) -> None:
        self.assertEqual(
            normalizeServiceUrl(" https://auth.api.lumesof.dev:8443/ ", flag="--auth-url"),
            "https://auth.api.lumesof.dev:8443",
        )

    def test_normalizeServiceUrlKeepsIpv6Brackets(self) -> None:
        cases = (
            ("https://[2001:db8::1]:8443", "https://[2001:db8::1]:8443", 8443),
            ("https://[2001:db8::1]", "https://[2001:db8::1]", None),
            ("https://[2001:db8::1]:8443/", "https://[2001:db8::1]:8443", 8443),
        )
        for raw, expected, port in cases:
            with self.subTest(raw=raw):
                result = normalizeServiceUrl(raw, flag="--auth-url")
                self.assertEqual(result, expected)
                reparsed = urlsplit(result)
                self.assertEqual(reparsed.hostname, "2001:db8::1")
                self.assertEqual(reparsed.port, port)


class _AuthServer:
    """A real HTTP server on `127.0.0.1` standing in for an Auth API Server.

    `POST /cli/exchange` answers a session; `POST /auth/user-token` answers
    `userTokenStatus`, with a compact JWT whose payload names `sub` when 200.
    Every request path is recorded.
    """

    def __init__(self, *, userTokenStatus: int, subject: str = _ACCOUNT_ID) -> None:
        owner = self
        self.paths: list[str] = []
        self.cookies: list[str | None] = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 - http.server's name
                length = int(self.headers.get("Content-Length") or 0)
                if length:
                    self.rfile.read(length)
                owner.paths.append(self.path)
                owner.cookies.append(self.headers.get("Cookie"))
                if self.path == "/cli/exchange":
                    self._answer(
                        200,
                        {
                            "cookie_name": "actgraph_session",
                            "session_cookie": "v1.c2Vzc2lvbg.sig",
                            "expires_at_unix": _NOW_UNIX + 3600,
                            "display_email": "person@example.com",
                        },
                    )
                elif self.path == "/auth/user-token" and userTokenStatus == 200:
                    payload = base64.urlsafe_b64encode(
                        json.dumps({"sub": subject, "organization_id": "org-1"}).encode()
                    ).rstrip(b"=").decode()
                    self._answer(200, {"token": f"eyJhbGciOiJFZERTQSJ9.{payload}.c2ln", "expires_at_unix": _NOW_UNIX + 600})
                else:
                    self._answer(userTokenStatus if self.path == "/auth/user-token" else 404, {"detail": "Not Found"})

            def _answer(self, status: int, body: dict) -> None:
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, format: str, *args) -> None:  # noqa: A002
                logging.getLogger(__name__).info(f"auth server: {format % args}")

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.origin = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=30)


class AuthLoginAccountTest(unittest.TestCase):
    """`runLogin` end to end over real HTTP: the exchange, the user token for
    the account id, and the account row in the real store."""

    def setUp(self) -> None:
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        self._configDir = Path(tempDir.name) / "config"
        self._environ = {CONFIG_DIR_ENV_VAR: str(self._configDir)}

    def _login(self, server: _AuthServer):
        return runLogin(
            email="person@example.com",
            authUrl=server.origin,
            appUrl=None,
            noBrowser=True,
            devDomain=_DEV_DOMAIN,
            io=LoginIo(
                environ=self._environ,
                platform="linux",
                openBrowser=lambda url: False,
                stdin=io.StringIO("pasted-code-0123456789\n"),
                stderr=io.StringIO(),
                urlopen=urllib.request.urlopen,
                watchStdin=False,
                userAgent="lumectl/9.9.9 (Linux x86_64)",
                wallClock=lambda: float(_NOW_UNIX),
            ),
        )

    def test_loginStoresTheAccountUnderTheUserTokensSub(self) -> None:
        server = _AuthServer(userTokenStatus=200)
        self.addCleanup(server.stop)

        response = self._login(server)

        self.assertEqual(response.message, "Signed in as person@example.com")
        self.assertEqual(server.paths, ["/cli/exchange", "/auth/user-token"])
        # The user token was asked for with the session just obtained.
        self.assertEqual(server.cookies[1], "actgraph_session=v1.c2Vzc2lvbg.sig")
        with LocalStateStore.open(self._configDir) as store:
            account = store.readActiveAccount(_DEV_DOMAIN)
        self.assertEqual(account.accountId, _ACCOUNT_ID)
        self.assertEqual(account.devDomain, _DEV_DOMAIN)
        self.assertEqual(account.authUrl, server.origin)
        self.assertEqual(account.sessionCookie, "v1.c2Vzc2lvbg.sig")
        self.assertEqual(account.createdAt, _NOW_UNIX)

    def test_userTokenRouteNotServedIsADependencyErrorAndStoresNothing(self) -> None:
        server = _AuthServer(userTokenStatus=404)
        self.addCleanup(server.stop)

        with self.assertRaises(LumeCliError) as raised:
            self._login(server)

        self.assertEqual(raised.exception.code, ErrorType.dependency.code)
        self.assertEqual(raised.exception.exitCode, ExitCode.dependencyError)
        self.assertIn("nothing was stored", raised.exception.message)
        self.assertNotIn("v1.c2Vzc2lvbg.sig", raised.exception.message)
        self.assertEqual(server.paths, ["/cli/exchange", "/auth/user-token"])
        self.assertFalse(databasePath(self._environ).exists())
        self.assertIsNone(readSession(environ=self._environ, devDomain=_DEV_DOMAIN))

    def test_userTokenRefusedIsADependencyErrorAndStoresNothing(self) -> None:
        # A refusal of the brand-new session (401) is still "no account id": 12.
        server = _AuthServer(userTokenStatus=401)
        self.addCleanup(server.stop)

        with self.assertRaises(LumeCliError) as raised:
            self._login(server)

        self.assertEqual(raised.exception.exitCode, ExitCode.dependencyError)
        self.assertEqual(raised.exception.details["cause_code"], ErrorType.precondition.code)
        self.assertFalse(databasePath(self._environ).exists())


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
