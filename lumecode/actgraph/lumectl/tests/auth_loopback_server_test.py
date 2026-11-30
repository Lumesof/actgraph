from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import errno
import http.client
import io
import json
import logging
import os
from pathlib import Path
import socket
import tempfile
import threading
import unittest
import urllib.request
import urllib.response
from urllib.parse import parse_qs, quote, urlsplit

from lumecode.actgraph.lumectl.auth.login import LoginIo, buildSigninUrl, runLogin
from lumecode.actgraph.lumectl.auth.loopback import (
    LoopbackListener,
    WaitOutcome,
    waitForCallbackOrEnter,
)
from lumecode.actgraph.lumectl.auth.pkce import buildChallenge
from lumecode.actgraph.lumectl.auth.session_store import readSession
from lumecode.actgraph.lumectl.auth.user_token_source import buildOpener
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError
from lumecode.actgraph.local_state.local_state import CONFIG_DIR_ENV_VAR, DATABASE_FILE_NAME
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

_APP_URL = "https://app.lumesof-staging.dev"
_DEV_DOMAIN = "lumesof-staging.dev"
_ACCOUNT_ID = "user:loopback-test"
_WAIT_SECONDS = 30.0
_USER_AGENT = "lumectl/9.9.9 (Linux x86_64)"


def _signinParams(url: str, *, appUrl: str = _APP_URL) -> dict[str, list[str]]:
    """The parameters of a web-app sign-in URL, which carries them in the fragment only."""
    parts = urlsplit(url)
    if f"{parts.scheme}://{parts.netloc}" != appUrl or parts.path != "/cli/signin":
        raise AssertionError(f"not the app's /cli/signin page: {url}")
    if parts.query:
        raise AssertionError(f"sign-in parameters leaked into the query: {url}")
    return parse_qs(parts.fragment, strict_parsing=True)


def _request(port: int, method: str, path: str) -> http.client.HTTPResponse:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    connection.request(method, path)
    response = connection.getresponse()
    response.read()
    connection.close()
    return response


class _Pipe:
    """A real file descriptor pair, as a terminal's stdin would be."""

    def __init__(self) -> None:
        readFd, writeFd = os.pipe()
        self.reader = os.fdopen(readFd, "r", encoding="utf-8")
        self._writer = os.fdopen(writeFd, "w", encoding="utf-8")

    def write(self, text: str) -> None:
        self._writer.write(text)
        self._writer.flush()

    def closeWriter(self) -> None:
        self._writer.close()

    def close(self) -> None:
        if not self._writer.closed:
            self._writer.close()
        self.reader.close()


class AuthLoopbackServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self._executor = ThreadPoolExecutor(max_workers=1)
        self.addCleanup(self._executor.shutdown, wait=True)

    def _startWait(self, listener: LoopbackListener, *, stdin=None, timeoutSeconds: float = _WAIT_SECONDS):
        return self._executor.submit(
            waitForCallbackOrEnter,
            listener,
            stdin=stdin,
            timeoutSeconds=timeoutSeconds,
        )

    def test_listenerBindsLoopbackOnAnEphemeralPort(self) -> None:
        with LoopbackListener(_APP_URL) as listener:
            self.assertGreater(listener.port, 0)
            self.assertEqual(listener._server.server_address[0], "127.0.0.1")
            self.assertEqual(listener._server.server_name, "127.0.0.1")
            self.assertEqual(listener._server.server_port, listener.port)

    def test_codeCallbackRedirectsToSuccessAfterIgnoringOtherRequests(self) -> None:
        with LoopbackListener(_APP_URL) as listener:
            waiting = self._startWait(listener)

            favicon = _request(listener.port, "GET", "/favicon.ico")
            both = _request(listener.port, "GET", "/callback?code=abc&error=auth_failed")
            neither = _request(listener.port, "GET", "/callback")
            twoCodes = _request(listener.port, "GET", "/callback?code=a&code=b")
            post = _request(listener.port, "POST", "/callback?code=abc")
            unknownMethod = _request(listener.port, "BREW", "/callback?code=abc")
            self.assertFalse(waiting.done())
            callback = _request(listener.port, "GET", "/callback?code=the-sign-in-code_123")
            result = waiting.result(timeout=_WAIT_SECONDS)

        self.assertEqual(favicon.status, 404)
        self.assertEqual(both.status, 400)
        self.assertEqual(neither.status, 400)
        self.assertEqual(twoCodes.status, 400)
        self.assertEqual(post.status, 404)
        self.assertEqual(unknownMethod.status, 404)
        self.assertEqual(callback.status, 302)
        self.assertEqual(callback.getheader("Location"), f"{_APP_URL}/cli-login/success")
        self.assertEqual(callback.getheader("Content-Length"), "0")
        self.assertEqual(callback.getheader("Referrer-Policy"), "no-referrer")
        self.assertEqual(result.outcome, WaitOutcome.CALLBACK)
        self.assertEqual(result.callback.code, "the-sign-in-code_123")
        self.assertIsNone(result.callback.error)

    def test_listenerStopsAfterTheCallback(self) -> None:
        listener = LoopbackListener(_APP_URL)
        port = listener.port
        with listener:
            waiting = self._startWait(listener)
            _request(port, "GET", "/callback?code=abc")
            waiting.result(timeout=_WAIT_SECONDS)
        with self.assertRaises(ConnectionRefusedError):
            _request(port, "GET", "/callback?code=again")

    def test_errorCallbackRedirectsToErrorPageWithSanitizedReason(self) -> None:
        cases = [
            ("account_disabled", "account_disabled"),
            ("Not-A-Reason", "auth_failed"),
            ("a" * 65, "auth_failed"),
            ("", "auth_failed"),
            ("x&reason=no_account", "auth_failed"),
        ]
        for sent, expected in cases:
            with self.subTest(sent=sent):
                with LoopbackListener(_APP_URL) as listener:
                    waiting = self._startWait(listener)
                    query = f"error={quote(sent, safe='')}"
                    response = _request(listener.port, "GET", f"/callback?{query}")
                    result = waiting.result(timeout=_WAIT_SECONDS)
                self.assertEqual(response.status, 302)
                self.assertEqual(
                    response.getheader("Location"),
                    f"{_APP_URL}/cli-login/error?reason={expected}",
                )
                self.assertEqual(result.outcome, WaitOutcome.CALLBACK)
                self.assertEqual(result.callback.error, expected)
                self.assertIsNone(result.callback.code)

    def test_withoutAppUrlAnswersPlainText(self) -> None:
        with LoopbackListener(None) as listener:
            waiting = self._startWait(listener)
            connection = http.client.HTTPConnection("127.0.0.1", listener.port, timeout=10)
            connection.request("GET", "/callback?code=abc")
            response = connection.getresponse()
            body = response.read().decode("utf-8")
            connection.close()
            waiting.result(timeout=_WAIT_SECONDS)

        self.assertEqual(response.status, 200)
        self.assertIsNone(response.getheader("Location"))
        self.assertTrue(response.getheader("Content-Type").startswith("text/plain"))
        self.assertIn("Signed in", body)

    def test_enterOnStdinAbandonsTheWait(self) -> None:
        pipe = _Pipe()
        self.addCleanup(pipe.close)
        with LoopbackListener(_APP_URL) as listener:
            waiting = self._startWait(listener, stdin=pipe.reader)
            pipe.write("\n")
            result = waiting.result(timeout=_WAIT_SECONDS)
        self.assertEqual(result.outcome, WaitOutcome.ENTER)
        self.assertIsNone(result.callback)

    def test_endOfInputKeepsWaitingForTheBrowser(self) -> None:
        pipe = _Pipe()
        self.addCleanup(pipe.close)
        with LoopbackListener(_APP_URL) as listener:
            waiting = self._startWait(listener, stdin=pipe.reader)
            pipe.closeWriter()
            _request(listener.port, "GET", "/favicon.ico")
            self.assertFalse(waiting.done())
            _request(listener.port, "GET", "/callback?code=abc")
            result = waiting.result(timeout=_WAIT_SECONDS)
        self.assertEqual(result.outcome, WaitOutcome.CALLBACK)

    def test_waitTimesOut(self) -> None:
        with LoopbackListener(_APP_URL) as listener:
            result = waitForCallbackOrEnter(listener, stdin=None, timeoutSeconds=0.2)
        self.assertEqual(result.outcome, WaitOutcome.TIMEOUT)


class _ExchangeRecorder:
    """Stands in for the outbound HTTPS call only: records it, answers 200."""

    def __init__(self) -> None:
        self.requests = []

    def __call__(self, request, timeout):
        self.requests.append((request, timeout))
        return io.BytesIO(
            json.dumps(
                {
                    "cookie_name": "actgraph_session",
                    "session_cookie": "v1.c2Vzc2lvbg.sig",
                    "expires_at_unix": 1_900_000_000,
                    "display_email": "person@example.com",
                }
            ).encode("utf-8")
        )


class _UserTokenAnswer(urllib.request.BaseHandler):
    """Stands in for the outbound `POST /auth/user-token` only, at urllib's
    transport seam: answers 200 with a compact JWT whose `sub` is
    `_ACCOUNT_ID`, and records each request."""

    # Before urllib's own `HTTPSHandler` (500), so no request leaves the process.
    handler_order = 100

    def __init__(self) -> None:
        self.requests: list[urllib.request.Request] = []

    @classmethod
    def opener(cls) -> urllib.request.OpenerDirector:
        return buildOpener(cls())

    def https_open(self, request: urllib.request.Request):
        self.requests.append(request)
        if urlsplit(request.full_url).path != "/auth/user-token":
            raise AssertionError(f"unexpected request {request.full_url}")
        payload = base64.urlsafe_b64encode(
            json.dumps({"sub": _ACCOUNT_ID, "organization_id": "org-1"}).encode()
        ).rstrip(b"=").decode()
        body = json.dumps({"token": f"eyJhbGciOiJFZERTQSJ9.{payload}.c2ln", "expires_at_unix": 1_900_000_000})
        response = urllib.response.addinfourl(
            io.BytesIO(body.encode()),
            http.client.HTTPMessage(),
            request.full_url,
            200,
        )
        response.msg = "OK"
        return response


class AuthLoginEnterFallbackTest(unittest.TestCase):
    def test_enterSwitchesToAPortlessPasteAttemptWithAFreshVerifier(self) -> None:
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        pipe = _Pipe()
        self.addCleanup(pipe.close)
        openedUrls = []

        def openBrowser(url: str) -> bool:
            # A browser that "opened" and never arrives; the user presses
            # Enter, then pastes the code from the second attempt.
            openedUrls.append(url)
            pipe.write("\n")
            pipe.write("pasted-code-0123456789\n")
            return True

        stderr = io.StringIO()
        exchange = _ExchangeRecorder()
        loginIo = LoginIo(
            environ={CONFIG_DIR_ENV_VAR: tempDir.name, "DISPLAY": ":0"},
            platform="linux",
            openBrowser=openBrowser,
            stdin=pipe.reader,
            stderr=stderr,
            urlopen=exchange,
            userTokenOpener=_UserTokenAnswer.opener(),
            watchStdin=True,
            userAgent=_USER_AGENT,
            loopbackTimeoutSeconds=_WAIT_SECONDS,
        )

        response = runLogin(
            email="person@example.com",
            authUrl="https://auth.api.lumesof-staging.dev",
            appUrl=None,
            noBrowser=False,
            devDomain=_DEV_DOMAIN,
            io=loginIo,
        )

        # The browser was sent to the web app's page, not straight to the Auth API Server.
        self.assertEqual(len(openedUrls), 1)
        loopbackQuery = _signinParams(openedUrls[0])
        self.assertIn("redirect_port", loopbackQuery)
        self.assertEqual(loopbackQuery["email"], ["person@example.com"])
        printed = stderr.getvalue()
        self.assertIn("Opened your browser. If nothing appeared, press Enter", printed)
        pasteUrl = next(
            line.strip() for line in printed.splitlines() if line.strip().startswith("https://")
        )
        # The printed link is the web app's page too.
        pasteQuery = _signinParams(pasteUrl)
        self.assertNotIn("redirect_port", pasteQuery)
        self.assertEqual(pasteQuery["mode"], ["cli"])
        self.assertEqual(pasteQuery["code_challenge_method"], ["S256"])
        self.assertNotEqual(pasteQuery["code_challenge"], loopbackQuery["code_challenge"])

        self.assertEqual(len(exchange.requests), 1)
        request, timeout = exchange.requests[0]
        self.assertEqual(request.full_url, "https://auth.api.lumesof-staging.dev/cli/exchange")
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(request.get_header("Content-type"), "application/json")
        self.assertEqual(request.get_header("User-agent"), _USER_AGENT)
        self.assertEqual(timeout, 30.0)
        sent = json.loads(request.data)
        self.assertEqual(sent["code"], "pasted-code-0123456789")
        self.assertEqual(buildChallenge(sent["verifier"]), pasteQuery["code_challenge"][0])

        self.assertEqual(response.message, "Signed in as person@example.com")
        self.assertNotIn("v1.c2Vzc2lvbg.sig", json.dumps(response.data))
        self.assertNotIn("v1.c2Vzc2lvbg.sig", printed)
        stored = readSession(environ=loginIo.environ, devDomain=_DEV_DOMAIN)
        self.assertEqual(stored.sessionCookie, "v1.c2Vzc2lvbg.sig")
        self.assertEqual(stored.authUrl, "https://auth.api.lumesof-staging.dev")
        self.assertTrue(Path(tempDir.name, DATABASE_FILE_NAME).exists())


class _MalformedHttpServer:
    """A real TCP server on 127.0.0.1 that answers one request with `answer`, then closes.

    The default `answer` is a broken status line.
    """

    def __init__(self, answer: bytes = b"garbage\r\n\r\n") -> None:
        self._answer = answer
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.listen(1)
        self.port = self._socket.getsockname()[1]
        self.received = b""
        self._thread = threading.Thread(target=self._serveOne, daemon=True)
        self._thread.start()

    def _serveOne(self) -> None:
        connection, _ = self._socket.accept()
        with connection:
            connection.settimeout(10)
            data = b""
            while b"\r\n\r\n" not in data:
                chunk = connection.recv(65536)
                if not chunk:
                    break
                data += chunk
            head, _, body = data.partition(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n"):
                name, _, value = line.partition(b":")
                if name.strip().lower() == b"content-length":
                    length = int(value.strip())
            while len(body) < length:
                chunk = connection.recv(65536)
                if not chunk:
                    break
                body += chunk
            self.received = head + b"\r\n\r\n" + body
            connection.sendall(self._answer)

    def close(self) -> None:
        self._thread.join(timeout=10)
        self._socket.close()


class AuthLoginExchangeTransportTest(unittest.TestCase):
    def test_malformedExchangeResponseIsADependencyError(self) -> None:
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        server = _MalformedHttpServer()
        self.addCleanup(server.close)
        authUrl = f"http://127.0.0.1:{server.port}"
        stderr = io.StringIO()
        loginIo = LoginIo(
            environ={CONFIG_DIR_ENV_VAR: tempDir.name},
            platform="linux",
            openBrowser=lambda url: False,
            stdin=io.StringIO("pasted-code-0123456789\n"),
            stderr=stderr,
            urlopen=urllib.request.urlopen,
            watchStdin=False,
            userAgent=_USER_AGENT,
        )

        with self.assertRaises(LumeCliError) as raised:
            runLogin(
                email="person@example.com",
                authUrl=authUrl,
                appUrl=None,
                noBrowser=True,
                devDomain=_DEV_DOMAIN,
            io=loginIo,
            )

        self.assertEqual(raised.exception.code, ErrorType.dependency.code)
        self.assertEqual(raised.exception.exitCode, ExitCode.dependencyError)
        self.assertIn(f"Cannot reach the Auth API Server at {authUrl}", raised.exception.message)
        server.close()
        self.assertTrue(server.received.startswith(b"POST /cli/exchange "))
        self.assertIn(b'"code": "pasted-code-0123456789"', server.received)
        self.assertIsNone(readSession(environ=loginIo.environ, devDomain=_DEV_DOMAIN))

    def test_truncatedErrorBodyIsARefusalWithoutAReason(self) -> None:
        # Promises 100 bytes of body, sends 9, closes: reading it raises `IncompleteRead`.
        server = _MalformedHttpServer(
            answer=(
                b"HTTP/1.1 400 Bad Request\r\n"
                b"Content-Length: 100\r\n"
                b"Content-Type: application/json\r\n"
                b"\r\n"
                b'{"reason"'
            )
        )
        authUrl, raised, loginIo = self._pasteLoginAgainst(server)

        self.assertEqual(raised.code, ErrorType.dependency.code)
        self.assertEqual(raised.exitCode, ExitCode.dependencyError)
        self.assertEqual(raised.message, _refusedWithoutReason(authUrl, 400))
        self.assertEqual(raised.details, {"http_status": 400})
        self.assertTrue(server.received.startswith(b"POST /cli/exchange "))
        self.assertIsNone(readSession(environ=loginIo.environ, devDomain=_DEV_DOMAIN))

    def test_htmlRefusalSaysSomethingInFrontBlockedTheRequest(self) -> None:
        # What Cloudflare's Browser Integrity Check answers: a 403 page, no JSON.
        page = b"<!DOCTYPE html><html><head><title>Attention Required!</title></head></html>"
        server = _MalformedHttpServer(
            answer=(
                b"HTTP/1.1 403 Forbidden\r\n"
                b"Content-Type: text/html; charset=UTF-8\r\n"
                + f"Content-Length: {len(page)}\r\n".encode("ascii")
                + b"Connection: close\r\n"
                b"\r\n"
                + page
            )
        )
        authUrl, raised, loginIo = self._pasteLoginAgainst(server)

        self.assertEqual(raised.code, ErrorType.dependency.code)
        self.assertEqual(raised.exitCode, ExitCode.dependencyError)
        self.assertEqual(
            raised.message,
            f"The Auth API Server at {authUrl} refused the request (HTTP 403) without a "
            "sign-in reason. A proxy or firewall in front of it may be blocking lumectl.",
        )
        self.assertEqual(raised.details, {"http_status": 403})
        # On the wire: the exchange, carrying lumectl's own User-Agent.
        self.assertTrue(server.received.startswith(b"POST /cli/exchange "))
        self.assertIn(f"\r\nUser-Agent: {_USER_AGENT}\r\n".encode("ascii"), server.received)
        self.assertNotIn(b"Python-urllib", server.received)
        self.assertIsNone(readSession(environ=loginIo.environ, devDomain=_DEV_DOMAIN))

    def test_jsonReasonKeepsItsMapping(self) -> None:
        body = json.dumps({"reason": "code_invalid"}).encode("utf-8")
        server = _MalformedHttpServer(
            answer=(
                b"HTTP/1.1 400 Bad Request\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("ascii")
                + b"Connection: close\r\n"
                b"\r\n"
                + body
            )
        )
        _, raised, loginIo = self._pasteLoginAgainst(server)

        self.assertEqual(raised.code, ErrorType.precondition.code)
        self.assertEqual(raised.exitCode, ExitCode.preconditionError)
        self.assertIn("The sign-in code is not valid", raised.message)
        self.assertEqual(raised.details, {"reason": "code_invalid"})
        self.assertIsNone(readSession(environ=loginIo.environ, devDomain=_DEV_DOMAIN))

    def _pasteLoginAgainst(self, server: _MalformedHttpServer) -> tuple[str, LumeCliError, LoginIo]:
        """A `--no-browser` login whose exchange goes to `server`; the error it raised."""
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        self.addCleanup(server.close)
        authUrl = f"http://127.0.0.1:{server.port}"
        loginIo = LoginIo(
            environ={CONFIG_DIR_ENV_VAR: tempDir.name},
            platform="linux",
            openBrowser=lambda url: False,
            stdin=io.StringIO("pasted-code-0123456789\n"),
            stderr=io.StringIO(),
            urlopen=urllib.request.urlopen,
            watchStdin=False,
            userAgent=_USER_AGENT,
        )
        with self.assertRaises(LumeCliError) as raised:
            runLogin(
                email="person@example.com",
                authUrl=authUrl,
                appUrl=None,
                noBrowser=True,
                devDomain=_DEV_DOMAIN,
            io=loginIo,
            )
        server.close()
        return authUrl, raised.exception, loginIo


def _refusedWithoutReason(authUrl: str, status: int) -> str:
    return (
        f"The Auth API Server at {authUrl} refused the request (HTTP {status}) without a "
        "sign-in reason. A proxy or firewall in front of it may be blocking lumectl."
    )


class AuthLoginListenerFailureTest(unittest.TestCase):
    def test_listenerFailureFallsBackToPaste(self) -> None:
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        openedUrls = []
        listenerApps = []

        def openBrowser(url: str) -> bool:
            openedUrls.append(url)
            return True

        def failingListener(appUrl: str | None) -> LoopbackListener:
            listenerApps.append(appUrl)
            raise OSError(errno.EADDRNOTAVAIL, "Cannot assign requested address")

        stderr = io.StringIO()
        exchange = _ExchangeRecorder()
        loginIo = LoginIo(
            environ={CONFIG_DIR_ENV_VAR: tempDir.name, "DISPLAY": ":0"},
            platform="linux",
            openBrowser=openBrowser,
            stdin=io.StringIO("pasted-code-0123456789\n"),
            stderr=stderr,
            urlopen=exchange,
            userTokenOpener=_UserTokenAnswer.opener(),
            watchStdin=True,
            userAgent=_USER_AGENT,
            listenerFactory=failingListener,
            loopbackTimeoutSeconds=_WAIT_SECONDS,
        )

        response = runLogin(
            email="person@example.com",
            authUrl="https://auth.api.lumesof-staging.dev",
            appUrl=None,
            noBrowser=False,
            devDomain=_DEV_DOMAIN,
            io=loginIo,
        )

        # The loopback was attempted (with the derived app URL) and the browser never opened.
        self.assertEqual(listenerApps, [_APP_URL])
        self.assertEqual(openedUrls, [])
        printed = stderr.getvalue()
        self.assertIn(
            "Could not start a local listener for the browser to return to; "
            "continuing with a link to open anywhere.\n",
            printed,
        )
        self.assertIn("Paste the code shown in your browser: ", printed)
        pasteUrl = next(
            line.strip() for line in printed.splitlines() if line.strip().startswith("https://")
        )
        pasteQuery = _signinParams(pasteUrl)
        self.assertNotIn("redirect_port", pasteQuery)

        self.assertEqual(len(exchange.requests), 1)
        sent = json.loads(exchange.requests[0][0].data)
        self.assertEqual(sent["code"], "pasted-code-0123456789")
        self.assertEqual(buildChallenge(sent["verifier"]), pasteQuery["code_challenge"][0])
        self.assertEqual(response.message, "Signed in as person@example.com")
        stored = readSession(environ=loginIo.environ, devDomain=_DEV_DOMAIN)
        self.assertEqual(stored.sessionCookie, "v1.c2Vzc2lvbg.sig")
        self.assertEqual(stored.authUrl, "https://auth.api.lumesof-staging.dev")


class AuthSigninUrlTest(unittest.TestCase):
    _CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"

    def test_appUrlCarriesTheParametersInTheFragment(self) -> None:
        url = buildSigninUrl(
            "https://auth.api.lumesof-staging.dev",
            appUrl=_APP_URL,
            email="person+cli@example.com",
            challenge=self._CHALLENGE,
            redirectPort=49152,
        )

        parts = urlsplit(url)
        self.assertEqual(f"{parts.scheme}://{parts.netloc}{parts.path}", f"{_APP_URL}/cli/signin")
        self.assertEqual(parts.query, "")
        self.assertEqual(
            parse_qs(parts.fragment, strict_parsing=True),
            {
                "email": ["person+cli@example.com"],
                "mode": ["cli"],
                "code_challenge": [self._CHALLENGE],
                "code_challenge_method": ["S256"],
                "redirect_port": ["49152"],
            },
        )

    def test_appUrlWithoutAPortOmitsIt(self) -> None:
        url = buildSigninUrl(
            "https://auth.api.lumesof-staging.dev",
            appUrl=_APP_URL,
            email="person@example.com",
            challenge=self._CHALLENGE,
            redirectPort=None,
        )

        self.assertEqual(
            _signinParams(url),
            {
                "email": ["person@example.com"],
                "mode": ["cli"],
                "code_challenge": [self._CHALLENGE],
                "code_challenge_method": ["S256"],
            },
        )

    def test_noAppUrlIsTheAuthServersSignin(self) -> None:
        url = buildSigninUrl(
            "https://signin.example.com",
            appUrl=None,
            email="person@example.com",
            challenge=self._CHALLENGE,
            redirectPort=49152,
        )

        self.assertEqual(
            url,
            "https://signin.example.com/signin?email=person%40example.com&mode=cli"
            f"&code_challenge={self._CHALLENGE}&code_challenge_method=S256&redirect_port=49152",
        )


class AuthLoginPrintedLinkTest(unittest.TestCase):
    def test_pastePrintsTheAppPageDerivedFromTheAuthUrl(self) -> None:
        printed = self._pasteLogin(authUrl="https://auth.api.lumesof-staging.dev")

        self.assertIn(f"    {_APP_URL}/cli/signin#email=person%40example.com&mode=cli&", printed)

    def test_pastePrintsTheAuthServersSigninWhenNoAppUrlCanBeDerived(self) -> None:
        printed = self._pasteLogin(authUrl="https://signin.example.com")

        link = next(line.strip() for line in printed.splitlines() if "example.com/" in line)
        parts = urlsplit(link)
        self.assertEqual(f"{parts.scheme}://{parts.netloc}{parts.path}", "https://signin.example.com/signin")
        self.assertEqual(parts.fragment, "")
        self.assertEqual(parse_qs(parts.query)["mode"], ["cli"])
        self.assertNotIn("/cli/signin", printed)

    def _pasteLogin(self, *, authUrl: str) -> str:
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        stderr = io.StringIO()
        exchange = _ExchangeRecorder()
        runLogin(
            email="person@example.com",
            authUrl=authUrl,
            appUrl=None,
            noBrowser=True,
            devDomain=_DEV_DOMAIN,
            io=LoginIo(
                environ={CONFIG_DIR_ENV_VAR: tempDir.name},
                platform="linux",
                openBrowser=lambda url: False,
                stdin=io.StringIO("pasted-code-0123456789\n"),
                stderr=stderr,
                urlopen=exchange,
                userTokenOpener=_UserTokenAnswer.opener(),
                watchStdin=False,
                userAgent=_USER_AGENT,
            ),
        )
        self.assertEqual(exchange.requests[0][0].full_url, f"{authUrl}/cli/exchange")
        return stderr.getvalue()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
