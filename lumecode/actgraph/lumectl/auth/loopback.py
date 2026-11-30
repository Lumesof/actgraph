"""The loopback half of `lumectl auth login`.

Two pieces live here:

- `shouldUseLoopback`, the pure decision whether the browser that will open is
  on this machine. A loopback redirect only works when it is: the Auth API
  Server sends the browser to `http://127.0.0.1:<port>/callback`, and
  `127.0.0.1` is the browser's machine, not `lumectl`'s. Over SSH or VS Code
  Remote the two differ, so those sessions copy and paste instead.
- `LoopbackListener` and `waitForCallbackOrEnter`, the one-request HTTP
  listener on `127.0.0.1` that receives `/callback?code=` or
  `/callback?error=` and sends the browser on to the frontend, and the wait
  that lets the user press Enter to abandon it.

Nothing here logs a request line: the callback URL carries the sign-in code.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import enum
from http.server import BaseHTTPRequestHandler, HTTPServer
import re
import selectors
import socketserver
import time
from typing import TextIO
from urllib.parse import parse_qs, urlencode, urlsplit

__all__ = [
    "CallbackResult",
    "LoopbackListener",
    "WaitOutcome",
    "WaitResult",
    "sanitizeReason",
    "shouldUseLoopback",
    "waitForCallbackOrEnter",
]

_LOOPBACK_HOST = "127.0.0.1"
_CALLBACK_PATH = "/callback"
_REASON_PATTERN = re.compile(r"[a-z_]{1,64}")
_FALLBACK_REASON = "auth_failed"
# A browser that connects and never sends its request line must not hold the
# single-threaded listener for the rest of the 600-second wait.
_REQUEST_READ_TIMEOUT_SECONDS = 10.0


def shouldUseLoopback(
    environ: Mapping[str, str],
    platform: str,
    noBrowser: bool,
) -> bool:
    """Whether a browser opened here will reach a listener on this machine.

    All of these must hold:

    - the platform is not Windows, which signs in by copy and paste;
    - the user did not pass `--no-browser`;
    - neither `SSH_CONNECTION` nor `SSH_TTY` is set: the terminal is remote,
      and so is any browser the user looks at;
    - no VS Code remote marker: `VSCODE_IPC_HOOK_CLI` is set, or `BROWSER`
      names VS Code's helper, inside a VS Code Remote terminal, where "open a
      browser" means the client machine's;
    - on Linux, `DISPLAY` or `WAYLAND_DISPLAY` is set; without one there is no
      local browser to open. macOS needs neither.

    `platform` is `sys.platform`. Pure: the caller passes the environment.
    """
    # The wait multiplexes stdin and the listener with `selectors`, which on Windows accepts sockets only.
    if platform == "win32":
        return False
    if noBrowser:
        return False
    if _isSet(environ, "SSH_CONNECTION") or _isSet(environ, "SSH_TTY"):
        return False
    if _isSet(environ, "VSCODE_IPC_HOOK_CLI"):
        return False
    if "vscode" in (environ.get("BROWSER") or "").lower():
        return False
    if platform.startswith("linux"):
        return _isSet(environ, "DISPLAY") or _isSet(environ, "WAYLAND_DISPLAY")
    return True


def _isSet(environ: Mapping[str, str], name: str) -> bool:
    return bool(environ.get(name))


def sanitizeReason(value: str) -> str:
    """A failure reason fit to repeat in a URL and a message, else `auth_failed`."""
    if _REASON_PATTERN.fullmatch(value):
        return value
    return _FALLBACK_REASON


@dataclass(frozen=True)
class CallbackResult:
    """What the browser delivered: exactly one of `code` and `error`."""

    code: str | None = None
    error: str | None = None

    def __repr__(self) -> str:
        # The code is a credential until it is exchanged.
        return f"CallbackResult(code={'<set>' if self.code else None}, error={self.error!r})"


class _LoopbackHttpServer(HTTPServer):
    # The port is ours alone; never share it with a stale listener.
    allow_reuse_address = False

    def __init__(self, appUrl: str | None) -> None:
        super().__init__((_LOOPBACK_HOST, 0), _CallbackRequestHandler)
        self.appUrl = appUrl
        self.result: CallbackResult | None = None

    def server_bind(self) -> None:
        # `HTTPServer.server_bind` sets `server_name` from `socket.getfqdn`, a
        # reverse DNS lookup that can stall sign-in on a slow resolver. The
        # listener only ever answers on 127.0.0.1, so name it that directly.
        socketserver.TCPServer.server_bind(self)
        self.server_name = _LOOPBACK_HOST
        self.server_port = self.socket.getsockname()[1]

    def handle_error(self, request, client_address) -> None:
        # The default prints a traceback with the peer address; a broken
        # browser connection is not worth one, and the request may carry a code.
        pass


class _CallbackRequestHandler(BaseHTTPRequestHandler):
    server: _LoopbackHttpServer
    timeout = _REQUEST_READ_TIMEOUT_SECONDS

    def do_GET(self) -> None:
        if self.server.result is not None:
            self._sendStatus(404)
            return
        parts = urlsplit(self.path)
        if parts.path != _CALLBACK_PATH:
            self._sendStatus(404)
            return
        query = parse_qs(parts.query, keep_blank_values=True)
        codes = query.get("code", [])
        errors = query.get("error", [])
        if len(codes) + len(errors) != 1:
            self._sendStatus(400)
            return
        if codes:
            self.server.result = CallbackResult(code=codes[0])
            self._finish("/cli-login/success", None)
            return
        reason = sanitizeReason(errors[0])
        self.server.result = CallbackResult(error=reason)
        self._finish("/cli-login/error", reason)

    def __getattr__(self, name: str):
        # Every other method, including ones `BaseHTTPRequestHandler` would
        # answer `501`, is a `404`: the listener exists for one GET.
        if name.startswith("do_"):
            return self._sendNotFound
        raise AttributeError(name)

    def _sendNotFound(self) -> None:
        self._sendStatus(404)

    def _finish(self, appPath: str, reason: str | None) -> None:
        appUrl = self.server.appUrl
        if appUrl is None:
            if reason is None:
                text = "Signed in. You can close this tab and return to lumectl.\n"
            else:
                text = f"Sign-in failed ({reason}). Return to lumectl for details.\n"
            self._sendText(200, text)
            return
        location = f"{appUrl}{appPath}"
        if reason is not None:
            location = f"{location}?{urlencode({'reason': reason})}"
        self.send_response(302)
        self.send_header("Location", location)
        self._sendCommonHeaders(contentLength=0)
        self.end_headers()

    def _sendStatus(self, status: int) -> None:
        self._sendText(status, f"{status}\n")

    def _sendText(self, status: int, text: str) -> None:
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self._sendCommonHeaders(contentLength=len(body))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _sendCommonHeaders(self, *, contentLength: int) -> None:
        self.send_header("Content-Length", str(contentLength))
        self.send_header("Cache-Control", "no-store")
        # The callback URL carries the code; the next page must not see it.
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Connection", "close")

    def log_message(self, format: str, *args) -> None:
        # The request line carries the sign-in code. Log nothing.
        pass


class LoopbackListener:
    """A one-callback HTTP listener on `127.0.0.1` and a port the OS picks.

    Bound in the constructor, so the port exists before the sign-in URL that
    names it is built. `appUrl` is where the browser goes next
    (`{appUrl}/cli-login/success` or `/cli-login/error?reason=`); `None`
    answers with a plain-text page instead.
    """

    def __init__(self, appUrl: str | None) -> None:
        self._server = _LoopbackHttpServer(appUrl)
        self._closed = False

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    def fileno(self) -> int:
        return self._server.fileno()

    def handleOneRequest(self) -> CallbackResult | None:
        """Serve one pending connection; the result once a callback arrived.

        Call only when the socket is readable. A `404` or `400` returns `None`
        and leaves the listener open for the next request.
        """
        self._server.handle_request()
        return self._server.result

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._server.server_close()

    def __enter__(self) -> LoopbackListener:
        return self

    def __exit__(self, *excInfo) -> None:
        self.close()


class WaitOutcome(enum.Enum):
    CALLBACK = "callback"
    ENTER = "enter"
    TIMEOUT = "timeout"


@dataclass(frozen=True)
class WaitResult:
    outcome: WaitOutcome
    callback: CallbackResult | None = None


def waitForCallbackOrEnter(
    listener: LoopbackListener,
    *,
    stdin: TextIO | None,
    timeoutSeconds: float,
    clock: Callable[[], float] = time.monotonic,
) -> WaitResult:
    """Wait for the browser's callback, a line on `stdin`, or the deadline.

    `stdin` is watched only when given; a line on it, empty or not, is the user
    asking for a link to open elsewhere. End of input stops the watch and keeps
    waiting for the browser. Requests that are not the callback (`404`, `400`)
    are answered and the wait goes on.
    """
    deadline = clock() + timeoutSeconds
    with selectors.DefaultSelector() as selector:
        selector.register(listener, selectors.EVENT_READ, "listener")
        if stdin is not None:
            selector.register(stdin, selectors.EVENT_READ, "stdin")
        while True:
            remaining = deadline - clock()
            if remaining <= 0:
                return WaitResult(WaitOutcome.TIMEOUT)
            for key, _ in selector.select(timeout=remaining):
                if key.data == "stdin":
                    line = stdin.readline()
                    if line:
                        return WaitResult(WaitOutcome.ENTER)
                    selector.unregister(stdin)
                    continue
                result = listener.handleOneRequest()
                if result is not None:
                    return WaitResult(WaitOutcome.CALLBACK, callback=result)
