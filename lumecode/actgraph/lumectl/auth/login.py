"""`lumectl auth login`, `lumectl auth print-session` and `lumectl auth list`.

The sign-in is the Auth API Server's `mode=cli` flow (`AUTH_API_SERVER_DESIGN.md`):

1. Make a PKCE verifier and its S256 challenge.
2. When the browser is on this machine (`loopback.shouldUseLoopback`), bind a
   listener on `127.0.0.1`, open the sign-in URL with `redirect_port=<port>`
   and wait for the browser to arrive at `/callback?code=` or
   `/callback?error=`. Enter abandons the wait for the copy-and-paste path.
3. Otherwise print the same URL without a port and read the code the browser
   page shows.

The sign-in URL is the web app's `{app}/cli/signin#email=...&mode=cli&
code_challenge=...`, a page that shows progress at once and hands off to the
Auth API Server's `/signin?<same parameters>`. The parameters ride in the
fragment, which a browser never sends, so the app's host never sees the email
or the challenge. Without an app URL it is `{auth}/signin?<parameters>`.
4. `POST /cli/exchange {code, verifier}`, with lumectl's `User-Agent`
   (`io.userAgent`), returns the session.
5. `POST /auth/user-token` with the new session cookie (`UserTokenSource`)
   returns a user token whose `sub` is the account id. The account is then
   stored in `tab_accounts` of `lumectl`'s `0600` local state database
   (`session_store`), as the active account of the current dev domain. No
   user token, no account: the sign-in fails with exit `12` and stores
   nothing.

A code is useless without the verifier, which only this process holds. The
session cookie never appears in a log, a printed message or a `CommandResponse`;
`print-session` is the one deliberate exception, on stdout, and it refuses a
workload account, which has no session. `auth list` reads `StoredAccount`s,
which carry no cookie, and shows each one's kind (`user` or `workload`).
`auth login --cred-file` is `workload_login.py`.

Everything that touches the outside world is injected through `LoginIo` so the
tests drive the real flow with a scripted browser and terminal.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import http.client
import json
import os
import re
import ssl
import sys
import time
from typing import Any, TextIO
import urllib.error
import urllib.request
from urllib.parse import urlencode, urlsplit
import webbrowser

from lumecode.actgraph.lumectl.auth.loopback import (
    LoopbackListener,
    WaitOutcome,
    sanitizeReason,
    shouldUseLoopback,
    waitForCallbackOrEnter,
)
from lumecode.actgraph.lumectl.auth.pkce import PkcePair, newPkcePair
from lumecode.actgraph.lumectl.auth.private_access_tls import privateAccessSslContext
from lumecode.actgraph.lumectl.auth.session_store import (
    StoredAccount,
    StoredSession,
    listSessions,
    requireUsableSession,
    writeSession,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.printable import printable
from lumecode.actgraph.lumectl.core.types import CommandResponse, RawOutput

__all__ = [
    "LOOPBACK_TIMEOUT_SECONDS",
    "LoginIo",
    "buildSigninUrl",
    "deriveAppUrl",
    "normalizeServiceUrl",
    "runLogin",
    "runPrintSession",
]

LOOPBACK_TIMEOUT_SECONDS = 600.0
EXCHANGE_TIMEOUT_SECONDS = 30.0

_AUTH_HOST_PREFIX = "auth.api."
_APP_HOST_PREFIX = "app."
_LOCAL_HTTP_HOSTS = frozenset({"127.0.0.1", "localhost"})
_PASTED_CODE_PATTERN = re.compile(r"[A-Za-z0-9_-]{16,128}")
# The first prompt plus this many more.
_PASTE_REPROMPTS = 3
_OPENED_BROWSER_MESSAGE = (
    "Opened your browser. If nothing appeared, press Enter for a link you can open anywhere."
)
_PASTE_PROMPT = "Paste the code shown in your browser: "
_LISTENER_FAILED_MESSAGE = (
    "Could not start a local listener for the browser to return to; "
    "continuing with a link to open anywhere."
)

# The wire reasons of `/cli/exchange` and of the `mode=cli` start and callback
# failures (AUTH_API_SERVER_DESIGN.md, Browser And CLI Frontend Contract), as
# the user reads them.
_REASON_MESSAGES: dict[str, tuple[ErrorType, str]] = {
    "code_invalid": (
        ErrorType.precondition,
        "The sign-in code is not valid: it was already used, mistyped, or belongs "
        "to another sign-in. Run `lumectl auth login` again.",
    ),
    "code_expired": (
        ErrorType.precondition,
        "The sign-in code expired before it was used. Run `lumectl auth login` again.",
    ),
    "account_disabled": (
        ErrorType.precondition,
        "This account is disabled and cannot sign in.",
    ),
    "no_account": (
        ErrorType.precondition,
        "No account exists for this email. Sign up in the browser first.",
    ),
    "email_mismatch": (
        ErrorType.precondition,
        "The browser signed in with a different email than the one given to --email.",
    ),
    "session_expired": (
        ErrorType.precondition,
        "The sign-in took too long and expired. Run `lumectl auth login` again.",
    ),
    "session_used": (
        ErrorType.precondition,
        "This sign-in link was already used. Run `lumectl auth login` again.",
    ),
    "invalid_email": (
        ErrorType.validation,
        "The email address is not valid.",
    ),
    "invalid_request": (
        ErrorType.validation,
        "The Auth API Server rejected the sign-in request as malformed.",
    ),
    "temporarily_unavailable": (
        ErrorType.dependency,
        "Sign-in is temporarily unavailable. Try again shortly.",
    ),
    "origin_not_allowed": (
        ErrorType.rpc,
        "The Auth API Server refused the request's origin.",
    ),
}
_GENERIC_FAILURE = (ErrorType.rpc, "Sign-in failed.")


@dataclass(frozen=True)
class LoginIo:
    """Everything `runLogin` touches outside its own process state.

    `fromProcess` is the real thing. `watchStdin` decides whether a line on
    `stdin` during the loopback wait means "give me a link instead"; the real
    process watches only a terminal, so a closed or redirected stdin does not
    abandon the browser.
    """

    environ: Mapping[str, str]
    platform: str
    openBrowser: Callable[[str], bool]
    stdin: TextIO
    stderr: TextIO
    urlopen: Callable[..., Any]
    watchStdin: bool
    # Sent on `/cli/exchange`; `lumectl` passes `core/user_agent.py`'s value.
    userAgent: str
    listenerFactory: Callable[[str | None], LoopbackListener] = LoopbackListener
    # The opener for `POST /auth/user-token` after the exchange. `None` is
    # `user_token_source.buildOpener()`, which never follows a redirect: the
    # request carries the new session cookie.
    userTokenOpener: urllib.request.OpenerDirector | None = None
    loopbackTimeoutSeconds: float = LOOPBACK_TIMEOUT_SECONDS
    clock: Callable[[], float] = field(default=time.monotonic)
    wallClock: Callable[[], float] = field(default=time.time)

    @classmethod
    def fromProcess(cls, *, userAgent: str) -> LoginIo:
        context = privateAccessSslContext(
            ssl.create_default_context,
            environ=os.environ,
            platform=sys.platform,
        )
        opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=context))
        return cls(
            environ=os.environ,
            platform=sys.platform,
            openBrowser=webbrowser.open,
            stdin=sys.stdin,
            stderr=sys.stderr,
            urlopen=opener.open,
            watchStdin=_isTerminal(sys.stdin),
            userAgent=userAgent,
        )


def _isTerminal(stream: TextIO) -> bool:
    try:
        return stream.isatty()
    except (AttributeError, ValueError):
        return False


def normalizeServiceUrl(value: str, *, flag: str) -> str:
    """`scheme://host[:port]`, `https` unless the host is this machine.

    Plain `http` is accepted only for `127.0.0.1` and `localhost`, which is how
    the tests reach a local server; a session cookie must never cross a network
    in the clear.
    """
    raw = (value or "").strip()
    try:
        # A malformed bracketed host or port raises `ValueError` from any of these.
        parts = urlsplit(raw)
        port = parts.port
        host = parts.hostname
        username = parts.username
        password = parts.password
    except ValueError as exc:
        raise makeError(ErrorType.validation, f"{flag} is not a valid URL: {raw!r}.") from exc
    if (
        not host
        or username is not None
        or password is not None
        or parts.path not in ("", "/")
        or parts.query
        or parts.fragment
    ):
        raise makeError(
            ErrorType.validation,
            f"{flag} must be a bare origin such as https://auth.api.lumesof.dev, got {raw!r}.",
        )
    if parts.scheme == "https":
        pass
    elif parts.scheme == "http" and host in _LOCAL_HTTP_HOSTS:
        pass
    else:
        raise makeError(
            ErrorType.validation,
            f"{flag} must use https (http is allowed only for 127.0.0.1 and localhost), got {raw!r}.",
        )
    # `hostname` drops an IPv6 literal's brackets; the origin needs them back.
    netlocHost = f"[{host}]" if ":" in host else host
    netloc = netlocHost if port is None else f"{netlocHost}:{port}"
    return f"{parts.scheme}://{netloc}"


def deriveAppUrl(authUrl: str) -> str | None:
    """`https://auth.api.<domain>` -> `https://app.<domain>`; else `None`."""
    parts = urlsplit(authUrl)
    netloc = parts.netloc
    if not netloc.startswith(_AUTH_HOST_PREFIX):
        return None
    return f"{parts.scheme}://{_APP_HOST_PREFIX}{netloc[len(_AUTH_HOST_PREFIX):]}"


def buildSigninUrl(
    authUrl: str,
    *,
    appUrl: str | None,
    email: str,
    challenge: str,
    redirectPort: int | None,
) -> str:
    params = {
        "email": email,
        "mode": "cli",
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    }
    if redirectPort is not None:
        params["redirect_port"] = str(redirectPort)
    if appUrl is not None:
        # The web app's page reads the fragment and forwards to `/signin`.
        return f"{appUrl}/cli/signin#{urlencode(params)}"
    return f"{authUrl}/signin?{urlencode(params)}"


def runLogin(
    *,
    email: str,
    authUrl: str,
    appUrl: str | None,
    noBrowser: bool,
    devDomain: str,
    io: LoginIo,
) -> CommandResponse:
    """Sign in through the browser and store the account under `devDomain`. One attempt.

    Raises `LumeCliError` on any failure, with no session written. When no
    user token can be obtained for the new session (the route is not served,
    the request is refused, the server is unreachable) it is a dependency
    error (`12`). When the session cannot be saved locally (a config error
    from `writeSession`), the server-side session is already active; fix the
    config directory and run `lumectl auth login` again.
    """
    authUrl = normalizeServiceUrl(authUrl, flag="--auth-url")
    if appUrl is not None:
        appUrl = normalizeServiceUrl(appUrl, flag="--app-url")
    else:
        appUrl = deriveAppUrl(authUrl)

    code: str | None = None
    pkce: PkcePair | None = None
    if shouldUseLoopback(io.environ, io.platform, noBrowser):
        pkce, code = _attemptLoopback(email=email, authUrl=authUrl, appUrl=appUrl, io=io)
    if code is None:
        pkce = newPkcePair()
        code = _attemptPaste(email=email, authUrl=authUrl, appUrl=appUrl, pkce=pkce, io=io)

    assert pkce is not None
    exchanged = _exchange(authUrl=authUrl, code=code, verifier=pkce.verifier, io=io)
    session = StoredSession(
        authUrl=authUrl,
        cookieName=exchanged["cookie_name"],
        sessionCookie=exchanged["session_cookie"],
        expiresAtUnix=exchanged["expires_at_unix"],
        displayEmail=exchanged["display_email"],
    )
    accountId = _accountIdFor(session, devDomain=devDomain, io=io)
    writeSession(
        session,
        accountId=accountId,
        environ=io.environ,
        devDomain=devDomain,
        nowUnix=io.wallClock(),
    )
    return CommandResponse(
        command="auth login",
        success=True,
        message=f"Signed in as {session.displayEmail}",
        data={
            "email": session.displayEmail,
            "expires_at_unix": session.expiresAtUnix,
            "auth_url": session.authUrl,
        },
    )


def _accountIdFor(session: StoredSession, *, devDomain: str, io: LoginIo) -> str:
    """The account id: the `sub` of a user token issued for `session`.

    The token's payload is read WITHOUT verifying its signature
    (`UserTokenSource` decodes it unverified). That is enough here: the id
    only keys this machine's own `tab_accounts` row, and the token came
    straight from the Auth API Server `session` was just exchanged with;
    nothing is authorized on it.

    Any failure -- the route is not served (`404`), the request is refused,
    the server is unreachable or answers something unusable -- is a
    dependency error (`12`) saying nothing was stored.
    """
    # Imported here: `user_token_source` imports this module (for
    # `normalizeServiceUrl`), so a module-level import would be a cycle.
    from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource, buildOpener

    source = UserTokenSource(
        environ=io.environ,
        userAgent=io.userAgent,
        clock=io.wallClock,
        opener=(
            io.userTokenOpener
            if io.userTokenOpener is not None
            else buildOpener(environ=io.environ, platform=io.platform)
        ),
        devDomain=devDomain,
        session=session,
    )
    try:
        return source.getUserToken().subject
    except LumeCliError as error:
        details = dict(error.details or {})
        details["cause_code"] = error.code
        raise makeError(
            ErrorType.dependency,
            f"Signed in at {session.authUrl}, but could not obtain a user token there to "
            f"learn the account id, so nothing was stored: {error.message}",
            details=details,
        ) from None


def _attemptLoopback(
    *,
    email: str,
    authUrl: str,
    appUrl: str | None,
    io: LoginIo,
) -> tuple[PkcePair | None, str | None]:
    """The loopback attempt: `(pkce, code)`, or `(None, None)` to paste instead."""
    pkce = newPkcePair()
    try:
        listener = io.listenerFactory(appUrl)
    except OSError:
        _say(io, _LISTENER_FAILED_MESSAGE)
        return None, None
    with listener:
        url = buildSigninUrl(
            authUrl,
            appUrl=appUrl,
            email=email,
            challenge=pkce.challenge,
            redirectPort=listener.port,
        )
        try:
            opened = bool(io.openBrowser(url))
        except Exception:
            opened = False
        if not opened:
            return None, None
        _say(io, _OPENED_BROWSER_MESSAGE)
        waited = waitForCallbackOrEnter(
            listener,
            stdin=io.stdin if io.watchStdin else None,
            timeoutSeconds=io.loopbackTimeoutSeconds,
            clock=io.clock,
        )
    if waited.outcome is WaitOutcome.ENTER:
        # The abandoned attempt expires on the server; nothing to cancel.
        return None, None
    if waited.outcome is WaitOutcome.TIMEOUT:
        raise makeError(
            ErrorType.timeout,
            f"No response from the browser within {int(io.loopbackTimeoutSeconds)} seconds. "
            "Run `lumectl auth login --no-browser` to sign in with a link instead.",
        )
    callback = waited.callback
    assert callback is not None
    if callback.error is not None:
        raise _reasonError(callback.error)
    return pkce, callback.code


def _attemptPaste(
    *,
    email: str,
    authUrl: str,
    appUrl: str | None,
    pkce: PkcePair,
    io: LoginIo,
) -> str:
    url = buildSigninUrl(
        authUrl,
        appUrl=appUrl,
        email=email,
        challenge=pkce.challenge,
        redirectPort=None,
    )
    _say(io, "Open this link in a browser to sign in:")
    _say(io, "")
    _say(io, f"    {url}")
    _say(io, "")
    for attempt in range(1 + _PASTE_REPROMPTS):
        io.stderr.write(_PASTE_PROMPT)
        io.stderr.flush()
        line = io.stdin.readline()
        if not line:
            raise makeError(ErrorType.validation, "No sign-in code was entered.")
        candidate = line.strip()
        if _PASTED_CODE_PATTERN.fullmatch(candidate):
            return candidate
        if attempt < _PASTE_REPROMPTS:
            _say(io, "That does not look like a sign-in code. Copy it from the browser page and try again.")
    raise makeError(ErrorType.validation, "No valid sign-in code was entered.")


def _exchange(*, authUrl: str, code: str, verifier: str, io: LoginIo) -> dict[str, Any]:
    body = json.dumps({"code": code, "verifier": verifier}).encode("utf-8")
    request = urllib.request.Request(
        f"{authUrl}/cli/exchange",
        data=body,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            # User Manager labels the CLI session from it.
            "User-Agent": io.userAgent,
        },
        method="POST",
    )
    try:
        with io.urlopen(request, timeout=EXCHANGE_TIMEOUT_SECONDS) as response:
            raw = response.read()
    except urllib.error.HTTPError as exc:
        reason = _readFailureReason(exc)
        if not reason:
            # Not the Auth API Server's own refusal: something in front of it
            # (Cloudflare's Browser Integrity Check, a corporate proxy) answered.
            raise makeError(
                ErrorType.dependency,
                f"The Auth API Server at {authUrl} refused the request (HTTP {exc.code}) "
                "without a sign-in reason. A proxy or firewall in front of it may be "
                "blocking lumectl.",
                details={"http_status": exc.code},
            ) from None
        raise _reasonError(reason) from None
    except (urllib.error.URLError, OSError, http.client.HTTPException) as exc:
        raise makeError(
            ErrorType.dependency,
            f"Cannot reach the Auth API Server at {authUrl}: {_describeTransportError(exc)}",
        ) from None
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if not _isExchangeSuccess(payload):
        raise makeError(
            ErrorType.rpc,
            "The Auth API Server answered the code exchange with an unexpected response.",
        )
    return payload


def _isExchangeSuccess(payload: object) -> bool:
    if not isinstance(payload, dict):
        return False
    for key in ("cookie_name", "session_cookie", "display_email"):
        if not isinstance(payload.get(key), str) or not payload[key]:
            return False
    expiresAtUnix = payload.get("expires_at_unix")
    return isinstance(expiresAtUnix, int) and not isinstance(expiresAtUnix, bool)


def _readFailureReason(error: urllib.error.HTTPError) -> str:
    try:
        payload = json.loads(error.read())
    except (ValueError, OSError, http.client.HTTPException):
        return ""
    finally:
        error.close()
    if isinstance(payload, dict) and isinstance(payload.get("reason"), str):
        return payload["reason"]
    return ""


def _describeTransportError(error: BaseException) -> str:
    if isinstance(error, urllib.error.URLError):
        return str(error.reason)
    return type(error).__name__


def _reasonError(reason: str) -> LumeCliError:
    errorType, message = _REASON_MESSAGES.get(sanitizeReason(reason), _GENERIC_FAILURE)
    return makeError(errorType, message, details={"reason": sanitizeReason(reason)})


def _say(io: LoginIo, text: str) -> None:
    io.stderr.write(f"{text}\n")
    io.stderr.flush()


def runPrintSession(
    *,
    authUrl: str,
    environ: Mapping[str, str],
    nowUnix: float,
    devDomain: str,
) -> RawOutput:
    """`NAME=value` for `devDomain`'s active session, as exactly one line of raw stdout.

    Raw rather than through the renderer, so `curl -b` can take it.
    """
    authUrl = normalizeServiceUrl(authUrl, flag="--auth-url")
    session = requireUsableSession(
        authUrl=authUrl, nowUnix=nowUnix, environ=environ, devDomain=devDomain
    )
    return RawOutput(text=f"{session.cookieName}={session.sessionCookie}\n")


def runListSessions(
    *,
    environ: Mapping[str, str],
    nowUnix: float,
    currentDevDomain: str,
) -> CommandResponse:
    """Every stored sign-in across all dev domains: which is active for its
    dev domain, which has expired, and which dev domain is current.

    Reads only: a machine with no database lists none and gets none created.
    """
    accounts = listSessions(environ=environ)
    data = {
        "current_dev_domain": currentDevDomain,
        "accounts": [
            _accountPayload(account, nowUnix=nowUnix, currentDevDomain=currentDevDomain)
            for account in accounts
        ],
    }
    if not accounts:
        return CommandResponse(command="auth list", success=True, message="No stored sign-ins.", data=data)
    rows = [("", "DEV DOMAIN", "KIND", "EMAIL", "ACTIVE", "STATUS", "EXPIRES (UTC)", "AUTH URL", "ACCOUNT ID")]
    # Stored values (the email is the Auth API Server's) pass through
    # `printable`, so none can break the columns or reach the terminal raw. A
    # workload has no session: `-` for its status, expiry and auth URL.
    rows.extend(
        (
            "*" if account.devDomain == currentDevDomain else "",
            printable(account.devDomain),
            _listedKind(account),
            printable(account.displayEmail),
            "yes" if account.isActive else "no",
            ("expired" if _isExpired(account, nowUnix=nowUnix) else "valid") if _isUser(account) else "-",
            time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(account.expiresAtUnix)) if _isUser(account) else "-",
            printable(account.authUrl) if _isUser(account) else "-",
            printable(account.accountId),
        )
        for account in accounts
    )
    widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
    table = ["  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip() for row in rows]
    count = len(accounts)
    message = "\n".join(
        [
            f"{count} stored sign-in{'' if count == 1 else 's'} (* = current dev domain, {currentDevDomain}):",
            *table,
        ]
    )
    return CommandResponse(command="auth list", success=True, message=message, data=data)


def _isUser(account: StoredAccount) -> bool:
    return account.kind == "user"


def _listedKind(account: StoredAccount) -> str:
    """`user` or `workload`, as `auth list` shows an account's kind."""
    return "user" if _isUser(account) else "workload"


def _isExpired(account: StoredAccount, *, nowUnix: float) -> bool:
    # The same test `requireUsableSession` refuses a session on. A workload
    # has no session to expire.
    return _isUser(account) and account.expiresAtUnix <= nowUnix


def _accountPayload(account: StoredAccount, *, nowUnix: float, currentDevDomain: str) -> dict[str, Any]:
    return {
        "dev_domain": account.devDomain,
        "kind": _listedKind(account),
        "account_id": account.accountId,
        "display_email": account.displayEmail,
        "auth_url": account.authUrl if _isUser(account) else None,
        "active": account.isActive,
        "expired": _isExpired(account, nowUnix=nowUnix),
        "expires_at_unix": account.expiresAtUnix if _isUser(account) else None,
        "current_dev_domain": account.devDomain == currentDevDomain,
    }
