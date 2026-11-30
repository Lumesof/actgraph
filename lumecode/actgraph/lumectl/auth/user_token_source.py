"""The user token `lumectl` presents to Lumesof services, from the stored session.

`lumectl auth login` stores a session (`session_store`). Commands that call a
service which takes a user token -- `lumectl connections` and Connection
Gateway -- exchange that session for one at the Auth API Server it came from
(`LUMECTL_DESIGN.md`, `### Connections`, "User token"):

    POST <auth_url>/auth/user-token
    Cookie: <cookie_name>=<session_cookie>
    User-Agent: <lumectl's User-Agent>

with no body and no `Origin` header, and with lumectl's `User-Agent`
(Cloudflare refuses urllib's; as `/cli/exchange`, #8231). The token is kept in memory for the life
of a `UserTokenSource`, replaced 60 s before its `expires_at_unix`, and never
written to disk.

`getUserToken` exchanges with blocking standard-library HTTP, for callers with
no event loop; `async_getUserToken` makes the same exchange with
`httpx.AsyncClient`, for a caller on one. Both build the same request and read
the answer the same way, so every answer below maps to the same exit on
either. `httpx` is imported only by the async path: this module stays
standard library for the callers that never take it.

How each answer maps to an exit (`### Connections`, the error table):

- no stored session, or an expired one: `15`, with the sign-in instruction,
  before any request;
- `401` from the exchange: `15`, the Auth API Server refused the stored
  session, with the sign-in instruction;
- `404` from the exchange: `12`, this Lumesof environment does not offer CLI
  tokens (the route is off);
- `5xx`, any other status, a body lumectl cannot use, or no answer, or a
  request urllib cannot send for a reason that is not the stored session (a
  redirect's malformed `Location`, a malformed proxy setting): `12`; a status
  carries the server's sanitized `detail`, and only a `5xx` says to try again;
- a stored session whose `auth_url` is not the bare origin `lumectl auth
  login` stores, or whose cookie name or cookie is not a valid cookie: `11`,
  before any request, with the sign-in instruction, its `--auth-url` and
  `--email` as placeholders (the stored values failed the check and are not
  repeated).

Every sign-in instruction carries `--auth-url` and `--email`: the stored
`auth_url` (checked) and display email when the stored session passed the
check, placeholders otherwise -- so the user signs in to the same environment
again. The instruction is shell-quoted (`shlex.join`), and a display email that
is not printable is shown as the `<you>` placeholder and left out of the
message. No message, detail or log carries the session cookie or the token.
"""

from __future__ import annotations

import base64
import binascii
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import http.client
import json
import logging
import os
import re
import shlex
import ssl
import sys
import time
from typing import TYPE_CHECKING, Any
import urllib.error
from urllib.parse import urlencode
import urllib.request

from lumecode.actgraph.lumectl.auth.login import normalizeServiceUrl
from lumecode.actgraph.lumectl.auth.loopback import sanitizeReason
from lumecode.actgraph.lumectl.auth.private_access_tls import privateAccessSslContext
from lumecode.actgraph.lumectl.auth.session_store import (
    StoredSession,
    databasePath,
    notSignedInError,
    readSession,
)
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError

if TYPE_CHECKING:
    import httpx

__all__ = [
    "REFRESH_MARGIN_SECONDS",
    "USER_TOKEN_PATH",
    "USER_TOKEN_TIMEOUT_SECONDS",
    "UserToken",
    "UserTokenSource",
    "buildOpener",
    "decodeUnverifiedClaims",
    "isCompactJwt",
    "sanitizeDetail",
    "signInCommand",
]

USER_TOKEN_PATH = "/auth/user-token"
USER_TOKEN_TIMEOUT_SECONDS = 30.0
# A cached token is replaced once it has this many seconds or fewer left.
REFRESH_MARGIN_SECONDS = 60

_LOG = logging.getLogger(__name__)

# RFC 7230 `token` (a cookie name) and RFC 6265 `cookie-octet`s (a cookie
# value), matched with `fullmatch`.
_COOKIE_NAME_PATTERN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_COOKIE_VALUE_PATTERN = re.compile(r"[\x21\x23-\x2B\x2D-\x3A\x3C-\x5B\x5D-\x7E]+")
# A compact JWS of unpadded base64url segments, as the Auth API Server issues
# (PyJWT, `iam/user_manager/tokens/issuer.py`), matched with `fullmatch`.
_COMPACT_JWT_PATTERN = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*")


@dataclass(frozen=True)
class UserToken:
    """A caller token: a user token the Auth API Server issued for the stored
    session, or a workload's service access token (`auth/caller_token_source.py`).

    `subject` (`sub`) and `organizationId` (`organization_id`) are read from
    the token's payload **without verifying its signature**, only so lumectl
    can send the organization as `customer_id`. The service the token is
    presented to -- Connection Gateway -- verifies it; lumectl trusts nothing
    else it decoded. `email` is a workload token's certified `email`, its
    readable principal, read the same way; `""` when the token has none.
    """

    token: str = field(repr=False)
    expiresAtUnix: int
    subject: str
    organizationId: str
    email: str = ""


class _RefuseRedirects(urllib.request.HTTPRedirectHandler):
    """Never follow a redirect: the request carries the session cookie."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        return None


def buildOpener(
    *extraHandlers: urllib.request.BaseHandler,
    environ: Mapping[str, str] | None = None,
    platform: str | None = None,
) -> urllib.request.OpenerDirector:
    """The opener `UserTokenSource` uses by default: no redirects followed.

    `extraHandlers` are added to it; tests pass one that records each request.
    """
    context = privateAccessSslContext(
        ssl.create_default_context,
        environ=os.environ if environ is None else environ,
        platform=sys.platform if platform is None else platform,
    )
    return urllib.request.build_opener(
        _RefuseRedirects(),
        urllib.request.HTTPSHandler(context=context),
        *extraHandlers,
    )


class UserTokenSource:
    """Exchanges the stored session for user tokens and caches the latest.

    `getUserToken` is blocking (standard-library HTTP): call it where no
    event loop runs. On an event loop, await `async_getUserToken`, after one
    `session()` call made before the loop started -- the first `session()`
    reads the local state database (SQLite), and every later one only checks
    the kept session's expiry. The caller token source of a user account
    (`auth/caller_token_source.py`, `CallerTokenSource`).
    """

    kind = "user"
    refreshesOnAuthenticationRequired = False

    def __init__(
        self,
        *,
        environ: Mapping[str, str],
        userAgent: str,
        clock: Callable[[], float] = time.time,
        opener: urllib.request.OpenerDirector | None = None,
        devDomain: str | None = None,
        session: StoredSession | None = None,
        asyncTransport: "httpx.AsyncBaseTransport | None" = None,
        audience: str | None = None,
    ) -> None:
        """`devDomain` picks whose active account's session is exchanged; `None`
        is the environment's current dev domain (`$LUMESOF_DEV_DOMAIN`, else
        the default). `session` is exchanged instead of the stored one: `auth
        login` passes the session it has just obtained, before it stores it,
        to learn the account id from the token's `sub`. `asyncTransport` is
        the transport `async_getUserToken`'s `httpx.AsyncClient` sends with
        (default: httpx's own); tests pass one that records each request.
        """
        self._environ = environ
        self._devDomain = devDomain if devDomain is not None else resolveDevDomain(None, environ)
        # Sent on every exchange; `lumectl` passes `core/user_agent.py`'s value.
        self._userAgent = userAgent
        self._clock = clock
        self._opener = opener if opener is not None else buildOpener(environ=environ)
        self._asyncTransport = asyncTransport
        self._session: StoredSession | None = None
        self._givenSession = session
        self._token: UserToken | None = None
        # `None` is the ordinary audience; `services` asks the Auth API Server
        # for a `services` user token (`POST /auth/user-token?audience=services`),
        # which only workload-key registration takes.
        self._audience = audience

    def session(self) -> StoredSession:
        """The stored session, unexpired, or a `LumeCliError` (`15`).

        Read once through `session_store.readSession` (the dev domain's active
        account), or the session given to the constructor, and kept for this
        object's life; its expiry is checked against the clock on every call. A
        database that cannot be read is `readSession`'s config (`11`) or
        dependency (`12`) error; so is a session whose stored values fail
        `_checkStoredSession`, checked before the expiry so that the expired
        message only ever repeats a checked `auth_url`.
        """
        session = self._session
        if session is None:
            session = self._givenSession
            if session is None:
                session = readSession(environ=self._environ, devDomain=self._devDomain)
            if session is None:
                raise notSignedInError(environ=self._environ, devDomain=self._devDomain)
            if not _checkStoredSession(session):
                # None of the stored values: the cookie is a secret, and a
                # malformed `auth_url` can carry anything.
                _LOG.debug("No user-token exchange: malformed stored session")
                raise makeError(
                    ErrorType.config,
                    f"The stored session at {databasePath(self._environ)} cannot be used: its auth_url "
                    "or cookie is malformed. "
                    "Run `lumectl auth login --auth-url <your Lumesof auth URL> --email <you>` again.",
                )
        if session.expiresAtUnix <= self._clock():
            raise makeError(
                ErrorType.precondition,
                f"The stored session{_forEmail(session)} has expired. "
                f"Run {signInCommand(session)} again.",
                details={"auth_url": session.authUrl},
            )
        self._session = session
        return session

    @property
    def authUrl(self) -> str:
        return self.session().authUrl

    @property
    def devDomain(self) -> str:
        return self._devDomain

    # -- `CallerTokenSource` -------------------------------------------------

    def precheck(self) -> None:
        """The stored session, checked before any request (`session`)."""
        self.session()

    def getToken(self) -> UserToken:
        return self.getUserToken()

    def refresh(self) -> UserToken:
        return self.getUserToken(forceRefresh=True)

    def signInInstruction(self) -> str:
        return f"Run {signInCommand(self.session())} again."

    def describe(self) -> str:
        return f"the Auth API Server at {self.authUrl}"

    @property
    def userAgent(self) -> str:
        """The `User-Agent` this source sends; a caller of the same service sends it too."""
        return self._userAgent

    def getUserToken(self, *, forceRefresh: bool = False) -> UserToken:
        """The cached user token, or a newly issued one.

        The cached token while it has more than `REFRESH_MARGIN_SECONDS` left
        by `clock`; otherwise, or with `forceRefresh`, a new one from the Auth
        API Server, returned as issued -- its `expires_at_unix` is not checked
        against the local clock. Clock skew is handled by the gateway's
        `user_token_expired` answer, on which the caller retries with
        `forceRefresh`. Raises `LumeCliError` as the module docstring maps it.
        """
        session = self.session()
        cached = self._cachedToken(forceRefresh)
        if cached is not None:
            return cached
        self._token = None
        token = self._exchange(session)
        self._token = token
        return token

    async def async_getUserToken(self, *, forceRefresh: bool = False) -> UserToken:
        """`getUserToken`, exchanging with `httpx.AsyncClient` instead of blocking.

        The same cache, request and answer mapping (`LumeCliError` as the
        module docstring maps it). No blocking I/O once `session()` has been
        called once, before the event loop (see the class docstring).
        """
        session = self.session()
        cached = self._cachedToken(forceRefresh)
        if cached is not None:
            return cached
        self._token = None
        token = await self._async_exchange(session)
        self._token = token
        return token

    def _cachedToken(self, forceRefresh: bool) -> UserToken | None:
        cached = self._token
        if (
            not forceRefresh
            and cached is not None
            and cached.expiresAtUnix - self._clock() > REFRESH_MARGIN_SECONDS
        ):
            return cached
        return None

    # -- the exchange ------------------------------------------------------

    def _exchangeRequest(self, session: StoredSession) -> tuple[str, dict[str, str]]:
        """The exchange's URL and headers, the same for both paths; it is a `POST` with no body."""
        return (
            f"{session.authUrl}{USER_TOKEN_PATH}"
            # `None` is the ordinary audience; `services` is asked for by name.
            + ("" if self._audience is None else f"?{urlencode({'audience': self._audience})}"),
            {
                "Cookie": f"{session.cookieName}={session.sessionCookie}",
                "Accept": "application/json",
                # urllib's own `Python-urllib/<version>` (and httpx's
                # `python-httpx/<version>`) is refused by Cloudflare's Browser
                # Integrity Check in front of the Auth API Server; a header set
                # here replaces it.
                "User-Agent": self._userAgent,
            },
        )

    def _exchange(self, session: StoredSession) -> UserToken:
        # `session()` has already passed the session through `_checkStoredSession`,
        # so `origin` is the bare origin `lumectl auth login` stores and is safe
        # to show.
        origin = session.authUrl
        # Each failure is built inside its `except` and raised after it, so the
        # error lumectl raises has no `__context__`: `from None` only hides the
        # original, whose text (or an `HTTPError`'s body) can carry a secret.
        failure: LumeCliError | None = None
        try:
            url, headers = self._exchangeRequest(session)
            request = urllib.request.Request(url, data=b"", headers=headers, method="POST")
            with self._opener.open(request, timeout=USER_TOKEN_TIMEOUT_SECONDS) as response:
                status = response.status
                raw = response.read()
        except urllib.error.HTTPError as exc:
            _LOG.debug(f"Auth API Server at {origin} answered the user-token exchange with {exc.code}")
            # Reads and closes the error body.
            failure = self._statusError(session, exc.code, *_readErrorBody(exc))
        except (urllib.error.URLError, OSError, http.client.HTTPException, ValueError) as exc:
            # A `ValueError` (including `UnicodeError`) here is not the stored
            # session's fault -- `_checkStoredSession` ran first -- but, for
            # example, a redirect's malformed `Location` or a malformed proxy
            # setting. Its text can repeat a header or a proxy URL with
            # credentials, so `_describeTransportError` shows only its type.
            # `11` means "not the bare origin `lumectl auth login` stores", not
            # "every unsendable URL": a value login also accepts, such as
            # `https://a..b` (an empty DNS label, on which `getaddrinfo`'s idna
            # step raises `UnicodeError`), exits `12` here.
            _LOG.debug(f"Auth API Server at {origin} did not answer the user-token exchange: {type(exc).__name__}")
            failure = _unreachable(origin, _describeTransportError(exc))
        if failure is not None:
            raise failure
        return _answeredToken(origin, status, raw)

    async def _async_exchange(self, session: StoredSession) -> UserToken:
        """`_exchange` over `httpx.AsyncClient`: the same request, the same answers, the same errors."""
        import httpx

        origin = session.authUrl
        # As `_exchange`: each failure is built in its `except` and raised
        # after it, so it carries no `__context__`.
        failure: LumeCliError | None = None
        try:
            url, headers = self._exchangeRequest(session)
            context = privateAccessSslContext(
                httpx.create_ssl_context,
                environ=self._environ,
            )
            # Redirects are not followed (httpx's default, stated): the request
            # carries the session cookie. A 3xx is answered as a status, as
            # urllib's opener answers it with `_RefuseRedirects`.
            async with httpx.AsyncClient(
                transport=self._asyncTransport,
                verify=context,
                timeout=USER_TOKEN_TIMEOUT_SECONDS,
                follow_redirects=False,
            ) as client:
                response = await client.post(url, content=b"", headers=headers)
            status = response.status_code
            raw = response.content
        except (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError) as exc:
            # As `_exchange`'s: never the text of anything but a connect
            # failure (`_describeAsyncTransportError`).
            _LOG.debug(f"Auth API Server at {origin} did not answer the user-token exchange: {type(exc).__name__}")
            failure = _unreachable(origin, _describeAsyncTransportError(exc))
        if failure is not None:
            raise failure
        if not 200 <= status <= 299:
            # What urllib raises as an `HTTPError`: every status outside 2xx.
            _LOG.debug(f"Auth API Server at {origin} answered the user-token exchange with {status}")
            raise self._statusError(session, status, *_parseErrorBody(raw))
        return _answeredToken(origin, status, raw)

    def _statusError(self, session: StoredSession, status: int, reason: str, detail: str) -> LumeCliError:
        """The error for an answer outside 2xx: `status`, and the body's sanitized `reason` and `detail`."""
        origin = session.authUrl
        if status == 401:
            details: dict[str, Any] = {"auth_url": origin, "status": status}
            if reason:
                details["reason"] = reason
            return makeError(
                ErrorType.precondition,
                f"The Auth API Server at {origin} refused the stored session"
                f"{_forEmail(session)}. Run {signInCommand(session)} again.",
                details=details,
            )
        if status == 404:
            return makeError(
                ErrorType.dependency,
                f"This Lumesof environment does not offer CLI tokens: the Auth API Server at "
                f"{origin} has no {USER_TOKEN_PATH} route.",
                details={"auth_url": origin, "status": status},
            )
        details = {"auth_url": origin, "status": status}
        if reason:
            details["reason"] = reason
        if detail:
            details["detail"] = detail
        # Only a server-side failure may pass; a refused request will not.
        retry = " Try again shortly." if 500 <= status <= 599 else ""
        return makeError(
            ErrorType.dependency,
            f"The Auth API Server at {origin} could not issue a user token (status {status}"
            f"{f', reason {reason}' if reason else ''}){f': {detail}' if detail else ''}.{retry}",
            details=details,
        )


def _checkStoredSession(session: StoredSession) -> bool:
    """Whether the stored values are ones `lumectl auth login` could have stored.

    `auth_url` is printable ASCII with no whitespace and is exactly the bare
    origin `normalizeServiceUrl` returns for it -- the form login stores --
    so a missing or non-`http(s)` scheme, `http` off this machine, a path,
    query, fragment or userinfo, a malformed host or port, and anything that
    normalizes to another string are all refused. The cookie name is an RFC
    7230 token and the cookie an RFC 6265 cookie-value. Pure; never repeats a
    value.
    """
    authUrl = session.authUrl
    if not authUrl or not all("\x21" <= character <= "\x7e" for character in authUrl):
        return False
    try:
        normalized = normalizeServiceUrl(authUrl, flag="auth_url")
    except LumeCliError:
        return False
    return (
        normalized == authUrl
        and _COOKIE_NAME_PATTERN.fullmatch(session.cookieName) is not None
        and _COOKIE_VALUE_PATTERN.fullmatch(session.sessionCookie) is not None
    )


def signInCommand(session: StoredSession) -> str:
    """The sign-in instruction for a checked stored session: a shell-quoted command in backticks.

    Built with `shlex.join`, so the command pastes into a POSIX shell as
    exactly these arguments whatever the display email holds (an apostrophe in
    `o'connor@example.com`, a `$`, a space). A display email that is not
    printable (`str.isprintable`, which also refuses control characters such
    as an ESC) is never repeated: the instruction carries `--email <you>`
    instead. `auth_url` has passed `_checkStoredSession`.
    """
    command = ["lumectl", "auth", "login", "--auth-url", session.authUrl]
    if session.displayEmail.isprintable():
        return f"`{shlex.join([*command, '--email', session.displayEmail])}`"
    return f"`{shlex.join(command)} --email <you>`"


def _forEmail(session: StoredSession) -> str:
    """`" for <display email>"` for a message, or `""` when the email is not printable."""
    return f" for {session.displayEmail}" if session.displayEmail.isprintable() else ""


def _readErrorBody(error: urllib.error.HTTPError) -> tuple[str, str]:
    """`_parseErrorBody` of an `HTTPError`'s body, which it reads and closes; `""`s when unreadable."""
    try:
        raw = error.read()
    except (OSError, http.client.HTTPException):
        return "", ""
    finally:
        error.close()
    return _parseErrorBody(raw)


def _parseErrorBody(raw: bytes) -> tuple[str, str]:
    """The error body's wire `reason` and `detail`, each sanitized; `""` when absent.

    `reason` through `sanitizeReason`; `detail` through `sanitizeDetail`. Only
    those two fields, never the rest of the body.
    """
    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError):
        return "", ""
    if not isinstance(payload, dict):
        return "", ""
    reason = payload.get("reason")
    detail = payload.get("detail")
    return (
        sanitizeReason(reason) if isinstance(reason, str) else "",
        sanitizeDetail(detail) if isinstance(detail, str) else "",
    )


_DETAIL_MAX_CHARS = 200


def sanitizeDetail(value: str) -> str:
    """A server `detail` fit to repeat: printable ASCII, whitespace collapsed, bounded.

    Every character outside printable ASCII (controls, escapes, non-ASCII)
    becomes a space, runs of whitespace become one space, and the result is
    cut to `_DETAIL_MAX_CHARS`; `""` when nothing is left.
    """
    printable = "".join(character if " " <= character <= "~" else " " for character in value)
    return " ".join(printable.split())[:_DETAIL_MAX_CHARS].rstrip()


def _describeTransportError(error: BaseException) -> str:
    if isinstance(error, urllib.error.URLError):
        reason = error.reason
        if isinstance(reason, BaseException):
            return type(reason).__name__ if not str(reason) else str(reason)
        return str(reason)
    if isinstance(error, TimeoutError):
        return f"no answer within {int(USER_TOKEN_TIMEOUT_SECONDS)} seconds"
    # The type only, never the text: a `ValueError`'s text can repeat a header
    # (the `Cookie`) or a proxy URL with credentials.
    return type(error).__name__


def _describeAsyncTransportError(error: BaseException) -> str:
    """`_describeTransportError` for the async path's httpx failures."""
    import httpx

    if isinstance(error, httpx.TimeoutException):
        return f"no answer within {int(USER_TOKEN_TIMEOUT_SECONDS)} seconds"
    if isinstance(error, httpx.ConnectError) and str(error):
        # The socket's own reason (`[Errno 111] Connection refused`), as a
        # `URLError`'s is shown; it never repeats a header.
        return str(error)
    # The type only, as for any other failure on the sync path.
    return type(error).__name__


def _unreachable(origin: str, description: str) -> LumeCliError:
    return makeError(
        ErrorType.dependency,
        f"Cannot reach the Auth API Server at {origin} for a user token: {description}.",
        details={"auth_url": origin},
    )


def _answeredToken(origin: str, status: int, raw: bytes) -> UserToken:
    """The token of a 2xx answer, either path's."""
    _LOG.debug(f"Auth API Server at {origin} answered the user-token exchange with {status}")
    if status != 200:
        # A 2xx other than 200: not the documented answer.
        raise _unusableAnswer(origin, f"status {status}")
    return _parseUserToken(raw, origin=origin)


def _unusableAnswer(origin: str, what: str) -> LumeCliError:
    return makeError(
        ErrorType.dependency,
        f"The Auth API Server at {origin} answered the user-token exchange with "
        f"something lumectl cannot use ({what}).",
        details={"auth_url": origin},
    )


def _parseUserToken(raw: bytes, *, origin: str) -> UserToken:
    # Raised after the `except`, not in it: the `JSONDecodeError`'s `doc` is
    # the whole body, token included, and would stay on `__context__`.
    isJson = True
    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError):
        isJson = False
    if not isJson:
        raise _unusableAnswer(origin, "the body is not JSON")
    if not isinstance(payload, dict):
        raise _unusableAnswer(origin, "the body is not a JSON object")
    token = payload.get("token")
    if not isinstance(token, str) or not token:
        raise _unusableAnswer(origin, "no token")
    # The callers send it in an `Authorization` header: a character outside
    # unpadded base64url (a CR LF, a non-latin-1 character) would make the
    # request fail with an error that repeats the `Authorization` header.
    if _COMPACT_JWT_PATTERN.fullmatch(token) is None:
        raise _unusableAnswer(origin, "the token is not a compact JWT")
    expiresAtUnix = payload.get("expires_at_unix")
    if not isinstance(expiresAtUnix, int) or isinstance(expiresAtUnix, bool):
        raise _unusableAnswer(origin, "no integer expires_at_unix")
    claims = _decodeUnverifiedClaims(token)
    if claims is None:
        raise _unusableAnswer(origin, "the token's payload is not base64url JSON")
    subject = claims.get("sub")
    organizationId = claims.get("organization_id")
    if not isinstance(subject, str) or not subject:
        raise _unusableAnswer(origin, "the token names no sub")
    if not isinstance(organizationId, str) or not organizationId:
        raise _unusableAnswer(origin, "the token names no organization_id")
    return UserToken(
        token=token,
        expiresAtUnix=expiresAtUnix,
        subject=subject,
        organizationId=organizationId,
    )


def isCompactJwt(token: str) -> bool:
    """Whether `token` is a compact JWS of unpadded base64url segments, safe in a header."""
    return _COMPACT_JWT_PATTERN.fullmatch(token) is not None


def decodeUnverifiedClaims(token: str) -> dict[str, object] | None:
    """A JWT's payload, decoded but NOT verified; `None` when it is not one."""
    return _decodeUnverifiedClaims(token)


def _decodeUnverifiedClaims(token: str) -> dict[str, object] | None:
    """A JWT's payload, decoded but NOT verified; `None` when it is not one."""
    parts = token.split(".")
    if len(parts) != 3 or not parts[1]:
        return None
    segment = parts[1]
    try:
        decoded = base64.urlsafe_b64decode(f"{segment}{'=' * (-len(segment) % 4)}".encode("ascii"))
        claims = json.loads(decoded)
    except (ValueError, RecursionError, binascii.Error, UnicodeError):
        return None
    return claims if isinstance(claims, dict) else None
