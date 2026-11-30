"""A Lumesof HTTP service the caller token reaches, as lumectl calls it.

`LUMECTL_DESIGN.md`, `### Connections`, is the first service on it
(`connections/client.py`). What every such service shares, and lives here:

- the origin: `deriveServiceOrigin` derives it from the stored session's Auth
  API origin by its host prefix, before any request;
- the transport: `unix:///` (tests only, never proxied) or an `https://`
  origin through a urllib opener built as the token exchange's
  (`buildOpener`), so the same proxy settings (`HTTPS_PROXY`, `NO_PROXY`)
  apply to both; a per-call timeout; a bounded answer;
- `ServiceClient`'s call: every request carries the caller token of the
  active account (`auth/caller_token_source.py`: a user token
  `UserTokenSource` exchanged for the stored session, a workload's, or
  `--access-token-file`'s), as `Authorization: Basic` with the username
  `_token` and the token as the password, and lumectl's `User-Agent`; a `401`
  whose `reason` is `user_token_expired` -- or, for a source that
  `refreshesOnAuthenticationRequired` (a workload's),
  `authentication_required` -- refreshes the source once (`refresh()`; an
  access token file never is: `15`) and retries once;
- the status table: any other `401`, or a second one: `15`, with the source's
  sign-in instruction; `403`, `404`, `409`: `15`; `422`: `10`; `5xx`, a `3xx` (no
  redirect is followed), any other status, a `2xx` other than the route's
  own, a body lumectl cannot use, no answer: `12`. A service adds its own rows
  through `ServiceClient._serviceStatusError`;
- the token source's own errors (`11`, `12`, `15`, naming the Auth API
  origin) are raised unchanged.

Every message names the service and its origin. None carries the user token
or the session cookie; the error text a service's body carries is shown only
through `sanitizeDetail` (`ServiceClient.readErrorDetail`: the body's
`detail` unless the service reads its own key). Every error is raised after
its `except`, never in it, so it carries no `__context__`. Requests are
logged at `DEBUG`, method, path and status only, through the service
client's own logger.

Connection Gateway's own, and here only because it was the first service:
`Answer.scriptVersion` and `Answer.serviceAccount` (its `setup-script`
route's headers), `SCRIPT_VERSION_HEADER`, and `_call`'s `customerIn` (its
routes take the token's organization as `customer_id`).

LORe's (`lore/client.py`), for its OCI `/v2` routes: `Answer.location`,
`Answer.range` and `Answer.dockerContentDigest` (the `Location`, `Range` and
`Docker-Content-Digest` headers; `None` when absent), `_call`'s `rawBody` and
`contentType` (a chunk or a manifest sent as given), and
`ServiceUnreachableError`, the no-answer error, which an upload's recovery
catches.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import base64
import contextlib
from dataclasses import dataclass, field
import http.client
import json
import logging
import socket
from typing import Any, Protocol
import urllib.error
from urllib.parse import urlencode, urlsplit
import urllib.request

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.lumectl.auth.login import normalizeServiceUrl
from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.auth.loopback import sanitizeReason
from lumecode.actgraph.lumectl.auth.user_token_source import (
    UserToken,
    buildOpener,
    sanitizeDetail,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError

__all__ = [
    "MAX_RESPONSE_BYTES",
    "SCRIPT_VERSION_HEADER",
    "Answer",
    "Malformed",
    "ServiceClient",
    "ServiceUnreachableError",
    "deriveServiceOrigin",
    "expectObject",
    "expectOptionalString",
    "expectString",
    "jsonObjectOrNone",
    "jsonValue",
]

# `auth/login.py`'s `_AUTH_HOST_PREFIX`: the Auth API host's leading labels.
_AUTH_HOST_PREFIX = "auth.api."

# `CallerAuthenticationReason.USER_TOKEN_EXPIRED` (`iam/user_tokens/contract.py`):
# the one `401` reason that means "refresh at auth-api and retry".
_USER_TOKEN_EXPIRED = "user_token_expired"
# `CallerAuthenticationReason.AUTHENTICATION_REQUIRED`: what conngw-grpc answers
# for every refused service token, an expired one included
# (`connection_gateway/auth/caller_auth.py`, `async_verifyAccessor`); a workload
# source's one retry follows it too (`CallerTokenSource.refreshesOnAuthenticationRequired`).
_AUTHENTICATION_REQUIRED = "authentication_required"

# The Lumesof headers an `Answer` carries: a setup script's version and the
# service account it sets up (Connection Gateway's `setup-script` route).
SCRIPT_VERSION_HEADER = "X-Lumesof-Script-Version"
_SERVICE_ACCOUNT_HEADER = "X-Lumesof-Service-Account"
# The OCI distribution headers LORe's `/v2` answers carry.
_LOCATION_HEADER = "Location"
_RANGE_HEADER = "Range"
_DOCKER_CONTENT_DIGEST_HEADER = "Docker-Content-Digest"

# A setup script is tens of kilobytes; anything far larger is not an answer
# lumectl can use, and is not read into memory whole.
MAX_RESPONSE_BYTES = 4 * 1024 * 1024


def deriveServiceOrigin(authUrl: str, hostPrefix: str, *, serviceName: str) -> str:
    """`https://auth.api.<domain>[:port]` -> `https://<hostPrefix><domain>[:port]`.

    The same scheme, domain and port, with the leading `auth.api.` host labels
    replaced by `hostPrefix` (as `login.deriveAppUrl` derives the web app).
    Any other host has no service to derive: a configuration error (`11`)
    naming it and `serviceName`, before any request.
    """
    parts = urlsplit(authUrl)
    netloc = parts.netloc
    if not netloc.startswith(_AUTH_HOST_PREFIX):
        raise makeError(
            ErrorType.config,
            f"Cannot derive the {serviceName} origin from the Auth API Server at {authUrl}: "
            f"its host {netloc or '(none)'} does not start with {_AUTH_HOST_PREFIX}",
            details={"auth_url": authUrl},
        )
    return f"{parts.scheme}://{hostPrefix}{netloc[len(_AUTH_HOST_PREFIX):]}"


@dataclass(frozen=True)
class ServiceUnreachableError(LumeCliError):
    """No answer from the service: `makeError(ErrorType.dependency, ...)` (`12`), told apart by its type.

    The same code, message, exit code and details as that error, so it renders
    exactly as it. A caller that recovers a request whose effect it cannot tell
    (an upload's chunk) catches it and asks the service what landed; every
    other caller treats it as any `12`.
    """


# -- transport ---------------------------------------------------------------


@dataclass(frozen=True)
class Answer:
    """A service's answer: its status, body and content type.

    `scriptVersion` and `serviceAccount` are Connection Gateway's
    `setup-script` headers (`None` from any other route or service);
    `location`, `range` and `dockerContentDigest` are the OCI headers LORe's
    `/v2` answers carry (`None` when absent). No other response header is
    kept.
    """

    status: int
    # A setup script, for that route: never in a repr.
    body: bytes = field(repr=False)
    contentType: str | None
    scriptVersion: str | None
    serviceAccount: str | None
    # A pull's `307` names a signed storage URL, whose query is a credential:
    # never in a repr.
    location: str | None = field(default=None, repr=False)
    range: str | None = None
    dockerContentDigest: str | None = None


def _basicTokenAuthorization(token: str) -> str:
    """The `Authorization` value for `token` as `_token` Basic: the username
    `_token`, the token as the password (HTTP_TOKEN_TRANSPORT_DESIGN.md §2)."""
    return "Basic " + base64.b64encode(f"_token:{token}".encode("utf-8")).decode("ascii")


def _answerOf(status: int, body: bytes, headers: Any) -> Answer:
    """`headers` is the response's `http.client.HTTPMessage` (`.get`, first value)."""
    return Answer(
        status=status,
        body=body,
        contentType=headers.get("Content-Type"),
        scriptVersion=headers.get(SCRIPT_VERSION_HEADER),
        serviceAccount=headers.get(_SERVICE_ACCOUNT_HEADER),
        location=headers.get(_LOCATION_HEADER),
        range=headers.get(_RANGE_HEADER),
        dockerContentDigest=headers.get(_DOCKER_CONTENT_DIGEST_HEADER),
    )


# What the standard library raises for a request that gets no answer: `OSError`
# (including `urllib.error.URLError`), `http.client.HTTPException`, `ValueError`.
_TRANSPORT_ERRORS = (OSError, http.client.HTTPException, ValueError)


class _TransportFailure(Exception):
    """No answer, and the phase the request failed in; it carries no exception text.

    `sent` is `False` when the request failed before it was complete (being
    built, the connect, the TLS handshake, a proxy's `CONNECT`, the send) and
    `True` when it failed while the answer was being read. `description` is
    `_describeTransportError`'s; `typeName` is the failure's type, for the log.
    """

    def __init__(self, *, sent: bool, description: str, typeName: str) -> None:
        super().__init__(typeName)
        self.sent = sent
        self.description = description
        self.typeName = typeName


def _failureOf(error: BaseException, *, sent: bool, timeoutSeconds: float) -> _TransportFailure:
    return _TransportFailure(
        sent=sent, description=_describeTransportError(error, timeoutSeconds), typeName=type(error).__name__
    )


class _Transport(Protocol):
    def send(
        self,
        method: str,
        pathWithQuery: str,
        headers: Mapping[str, str],
        body: bytes | None,
        timeoutSeconds: float,
    ) -> Answer:
        """The service's answer, whatever its status; a failure to get one raises `_TransportFailure`.

        Built inside the `except` and raised after it, so it has no
        `__context__`: the standard library's exception text can carry a
        secret.
        """
        ...


class _UnixHttpConnection(http.client.HTTPConnection):
    """HTTP/1.1 over a Unix socket; the `Host` header is `localhost`."""

    def __init__(self, socketPath: str, timeoutSeconds: float) -> None:
        super().__init__("localhost", timeout=timeoutSeconds)
        self._socketPath = socketPath

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(self.timeout)
            sock.connect(self._socketPath)
        except BaseException:
            sock.close()
            raise
        self.sock = sock


class _UnixTransport:
    """`unix:///<socket>`: `http.client`, one connection per request, never proxied. Tests only."""

    def __init__(self, socketPath: str) -> None:
        self._socketPath = socketPath

    def send(
        self,
        method: str,
        pathWithQuery: str,
        headers: Mapping[str, str],
        body: bytes | None,
        timeoutSeconds: float,
    ) -> Answer:
        connection = _UnixHttpConnection(self._socketPath, timeoutSeconds)
        answer: Answer | None = None
        failure: _TransportFailure | None = None
        # `request` connects and sends; a failure there means nothing reached
        # the service. A failure from `getresponse` or the read is after it.
        sent = False
        try:
            connection.request(method, pathWithQuery, body=body, headers=dict(headers))
            sent = True
            response = connection.getresponse()
            raw = response.read(MAX_RESPONSE_BYTES + 1)
            answer = _answerOf(response.status, raw, response.headers)
        except _TRANSPORT_ERRORS as exc:
            failure = _failureOf(exc, sent=sent, timeoutSeconds=timeoutSeconds)
        finally:
            connection.close()
        if failure is not None:
            raise failure
        assert answer is not None
        return answer


class _UrllibTransport:
    """`https://` (and loopback `http://`) origins: a urllib opener, as the token exchange's.

    `buildOpener` (`auth/user_token_source.py`): urllib's default
    `ProxyHandler`, so `HTTPS_PROXY` and `NO_PROXY` are honoured exactly as the
    token exchange honours them, and no redirect followed. The proxy settings
    are read when the opener is built (`ProxyHandler.__init__`) and `NO_PROXY`
    when a request is opened (`proxy_bypass`).
    """

    def __init__(self, origin: str, opener: urllib.request.OpenerDirector) -> None:
        self._origin = origin
        self._opener = opener

    def send(
        self,
        method: str,
        pathWithQuery: str,
        headers: Mapping[str, str],
        body: bytes | None,
        timeoutSeconds: float,
    ) -> Answer:
        request = urllib.request.Request(
            f"{self._origin}{pathWithQuery}", data=body, headers=dict(headers), method=method
        )
        failure: _TransportFailure | None = None
        try:
            response = self._opener.open(request, timeout=timeoutSeconds)
            status, responseHeaders = response.status, response.headers
        except urllib.error.HTTPError as exc:
            # Any status but a `2xx` (a `3xx` too: no redirect is followed)
            # is still the service's answer. Read after the `except`, so
            # nothing raised while reading chains this `HTTPError`.
            response, status, responseHeaders = exc, exc.code, exc.headers
        except (urllib.error.URLError, ValueError) as exc:
            # Not sent. Python 3.11's `AbstractHTTPHandler.do_open`
            # (`urllib/request.py`, 1346-1352) wraps every `OSError` raised by
            # `h.request(...)` -- the connect, the TLS handshake, a proxy's
            # `CONNECT` tunnel, the send -- in `URLError`, and raises what
            # `h.getresponse()` raises bare. A `ValueError` is raised building
            # the request: a malformed proxy setting, a header `http.client`
            # refuses.
            failure = _failureOf(exc, sent=False, timeoutSeconds=timeoutSeconds)
        except (OSError, http.client.HTTPException) as exc:
            # Bare, so from `h.getresponse()`: the request was sent.
            failure = _failureOf(exc, sent=True, timeoutSeconds=timeoutSeconds)
        if failure is not None:
            raise failure
        raw = b""
        try:
            with contextlib.closing(response):
                raw = response.read(MAX_RESPONSE_BYTES + 1)
        except _TRANSPORT_ERRORS as exc:
            failure = _failureOf(exc, sent=True, timeoutSeconds=timeoutSeconds)
        if failure is not None:
            raise failure
        return _answerOf(status, raw, responseHeaders)


def _transportFor(origin: str, *, serviceName: str, originDetailKey: str) -> _Transport:
    """The transport for `origin`, or a config error (`11`) naming it.

    `unix:///<socket>`, or a bare `https://host[:port]` origin (`http://` only
    for `127.0.0.1` and `localhost`), exactly as `normalizeServiceUrl` returns
    it. Nothing else: not `tcp://`, `tls://` or a bare path. Built once per
    client: the proxy settings are read here.
    """
    unusable = makeError(
        ErrorType.config,
        f"The {serviceName} origin {origin} cannot be used: lumectl takes https://<host>[:<port>] "
        "(http only for 127.0.0.1 and localhost) or unix:///<socket>.",
        details={originDetailKey: origin},
    )
    if not origin or not all("\x21" <= character <= "\x7e" for character in origin):
        raise unusable
    # Each refusal is raised after its `except`, never in it: the error then
    # carries no `__context__`.
    usable = True
    if origin.startswith("unix:///"):
        socketPath: str | None = None
        try:
            socketPath = NetTarget.parseTarget(origin).getPath()
        except ValueError:
            usable = False
        if not usable or not socketPath:
            raise unusable
        return _UnixTransport(socketPath)
    if origin.startswith(("https://", "http://")):
        normalized: str | None = None
        try:
            # Its refusal is replaced by `unusable`: the flag name reaches no message.
            normalized = normalizeServiceUrl(origin, flag=f"{serviceName} origin")
        except LumeCliError:
            usable = False
        if not usable or normalized != origin:
            raise unusable
        if urlsplit(origin).scheme == "https":
            return _UrllibTransport(origin, buildOpener())
        # `http://` is only ever `127.0.0.1` or `localhost`: always direct.
        return _UrllibTransport(origin, buildOpener(urllib.request.ProxyHandler({})))
    raise unusable


class Malformed(Exception):
    """A service body lumectl cannot use; the message says what, never a value."""


# -- the client --------------------------------------------------------------


class ServiceClient:
    """One Lumesof HTTP service for the active account; a service's client subclasses it.

    Synchronous and blocking (standard-library HTTP, one connection per
    request); a caller on an event loop runs it off the loop, as it does
    `UserTokenSource`. A request waits `requestTimeoutSeconds` for an answer
    unless its route passes its own. `onResponse(method, pathWithQuery,
    status)` is called once for every HTTP response received, retries
    included; it is given neither headers nor the token.

    `serviceName` names the service in every message ("Connection Gateway");
    an error's `details` names the origin under `originDetailKey` and a
    route's resource id, when it has one, under `resourceIdDetailKey`.
    `logger` is the subclass's: its requests are logged under its own name.
    """

    def __init__(
        self,
        *,
        origin: str,
        tokenSource: CallerTokenSource,
        onResponse: Callable[[str, str, int], None] | None,
        requestTimeoutSeconds: float,
        serviceName: str,
        originDetailKey: str,
        resourceIdDetailKey: str,
        logger: logging.Logger,
    ) -> None:
        self._transport = _transportFor(origin, serviceName=serviceName, originDetailKey=originDetailKey)
        self._origin = origin
        self._tokenSource = tokenSource
        self._onResponse = onResponse
        self._requestTimeoutSeconds = requestTimeoutSeconds
        self._serviceName = serviceName
        self._originDetailKey = originDetailKey
        self._resourceIdDetailKey = resourceIdDetailKey
        self._log = logger

    @property
    def origin(self) -> str:
        return self._origin

    # -- one request, with its one retry -------------------------------------

    def _call(
        self,
        method: str,
        path: str,
        *,
        subject: str,
        customerIn: str | None,
        resourceId: str | None = None,
        query: Mapping[str, str] | None = None,
        body: Mapping[str, Any] | None = None,
        accept: str = "application/json",
        timeoutSeconds: float | None = None,
        processedNote: str = "",
        rawBody: bytes | None = None,
        contentType: str | None = None,
    ) -> Answer:
        """Send the request with the current caller token; on `user_token_expired`, refresh and send it once more.

        A source that `refreshesOnAuthenticationRequired` is also refreshed on
        `authentication_required`. Any other `401`, or a second, is `15` with
        the source's sign-in instruction.
        `customerIn` is where the token's organization goes as `customer_id`:
        `"query"`, `"body"` or `None`. `timeoutSeconds` is the route's
        (`requestTimeoutSeconds` when `None`); `processedNote` is added to a
        failure while reading the answer and to an answer over the size bound.

        `body` is sent as JSON; `rawBody` is sent as given, with
        `contentType` as its `Content-Type` (none when `None`). The two are
        exclusive (`ValueError`). A `path` that carries its own query (an
        upload's `Location`) is sent unchanged when `query` is empty. No
        answer at all raises `ServiceUnreachableError`.
        """
        if body is not None and rawBody is not None:
            raise ValueError("a request has a JSON body or a raw body, not both")
        send = lambda token: self._send(  # noqa: E731 - one request, sent at most twice
            method,
            path,
            token,
            subject=subject,
            resourceId=resourceId,
            customerIn=customerIn,
            query=query,
            body=body,
            rawBody=rawBody,
            contentType=contentType,
            accept=accept,
            timeoutSeconds=self._requestTimeoutSeconds if timeoutSeconds is None else timeoutSeconds,
            processedNote=processedNote,
        )
        answer = send(self._tokenSource.getToken())
        if answer.status != 401:
            return answer
        reason = _readReason(answer.body)
        if not (
            reason == _USER_TOKEN_EXPIRED
            or (
                reason == _AUTHENTICATION_REQUIRED
                and getattr(self._tokenSource, "refreshesOnAuthenticationRequired", False)
            )
        ):
            raise self._refusedTokenError(answer, reason, subject, resourceId)
        self._log.debug(f"{self._serviceName} at {self._origin} answered {reason}; refreshing the caller token once")
        answer = send(self._tokenSource.refresh())
        if answer.status != 401:
            return answer
        raise self._refusedTokenError(answer, _readReason(answer.body), subject, resourceId)

    def _send(
        self,
        method: str,
        path: str,
        token: UserToken,
        *,
        subject: str,
        resourceId: str | None,
        customerIn: str | None,
        query: Mapping[str, str] | None,
        body: Mapping[str, Any] | None,
        accept: str,
        timeoutSeconds: float,
        processedNote: str,
        rawBody: bytes | None = None,
        contentType: str | None = None,
    ) -> Answer:
        queryItems = dict(query or {})
        payload: dict[str, Any] | None = None
        if customerIn == "query":
            queryItems = {"customer_id": token.organizationId, **queryItems}
        if body is not None:
            payload = {"customer_id": token.organizationId, **body} if customerIn == "body" else dict(body)
        pathWithQuery = f"{path}?{urlencode(queryItems)}" if queryItems else path
        headers = {
            "Authorization": _basicTokenAuthorization(token.token),
            # Cloudflare's Browser Integrity Check in front of the services
            # refuses urllib's own `Python-urllib/<version>` (and a request
            # with none); a header set here replaces it.
            "User-Agent": self._tokenSource.userAgent,
            "Accept": accept,
        }
        encoded: bytes | None = None
        if payload is not None:
            encoded = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        elif rawBody is not None:
            encoded = rawBody
            if contentType is not None:
                headers["Content-Type"] = contentType
        # The failure is built inside the `except` and raised after it, so the
        # error lumectl raises has no `__context__`. The transport's
        # `_TransportFailure` carries no exception text: a `ValueError` is
        # described by its type only (from `http.client`, an invalid header
        # value, it repeats the header, which carries the token; from urllib, a
        # malformed proxy setting, the proxy URL with any credentials).
        failure: LumeCliError | None = None
        try:
            answer = self._transport.send(method, pathWithQuery, headers, encoded, timeoutSeconds)
        except _TransportFailure as exc:
            self._log.debug(
                f"{self._serviceName} at {self._origin} did not answer {method} {pathWithQuery}: {exc.typeName}"
            )
            # `makeError(ErrorType.dependency, ...)`, as its own type.
            failure = ServiceUnreachableError(
                code=ErrorType.dependency.code,
                message=(
                    f"Cannot reach {self._serviceName} at {self._origin} for {subject}: "
                    f"{exc.description}.{_noteSuffix(processedNote if exc.sent else '')}"
                ),
                exitCode=ErrorType.dependency.exitCode,
                details=self._details(resourceId),
            )
        if failure is not None:
            raise failure
        status = answer.status
        self._log.debug(f"{self._serviceName} at {self._origin}: {method} {pathWithQuery} -> {status}")
        if self._onResponse is not None:
            self._onResponse(method, pathWithQuery, status)
        if len(answer.body) > MAX_RESPONSE_BYTES:
            raise self._unusable(
                subject, resourceId, f"the body is larger than {MAX_RESPONSE_BYTES} bytes", processedNote
            )
        return answer

    # -- answers to errors ---------------------------------------------------

    def _details(self, resourceId: str | None, **extra: Any) -> dict[str, Any]:
        details: dict[str, Any] = {self._originDetailKey: self._origin}
        if resourceId is not None:
            details[self._resourceIdDetailKey] = resourceId
        details.update(extra)
        return details

    def _refusedTokenError(
        self, answer: Answer, reason: str | None, subject: str, resourceId: str | None
    ) -> LumeCliError:
        # A service `401` with a reason the source does not refresh on, or
        # after its one retry -> `15`, with the source's sign-in instruction.
        details = self._details(resourceId, status=answer.status)
        if reason is not None:
            details["reason"] = reason
        return makeError(
            ErrorType.precondition,
            f"{self._serviceName} at {self._origin} refused the caller token ({reason or 'no reason given'}) "
            f"for {subject}. "
            f"{self._tokenSource.signInInstruction()}",
            details=details,
        )

    def _expectStatus(self, answer: Answer, success: int, *, subject: str, resourceId: str | None = None) -> None:
        if answer.status != success:
            raise self._statusError(answer, subject=subject, resourceId=resourceId)

    def _serviceStatusError(
        self,
        answer: Answer,
        *,
        subject: str,
        resourceId: str | None,
        detail: str,
        details: dict[str, Any],
    ) -> LumeCliError | None:
        """The service's own row for `answer.status`, ahead of the generic table; `None` for none.

        `detail` is `readErrorDetail`'s (`""` for none); `details` is the
        error's `details`, the status and any `detail` included. The base has
        no rows of its own.
        """
        return None

    def readErrorDetail(self, answer: Answer) -> str:
        """The error text `answer`'s body carries, fit to repeat; `""` when there is none.

        The base reads the body's `detail` (`_readDetail`). A service whose
        errors carry their text under another key reads it here instead; what
        it returns is shown in the message and under `details["detail"]` only
        after `_statusError` puts it through `sanitizeDetail`, so an override
        that returns the raw text is still bounded and printable.
        """
        return _readDetail(answer.body)

    def _statusError(
        self, answer: Answer, *, subject: str, resourceId: str | None, serverFailureNote: str = ""
    ) -> LumeCliError:
        """The status table's row for a status that is not the route's success.

        `_serviceStatusError` first, then the generic rows. `serverFailureNote`
        is added to a `5xx`.
        """
        status = answer.status
        # Sanitized here, whatever the reader: `sanitizeDetail` is idempotent,
        # so the base reader's already-sanitized text is unchanged.
        detail = sanitizeDetail(self.readErrorDetail(answer))
        suffix = f": {detail}" if detail else ""
        details = self._details(resourceId, status=status)
        if detail:
            details["detail"] = detail
        own = self._serviceStatusError(answer, subject=subject, resourceId=resourceId, detail=detail, details=details)
        if own is not None:
            return own
        if status in (403, 404):
            # `403`, `404` -> `15`, naming the subject. `403`: the
            # `customer_id` is not the token's organization; `404`: absent,
            # deleted, or another organization's.
            what = "refused access to" if status == 403 else "found no"
            return makeError(
                ErrorType.precondition,
                f"{self._serviceName} at {self._origin} {what} {subject} (status {status}){suffix}.",
                details=details,
            )
        if status == 409:
            # `409` -> `15`, with the service's message.
            return makeError(
                ErrorType.precondition,
                f"{self._serviceName} at {self._origin} refused the request for {subject} (status 409){suffix}.",
                details=details,
            )
        if status == 422:
            # `422` -> `10`, with the service's message.
            return makeError(
                ErrorType.validation,
                f"{self._serviceName} at {self._origin} refused the request for {subject} as invalid "
                f"(status 422){suffix}.",
                details=details,
            )
        # `5xx`, any other status (a `3xx`, another `2xx`) -> `12`, with the
        # status and the server's message. Only a server failure may pass on
        # a retry, and not `501` (gRPC's `UNIMPLEMENTED`, as Connection
        # Gateway maps it in `cc_client._GRPC_STATUS_TO_HTTP`) or `505`;
        # Cloudflare's `52x` may.
        serverFailure = 500 <= status <= 599
        retry = " Try again shortly." if serverFailure and status not in (501, 505) else ""
        note = _noteSuffix(serverFailureNote if serverFailure else "")
        return makeError(
            ErrorType.dependency,
            f"{self._serviceName} at {self._origin} could not answer the request for {subject} "
            f"(status {status}){suffix}.{retry}{note}",
            details=details,
        )

    def _unusable(self, subject: str, resourceId: str | None, what: str, processedNote: str = "") -> LumeCliError:
        """An answer lumectl cannot use; `processedNote` is added (the service answered, so it processed the request)."""
        return makeError(
            ErrorType.dependency,
            f"{self._serviceName} at {self._origin} answered the request for {subject} with something "
            f"lumectl cannot use ({what}).{_noteSuffix(processedNote)}",
            details=self._details(resourceId),
        )

    def _parse(
        self,
        answer: Answer,
        subject: str,
        resourceId: str | None,
        parser: Callable[[Answer], Any],
        *,
        processedNote: str = "",
    ) -> Any:
        # Raised after the `except`, not in it: the `Malformed` can chain a
        # `UnicodeDecodeError` or `JSONDecodeError` that holds the body.
        what: str | None = None
        try:
            return parser(answer)
        except Malformed as exc:
            what = str(exc)
        raise self._unusable(subject, resourceId, what, processedNote)


# -- reading bodies ----------------------------------------------------------


def _transportCause(error: BaseException) -> object:
    """What failed: a `URLError`'s `reason` (urllib wraps a failure to send), else `error`."""
    return error.reason if isinstance(error, urllib.error.URLError) else error


def _describeTransportError(error: BaseException, timeoutSeconds: float) -> str:
    # As `user_token_source._describeTransportError`: a `URLError` by its
    # `reason`; anything else by its type only.
    cause = _transportCause(error)
    if isinstance(cause, TimeoutError):
        return f"no answer within {timeoutSeconds:g} seconds"
    if isinstance(error, urllib.error.URLError):
        if isinstance(cause, BaseException):
            return str(cause) or type(cause).__name__
        return str(cause)
    return type(error).__name__


def _noteSuffix(note: str) -> str:
    return f" {note}" if note else ""


def _loadJson(raw: bytes) -> Any:
    # Raised after the `except`: the `JSONDecodeError`'s `doc` is the body.
    try:
        return json.loads(raw)
    except (ValueError, RecursionError):
        pass
    raise Malformed("the body is not JSON")


def jsonValue(answer: Answer) -> Any:
    return _loadJson(answer.body)


def jsonObjectOrNone(raw: bytes) -> dict[str, Any] | None:
    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    return payload if isinstance(payload, dict) else None


def _readReason(raw: bytes) -> str | None:
    """A `401` body's `reason`, sanitized; `None` when the body names none."""
    payload = jsonObjectOrNone(raw)
    reason = None if payload is None else payload.get("reason")
    return sanitizeReason(reason) if isinstance(reason, str) else None


_VALIDATION_ERROR_ITEMS = 5


def _readDetail(raw: bytes) -> str:
    """An error body's `detail`, fit to repeat; `""` when there is none.

    A string through `sanitizeDetail`. FastAPI's body validation answers a
    list of `{loc, msg, ...}`; it is rendered `loc: msg; ...` from its first
    few items, then sanitized and bounded the same way. Nothing else of the
    body is read: its `input` can echo the request.
    """
    payload = jsonObjectOrNone(raw)
    if payload is None:
        return ""
    detail = payload.get("detail")
    if isinstance(detail, str):
        return sanitizeDetail(detail)
    if isinstance(detail, list):
        rendered: list[str] = []
        for item in detail[:_VALIDATION_ERROR_ITEMS]:
            if not isinstance(item, dict):
                continue
            location = item.get("loc")
            message = item.get("msg")
            where = (
                ".".join(str(part) for part in location if isinstance(part, (str, int)))
                if isinstance(location, list)
                else ""
            )
            text = message if isinstance(message, str) else ""
            if where or text:
                rendered.append(f"{where}: {text}" if where else text)
        return sanitizeDetail("; ".join(rendered))
    return ""


def expectObject(value: Any, where: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise Malformed(f"{where} is not a JSON object")
    return value


def expectString(source: dict[str, Any], key: str, where: str) -> str:
    value = source.get(key)
    if not isinstance(value, str):
        raise Malformed(f"{where} has no string {key}")
    return value


def expectOptionalString(source: dict[str, Any], key: str, where: str) -> str | None:
    value = source.get(key)
    if value is not None and not isinstance(value, str):
        raise Malformed(f"{where} has a {key} that is not a string")
    return value
