"""A workload's caller token from an external-account configuration (RFC 8693).

`LUMECTL_DESIGN.md`, `### Auth`, "Workload accounts"; OIDC services design §4.
`lumectl auth login --cred-file <path>` with a file whose `type` is
`external_account`, modelled on Google's external-account configuration:

    {
      "type": "external_account",
      "workload_identity": "<identity UUID, bare or as service:<uuid>>",
      "audience": "identity.lumesof-staging.dev",
      "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
      "token_url": "https://identity.api.lumesof-staging.dev/token",
      "credential_source": <one of the three below>
    }

The credential source yields the subject token, the external identity
provider's JWT for `audience`:

- `{"file": "<path>", "format": ...}`: re-read on every exchange;
- `{"url": "<url>", "headers": {...}, "format": ...}`: fetched with `GET`;
  `https`, or plain `http` only on loopback or the cloud metadata server
  (`169.254.169.254`, `metadata.google.internal`), since the request carries
  the headers and the answer is the subject token;
- `{"environment_id": "gce"}`: this GCE VM's Google ID token for `audience`,
  from the metadata server (`http://metadata.google.internal`, or
  `$GCE_METADATA_HOST` as google-auth reads it), with `Metadata-Flavor:
  Google` and `format=full`.

`format` is optional: `{"type": "text"}` (the default; the whole body,
stripped) or `{"type": "json", "subject_token_field_name": "<field>"}`.

The exchange is `POST <token_url>` (form-encoded, no redirect followed):
`grant_type` token-exchange, `requested_token_type` access token,
`subject_token`, `subject_token_type`, `audience`, and `resource`, the target
workload identity as `service:<uuid>` (`workload_identity`, or
`--workload-identity` / `$LUMECTL_WORKLOAD_IDENTITY` filling a missing one).
The answer's `access_token`
is a Lumesof service access token; it is kept in memory and exchanged again
once it has `WORKLOAD_REFRESH_MARGIN_SECONDS` or fewer left.

A configuration lumectl cannot use exits `10`, naming the field; a refused
exchange (`4xx`) `15`; an endpoint that does not answer, or answers `5xx` or
something unusable, `12`; a subject-token file that cannot be read `11`, and
so is a `workload_identity` missing from both the file and the flag,
malformed, or disagreeing with the flag.

`ExternalTokenSource` is `--external-token -|<file>`: the external token the
caller already holds, exchanged once per invocation with the same form, never
stored and never refreshed (expired: `15`).
Nothing here repeats a subject token, an access token or a `url` source's
header values.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import http.client
import json
import logging
from pathlib import Path
import shlex
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

from lumecode.actgraph.lumectl.auth.caller_token_source import (
    EXTERNAL_TOKEN_FLAG,
    WORKLOAD_REFRESH_MARGIN_SECONDS,
    normalizeWorkloadIdentity,
    parseCallerToken,
)
from lumecode.actgraph.lumectl.auth.user_token_source import (
    UserToken,
    buildOpener,
    sanitizeDetail,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.printable import printable

__all__ = [
    "EXTERNAL_ACCOUNT_TYPE",
    "EXCHANGE_TIMEOUT_SECONDS",
    "GCE_METADATA_HOST_ENV_VAR",
    "ExternalAccountConfig",
    "ExternalTokenSource",
    "FederatedTokenSource",
    "forgetInvocationState",
    "parseExternalAccountConfig",
]

EXTERNAL_ACCOUNT_TYPE = "external_account"
SUBJECT_TOKEN_TYPE_JWT = "urn:ietf:params:oauth:token-type:jwt"
GRANT_TYPE_TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange"
TOKEN_TYPE_ACCESS_TOKEN = "urn:ietf:params:oauth:token-type:access_token"
GCE_ENVIRONMENT_ID = "gce"
GCE_METADATA_HOST_ENV_VAR = "GCE_METADATA_HOST"
GCE_METADATA_DEFAULT_HOST = "metadata.google.internal"
GCE_IDENTITY_PATH = "/computeMetadata/v1/instance/service-accounts/default/identity"
EXCHANGE_TIMEOUT_SECONDS = 30.0
_LOCAL_HTTP_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_METADATA_HTTP_HOSTS = frozenset({"169.254.169.254", "metadata.google.internal"})
_MAX_SUBJECT_TOKEN_BYTES = 64 * 1024

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class _SubjectTokenFormat:
    fieldName: str | None = None  # `None`: text


@dataclass(frozen=True)
class _FileSource:
    path: str
    format: _SubjectTokenFormat


@dataclass(frozen=True)
class _UrlSource:
    url: str
    headers: tuple[tuple[str, str], ...] = field(repr=False)
    format: _SubjectTokenFormat


@dataclass(frozen=True)
class _GceSource:
    pass


@dataclass(frozen=True)
class ExternalAccountConfig:
    """A checked external-account configuration.

    `document` is the configuration as lumectl stores it: the file's own
    members, with a relative `credential_source.file` made absolute. Its
    `repr` is left out: a `url` source's headers can carry a secret.
    """

    audience: str
    tokenUrl: str
    source: _FileSource | _UrlSource | _GceSource | None
    document: dict[str, Any] = field(repr=False)
    #: The target workload identity, `service:<uuid>`: the exchange's `resource`.
    workloadIdentity: str = ""


def _invalid(credFile: str, what: str) -> LumeCliError:
    return makeError(
        ErrorType.validation,
        f"The credential file {printable(credFile)} cannot be used: {what}.",
        details={"cred_file": printable(credFile)},
    )


def _checkTokenUrl(value: object, credFile: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise _invalid(credFile, "token_url must be a URL")
    try:
        parts = urllib.parse.urlsplit(value.strip())
        host = parts.hostname
        parts.port  # noqa: B018 - a malformed port raises here
    except ValueError:
        raise _invalid(credFile, "token_url is not a valid URL") from None
    if not host or parts.username is not None or parts.password is not None or parts.fragment:
        raise _invalid(credFile, "token_url must be an https:// URL with a host and no credentials")
    if parts.scheme == "https" or (parts.scheme == "http" and host in _LOCAL_HTTP_HOSTS):
        return value.strip()
    raise _invalid(credFile, "token_url must use https (http is allowed only for 127.0.0.1, localhost and ::1)")


def _checkSourceUrl(value: object, credFile: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise _invalid(credFile, "credential_source.url must be a URL")
    try:
        parts = urllib.parse.urlsplit(value.strip())
        host = parts.hostname
        parts.port  # noqa: B018 - a malformed port raises here
    except ValueError:
        raise _invalid(credFile, "credential_source.url is not a valid URL") from None
    if not host or parts.username is not None or parts.password is not None or parts.fragment:
        raise _invalid(credFile, "credential_source.url must be a URL with a host and no credentials")
    # The `GET` carries the configured header values and answers an
    # exchangeable subject token, so both cross the wire: in the clear only to
    # this machine or the cloud metadata server, the local sources AIP-4117
    # serves over plain http. Any other host must be https.
    if parts.scheme == "https" or (
        parts.scheme == "http" and (host in _LOCAL_HTTP_HOSTS or host in _METADATA_HTTP_HOSTS)
    ):
        return value.strip()
    raise _invalid(
        credFile,
        "credential_source.url must use https (http is allowed only for loopback and the cloud metadata"
        " servers 169.254.169.254 and metadata.google.internal)",
    )


def _parseFormat(source: Mapping[str, Any], credFile: str) -> _SubjectTokenFormat:
    raw = source.get("format")
    if raw is None:
        return _SubjectTokenFormat()
    if not isinstance(raw, dict):
        raise _invalid(credFile, "credential_source.format must be an object")
    kind = raw.get("type", "text")
    if kind == "text":
        return _SubjectTokenFormat()
    if kind == "json":
        fieldName = raw.get("subject_token_field_name")
        if not isinstance(fieldName, str) or not fieldName:
            raise _invalid(credFile, "credential_source.format.subject_token_field_name must name a field")
        return _SubjectTokenFormat(fieldName=fieldName)
    raise _invalid(credFile, "credential_source.format.type must be text or json")


def _selectorError(credFile: str, what: str) -> LumeCliError:
    return makeError(
        ErrorType.config,
        f"The credential file {printable(credFile)} names no usable target workload identity: {what}.",
        details={"cred_file": printable(credFile)},
    )


def _resolveSelector(document: Mapping[str, Any], credFile: str, workloadIdentity: str | None) -> str:
    """The configuration's `workload_identity`, filled by `workloadIdentity`
    (`--workload-identity` or `$LUMECTL_WORKLOAD_IDENTITY`, already normalized)
    when it has none, as `service:<uuid>`. Missing from both, malformed, or a
    file and a flag that disagree: config (`11`)."""
    raw = document.get("workload_identity")
    if raw is None:
        if workloadIdentity is None:
            raise _selectorError(
                credFile,
                "set workload_identity in it to the identity's UUID, or pass --workload-identity <uuid>",
            )
        return workloadIdentity
    if not isinstance(raw, str):
        raise _selectorError(credFile, "workload_identity must be the identity's UUID")
    try:
        fromFile = normalizeWorkloadIdentity(raw)
    except ValueError:
        raise _selectorError(credFile, f"workload_identity {printable(raw)!r} is not an identity UUID") from None
    if workloadIdentity is not None and workloadIdentity != fromFile:
        raise _selectorError(
            credFile,
            f"its workload_identity {fromFile} is not --workload-identity {workloadIdentity}",
        )
    return fromFile


def parseExternalAccountConfig(
    document: object, *, credFile: str, workingDirectory: Path, workloadIdentity: str | None = None
) -> ExternalAccountConfig:
    """`document` (the parsed JSON) as an `ExternalAccountConfig`.

    A relative `credential_source.file` is resolved against
    `workingDirectory`, as the path was given there. Raises `LumeCliError`
    (validation, `10`) naming the first field that cannot be used, or config
    (`11`) for the target workload identity (`_resolveSelector`), which the
    stored document carries as `service:<uuid>`.
    """
    if not isinstance(document, dict) or document.get("type") != EXTERNAL_ACCOUNT_TYPE:
        raise _invalid(credFile, f"its type is not {EXTERNAL_ACCOUNT_TYPE}")
    audience = document.get("audience")
    if not isinstance(audience, str) or not audience.strip():
        raise _invalid(credFile, "audience must name the identity audience")
    if document.get("subject_token_type") != SUBJECT_TOKEN_TYPE_JWT:
        raise _invalid(credFile, f"subject_token_type must be {SUBJECT_TOKEN_TYPE_JWT}")
    tokenUrl = _checkTokenUrl(document.get("token_url"), credFile)
    source = document.get("credential_source")
    if not isinstance(source, dict):
        raise _invalid(credFile, "credential_source must be an object")
    present = [name for name in ("file", "url", "environment_id") if name in source]
    if len(present) != 1:
        raise _invalid(credFile, "credential_source must have exactly one of file, url and environment_id")
    stored = dict(document)
    storedSource = dict(source)
    parsed: _FileSource | _UrlSource | _GceSource
    if present[0] == "file":
        path = source["file"]
        if not isinstance(path, str) or not path.strip():
            raise _invalid(credFile, "credential_source.file must be a path")
        absolute = str((workingDirectory / Path(path.strip()).expanduser()).absolute())
        storedSource["file"] = absolute
        parsed = _FileSource(path=absolute, format=_parseFormat(source, credFile))
    elif present[0] == "url":
        url = _checkSourceUrl(source["url"], credFile)
        headers = source.get("headers", {})
        if not isinstance(headers, dict) or not all(
            isinstance(name, str) and isinstance(value, str) for name, value in headers.items()
        ):
            raise _invalid(credFile, "credential_source.headers must map names to strings")
        parsed = _UrlSource(url=url, headers=tuple(headers.items()), format=_parseFormat(source, credFile))
    else:
        if source["environment_id"] != GCE_ENVIRONMENT_ID:
            raise _invalid(credFile, f"credential_source.environment_id must be {GCE_ENVIRONMENT_ID}")
        parsed = _GceSource()
    stored["credential_source"] = storedSource
    selector = _resolveSelector(document, credFile, workloadIdentity)
    stored["workload_identity"] = selector
    return ExternalAccountConfig(
        audience=audience.strip(), tokenUrl=tokenUrl, source=parsed, document=stored, workloadIdentity=selector
    )


class FederatedTokenSource:
    """Exchanges the credential source's subject token for Lumesof service access tokens.

    The caller token source of a `workload_federated` account
    (`caller_token_source.CallerTokenSource`). Blocking; the latest token is
    cached for this object's life, in memory only.
    """

    kind = "workload_federated"
    #: A `401` `authentication_required` earns one fresh exchange: services
    #: answer an expired service token so, not `user_token_expired`.
    refreshesOnAuthenticationRequired = True

    def __init__(
        self,
        *,
        config: ExternalAccountConfig,
        credFile: str,
        devDomain: str,
        userAgent: str,
        environ: Mapping[str, str],
        clock: Callable[[], float] = time.time,
        opener: urllib.request.OpenerDirector | None = None,
    ) -> None:
        self._config = config
        self._credFile = credFile
        self._devDomain = devDomain
        self._userAgent = userAgent
        self._environ = environ
        self._clock = clock
        self._opener = opener if opener is not None else buildOpener()
        self._token: UserToken | None = None

    @property
    def devDomain(self) -> str:
        return self._devDomain

    @property
    def userAgent(self) -> str:
        return self._userAgent

    def precheck(self) -> None:
        return None

    def getToken(self) -> UserToken:
        cached = self._token
        if cached is not None and cached.expiresAtUnix - self._clock() > WORKLOAD_REFRESH_MARGIN_SECONDS:
            return cached
        return self.refresh()

    def refresh(self) -> UserToken:
        self._token = None
        token = self._exchange(self._subjectToken())
        self._token = token
        return token

    def signInInstruction(self) -> str:
        command = shlex.join(["lumectl", "auth", "login", "--cred-file", self._credFile])
        return f"Check the federation grant for this workload, then run `{command}` again."

    def describe(self) -> str:
        return f"the identity exchange at {self._config.tokenUrl}"

    # -- the subject token ---------------------------------------------------

    def _subjectToken(self) -> str:
        source = self._config.source
        if isinstance(source, _FileSource):
            raw = self._readSubjectFile(source.path)
            return self._extract(raw, source.format, f"the subject token file {printable(source.path)}")
        if isinstance(source, _UrlSource):
            raw = self._fetch(source.url, dict(source.headers), "the credential source URL")
            return self._extract(raw, source.format, f"the credential source at {printable(source.url)}")
        host = (self._environ.get(GCE_METADATA_HOST_ENV_VAR) or "").strip() or GCE_METADATA_DEFAULT_HOST
        query = urllib.parse.urlencode({"audience": self._config.audience, "format": "full"})
        url = f"http://{host}{GCE_IDENTITY_PATH}?{query}"
        raw = self._fetch(url, {"Metadata-Flavor": "Google"}, "the GCE metadata server")
        return self._extract(raw, _SubjectTokenFormat(), f"the GCE metadata server at {printable(host)}")

    def _readSubjectFile(self, path: str) -> bytes:
        failure: LumeCliError | None = None
        try:
            with open(path, "rb") as handle:
                raw = handle.read(_MAX_SUBJECT_TOKEN_BYTES + 1)
        except OSError as exc:
            failure = makeError(
                ErrorType.config,
                f"Cannot read the subject token file {printable(path)} named by "
                f"{printable(self._credFile)}: {exc.strerror or type(exc).__name__}.",
                details={"cred_file": printable(self._credFile)},
            )
        if failure is not None:
            raise failure
        return raw

    def _fetch(self, url: str, headers: dict[str, str], what: str) -> bytes:
        failure: LumeCliError | None = None
        request = urllib.request.Request(url, headers={"User-Agent": self._userAgent, **headers}, method="GET")
        try:
            with self._opener.open(request, timeout=EXCHANGE_TIMEOUT_SECONDS) as response:
                status = response.status
                raw = response.read(_MAX_SUBJECT_TOKEN_BYTES + 1)
        except urllib.error.HTTPError as exc:
            exc.close()
            failure = makeError(
                ErrorType.dependency,
                f"{what[0].upper()}{what[1:]} answered {exc.code} instead of a subject token.",
                details={"cred_file": printable(self._credFile), "status": exc.code},
            )
        except (urllib.error.URLError, OSError, http.client.HTTPException, ValueError) as exc:
            failure = makeError(
                ErrorType.dependency,
                f"Cannot reach {what} for a subject token: {_describeTransportError(exc)}.",
                details={"cred_file": printable(self._credFile)},
            )
        if failure is not None:
            raise failure
        if status != 200:
            raise makeError(
                ErrorType.dependency,
                f"{what[0].upper()}{what[1:]} answered {status} instead of a subject token.",
                details={"cred_file": printable(self._credFile), "status": status},
            )
        return raw

    def _extract(self, raw: bytes, fmt: _SubjectTokenFormat, what: str) -> str:
        problem = ""
        token: object = None
        if len(raw) > _MAX_SUBJECT_TOKEN_BYTES:
            problem = "it is larger than a token"
        else:
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                text = None
                problem = "it is not UTF-8"
            if text is not None and fmt.fieldName is None:
                token = text.strip()
            elif text is not None:
                try:
                    payload = json.loads(text)
                except (ValueError, RecursionError):
                    payload = None
                token = payload.get(fmt.fieldName) if isinstance(payload, dict) else None
                if not isinstance(token, str):
                    problem = f"it is not a JSON object with a {fmt.fieldName} string"
        if not problem and (not isinstance(token, str) or not token):
            problem = "it is empty"
        if problem:
            raise makeError(
                ErrorType.dependency,
                f"{what[0].upper()}{what[1:]} gave no usable subject token: {problem}.",
                details={"cred_file": printable(self._credFile)},
            )
        assert isinstance(token, str)
        return token

    # -- the exchange --------------------------------------------------------

    def _exchange(self, subjectToken: str) -> UserToken:
        tokenUrl = self._config.tokenUrl
        body = urllib.parse.urlencode(
            {
                "grant_type": GRANT_TYPE_TOKEN_EXCHANGE,
                "requested_token_type": TOKEN_TYPE_ACCESS_TOKEN,
                "subject_token": subjectToken,
                "subject_token_type": SUBJECT_TOKEN_TYPE_JWT,
                "audience": self._config.audience,
                # The target workload identity (OIDC services design §4).
                "resource": self._config.workloadIdentity,
            }
        ).encode("ascii")
        request = urllib.request.Request(
            tokenUrl,
            data=body,
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
                "User-Agent": self._userAgent,
            },
            method="POST",
        )
        failure: LumeCliError | None = None
        try:
            with self._opener.open(request, timeout=EXCHANGE_TIMEOUT_SECONDS) as response:
                status = response.status
                raw = response.read()
        except urllib.error.HTTPError as exc:
            failure = self._statusError(exc)
        except (urllib.error.URLError, OSError, http.client.HTTPException, ValueError) as exc:
            failure = makeError(
                ErrorType.dependency,
                f"Cannot reach the identity exchange at {tokenUrl}: {_describeTransportError(exc)}.",
                details={"token_url": tokenUrl},
            )
        if failure is not None:
            raise failure
        _LOG.debug(f"the identity exchange at {tokenUrl} answered {status}")
        if status != 200:
            raise self._unusable(f"status {status}")
        return self._parseAnswer(raw)

    def _statusError(self, error: urllib.error.HTTPError) -> LumeCliError:
        tokenUrl = self._config.tokenUrl
        status = error.code
        code, description = _readTokenError(error)
        details: dict[str, Any] = {"token_url": tokenUrl, "status": status}
        if code:
            details["error"] = code
        what = f"{code}{f': {description}' if description else ''}" if code else f"status {status}"
        _LOG.debug(f"the identity exchange at {tokenUrl} answered {status} {code}")
        if 400 <= status <= 499:
            return makeError(
                ErrorType.precondition,
                f"The identity exchange at {tokenUrl} refused the subject token from "
                f"{self._subjectDescription()} for workload identity {self._config.workloadIdentity} "
                f"({what}): the external identity has no federation grant to that workload identity, "
                f"or the identity is not active; check the grant and the UUID. {self.signInInstruction()}",
                details=details,
            )
        retry = " Try again shortly." if 500 <= status <= 599 else ""
        return makeError(
            ErrorType.dependency,
            f"The identity exchange at {tokenUrl} could not exchange the subject token ({what}).{retry}",
            details=details,
        )

    def _subjectDescription(self) -> str:
        return printable(self._credFile)

    def _unusable(self, what: str) -> LumeCliError:
        return makeError(
            ErrorType.dependency,
            f"The identity exchange at {self._config.tokenUrl} answered with something lumectl "
            f"cannot use ({what}).",
            details={"token_url": self._config.tokenUrl},
        )

    def _parseAnswer(self, raw: bytes) -> UserToken:
        isJson = True
        try:
            payload = json.loads(raw)
        except (ValueError, RecursionError):
            isJson = False
        if not isJson or not isinstance(payload, dict):
            raise self._unusable("the body is not a JSON object")
        accessToken = payload.get("access_token")
        expiresIn = payload.get("expires_in")
        if not isinstance(accessToken, str) or not accessToken:
            raise self._unusable("no access_token")
        if not isinstance(expiresIn, int) or isinstance(expiresIn, bool) or expiresIn <= 0:
            raise self._unusable("no positive integer expires_in")
        token = parseCallerToken(accessToken, expiresAtUnix=int(self._clock()) + expiresIn)
        if token is None:
            raise self._unusable("the access_token is not a token naming a sub and an organization_id")
        return token


#: Per process: the token read from stdin (`-`), which can be read once, and
#: each exchange's answer, so one invocation exchanges once however many
#: sources it builds (`--external-token` holds the Lumesof token in memory).
_STDIN_SUBJECT_TOKEN: list[str] = []
_EXCHANGED: dict[tuple[str, str, str], UserToken] = {}

_FEDERATED_EXPIRED = (
    f"the federated token expired; obtain a fresh external token and run again with {EXTERNAL_TOKEN_FLAG}"
)


def forgetInvocationState() -> None:
    """Forget the stdin token and the exchanges this process holds: a new
    invocation. lumectl runs one per process; tests run several in one."""
    _STDIN_SUBJECT_TOKEN.clear()
    _EXCHANGED.clear()


class ExternalTokenSource(FederatedTokenSource):
    """`--external-token -|<file>` with `--workload-identity`: an external OIDC token
    the caller already holds, exchanged once for this invocation.

    Not a sign-in: nothing is stored. The external token is read from stdin
    (`-`) or the file, once; the Lumesof token is held in memory and never
    refreshed: once it has expired, `getToken` and `refresh` raise `15`. A
    token that cannot be read, or an empty one, is `10`.
    """

    kind = "external_token"
    refreshesOnAuthenticationRequired = False

    def __init__(
        self,
        *,
        tokenFile: str,
        workloadIdentity: str,
        tokenUrl: str,
        audience: str,
        devDomain: str,
        userAgent: str,
        environ: Mapping[str, str],
        stdin: Callable[[], str],
        clock: Callable[[], float] = time.time,
        opener: urllib.request.OpenerDirector | None = None,
    ) -> None:
        config = ExternalAccountConfig(
            audience=audience, tokenUrl=tokenUrl, source=None, document={}, workloadIdentity=workloadIdentity
        )
        super().__init__(
            config=config,
            credFile=tokenFile,
            devDomain=devDomain,
            userAgent=userAgent,
            environ=environ,
            clock=clock,
            opener=opener,
        )
        self._tokenFile = tokenFile
        self._readStdin = stdin

    def getToken(self) -> UserToken:
        cached = self._token
        if cached is None:
            subjectToken = self._subjectToken()
            key = (self._config.tokenUrl, self._config.workloadIdentity, subjectToken)
            cached = _EXCHANGED.get(key)
            if cached is None:
                cached = self._exchange(subjectToken)
                _EXCHANGED[key] = cached
            self._token = cached
        if cached.expiresAtUnix <= self._clock():
            raise self._expired()
        return cached

    def refresh(self) -> UserToken:
        # A service refused the token, or it ran out: there is no refresh.
        raise self._expired()

    def signInInstruction(self) -> str:
        return f"Obtain a fresh external token and run again with {EXTERNAL_TOKEN_FLAG}."

    def _expired(self) -> LumeCliError:
        return makeError(
            ErrorType.precondition,
            _FEDERATED_EXPIRED,
            details={"workload_identity": self._config.workloadIdentity},
        )

    def _subjectDescription(self) -> str:
        return "stdin" if self._tokenFile == "-" else printable(self._tokenFile)

    def _subjectToken(self) -> str:
        if self._tokenFile == "-":
            if not _STDIN_SUBJECT_TOKEN:
                _STDIN_SUBJECT_TOKEN.append(self._readStdin().strip())
            token = _STDIN_SUBJECT_TOKEN[0]
            what = "stdin"
        else:
            failure: LumeCliError | None = None
            try:
                with open(self._tokenFile, "rb") as handle:
                    raw = handle.read(_MAX_SUBJECT_TOKEN_BYTES + 1)
            except OSError as exc:
                failure = makeError(
                    ErrorType.validation,
                    f"Cannot read the external token file {printable(self._tokenFile)}: "
                    f"{exc.strerror or type(exc).__name__}.",
                    details={"external_token": printable(self._tokenFile)},
                )
            if failure is not None:
                raise failure
            token = raw.decode("utf-8", "replace").strip() if len(raw) <= _MAX_SUBJECT_TOKEN_BYTES else ""
            what = f"the external token file {printable(self._tokenFile)}"
        if not token:
            raise makeError(
                ErrorType.validation,
                f"{EXTERNAL_TOKEN_FLAG} read no external token from {what}.",
                details={"external_token": self._subjectDescription()},
            )
        return token


def _readTokenError(error: urllib.error.HTTPError) -> tuple[str, str]:
    """RFC 6749 §5.2's `error` and `error_description`, sanitized; `""` when absent."""
    try:
        payload = json.loads(error.read())
    except (ValueError, RecursionError, OSError, http.client.HTTPException):
        return "", ""
    finally:
        error.close()
    if not isinstance(payload, dict):
        return "", ""
    code = payload.get("error")
    description = payload.get("error_description")
    return (
        sanitizeDetail(code) if isinstance(code, str) else "",
        sanitizeDetail(description) if isinstance(description, str) else "",
    )


def _describeTransportError(error: BaseException) -> str:
    if isinstance(error, urllib.error.URLError):
        reason = error.reason
        if isinstance(reason, BaseException):
            return type(reason).__name__ if not str(reason) else str(reason)
        return str(reason)
    if isinstance(error, TimeoutError):
        return f"no answer within {int(EXCHANGE_TIMEOUT_SECONDS)} seconds"
    # The type only: a `ValueError`'s text can repeat a header value.
    return type(error).__name__


def credentialSourceDescription(config: ExternalAccountConfig) -> str:
    """`file`, `url` or `gce`: which credential source a configuration uses."""
    source = config.source
    if isinstance(source, _FileSource):
        return "file"
    if isinstance(source, _UrlSource):
        return "url"
    return "gce"
