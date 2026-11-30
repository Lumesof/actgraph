"""The caller token every lumectl command presents, from one source per account kind.

`LUMECTL_DESIGN.md`, `### Auth`, "Workload accounts": every command that calls
a Lumesof service with a caller token -- `clusters` through Cluster Manager,
`connections` through Connection Gateway, `jobs submit`'s mint at the
Capability Token Service -- builds it from exactly one `CallerTokenSource`:

- a user account: the stored session exchanged at the Auth API Server
  (`user_token_source.UserTokenSource`);
- a workload account signed in with an external-account configuration: the
  RFC 8693 exchange (`external_account.FederatedTokenSource`);
- a workload account signed in with a workload identity key file: tokens
  minted locally (`workload_key.WorkloadKeyTokenSource`);
- `--access-token-file`, or `$LUMECTL_AUTH_ACCESS_TOKEN_FILE`, for one
  invocation: the file's token, whatever the active account
  (`AccessTokenFileSource`).

`caller_tokens.callerTokenSource` chooses. Every source keeps its token in
process memory only; nothing here writes a token to disk, a log or a message.

Blocking (standard-library I/O), as the callers are.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Protocol
import uuid

from lumecode.actgraph.lumectl.auth.user_token_source import (
    UserToken,
    decodeUnverifiedClaims,
    isCompactJwt,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.printable import printable

__all__ = [
    "ACCESS_TOKEN_FILE_ENV_VAR",
    "ACCESS_TOKEN_FILE_FLAG",
    "EXTERNAL_TOKEN_FILE_ENV_VAR",
    "EXTERNAL_TOKEN_FLAG",
    "WORKLOAD_IDENTITY_ENV_VAR",
    "WORKLOAD_IDENTITY_FLAG",
    "WORKLOAD_KEY_TYPE",
    "WORKLOAD_REFRESH_MARGIN_SECONDS",
    "AccessTokenFileSource",
    "CallerTokenSource",
    "normalizeWorkloadIdentity",
    "parseCallerToken",
    "resolveAccessTokenFile",
    "resolveExternalTokenFile",
    "resolveWorkloadIdentity",
    "refuseStdinPromptWithExternalToken",
]

ACCESS_TOKEN_FILE_FLAG = "--access-token-file"
#: gcloud's `CLOUDSDK_AUTH_ACCESS_TOKEN_FILE` pattern under lumectl's prefix
#: (the design's deviation from gcloud: gcloud reads its own name, and
#: `connections setup --run` runs gcloud).
ACCESS_TOKEN_FILE_ENV_VAR = "LUMECTL_AUTH_ACCESS_TOKEN_FILE"
#: `--external-token -|<file>`: an external OIDC token, from stdin or a file,
#: exchanged once for this invocation (`external_account.ExternalTokenSource`).
EXTERNAL_TOKEN_FLAG = "--external-token"
EXTERNAL_TOKEN_FILE_ENV_VAR = "LUMECTL_EXTERNAL_TOKEN_FILE"
#: `--workload-identity <uuid|service:uuid>`: the target workload identity of
#: the federated exchange (the design's "The target workload identity").
WORKLOAD_IDENTITY_FLAG = "--workload-identity"
WORKLOAD_IDENTITY_ENV_VAR = "LUMECTL_WORKLOAD_IDENTITY"
_SERVICE_PREFIX = "service:"
#: A workload source exchanges or mints again once its token has this many
#: seconds or fewer left.
WORKLOAD_REFRESH_MARGIN_SECONDS = 300
#: The `type` of the key file `iam workload-identities keys create` writes
#: (`workload_key.py`). Here, standard library only, so `auth login` can tell
#: the two credential files apart without loading `cryptography`.
WORKLOAD_KEY_TYPE = "lumesof_workload_identity_key"
#: A bearer token is one line; anything longer than this is not one.
_MAX_TOKEN_FILE_BYTES = 64 * 1024


class CallerTokenSource(Protocol):
    """Where a command's caller token comes from.

    `getToken` is the cached token, or a new one when the cache is empty or
    about to expire; `refresh` always obtains a new one -- the one retry a
    caller makes after a service refused the token as expired. Both raise
    `LumeCliError`. `signInInstruction` is the sentence a refusal ends with;
    `describe` names where the token came from for a message.
    """

    kind: str
    #: Whether a caller's one retry with a refreshed token also follows a `401`
    #: whose reason is `authentication_required` (every source's follows
    #: `user_token_expired`). True for a workload source: conngw-grpc and
    #: cluster-manager-grpc answer every refused service token, an expired one
    #: included, `authentication_required` (or with no reason, which the
    #: gateways read so), and a fresh token costs one mint or exchange. False
    #: for a user (a refused session stays refused) and a file (never
    #: refreshed).
    refreshesOnAuthenticationRequired: bool

    @property
    def devDomain(self) -> str: ...

    @property
    def userAgent(self) -> str: ...

    def precheck(self) -> None: ...

    def getToken(self) -> UserToken: ...

    def refresh(self) -> UserToken: ...

    def signInInstruction(self) -> str: ...

    def describe(self) -> str: ...


def parseCallerToken(token: str, *, expiresAtUnix: int | None = None) -> UserToken | None:
    """`token` as a `UserToken`, its claims read WITHOUT verifying it; `None`
    when it is not a compact JWT naming a `sub` and an `organization_id`.

    `expiresAtUnix` is used when given (an exchange's `expires_in`); otherwise
    the token's `exp`, `0` when it has none. The services it is presented to
    verify it; lumectl reads the claims only to name the organization and the
    account.
    """
    if not isCompactJwt(token):
        return None
    claims = decodeUnverifiedClaims(token)
    if claims is None:
        return None
    subject = claims.get("sub")
    organizationId = claims.get("organization_id")
    if not isinstance(subject, str) or not subject:
        return None
    if not isinstance(organizationId, str) or not organizationId:
        return None
    if expiresAtUnix is None:
        exp = claims.get("exp")
        expiresAtUnix = exp if isinstance(exp, int) and not isinstance(exp, bool) else 0
    email = claims.get("email")
    return UserToken(
        token=token,
        expiresAtUnix=expiresAtUnix,
        subject=subject,
        organizationId=organizationId,
        email=email if isinstance(email, str) else "",
    )


def resolveAccessTokenFile(flagValue: str | None, environ: Mapping[str, str]) -> str | None:
    """The access token file for this invocation: `--access-token-file`, else
    `$LUMECTL_AUTH_ACCESS_TOKEN_FILE`, else `None`. A blank value is unset."""
    for value in (flagValue, environ.get(ACCESS_TOKEN_FILE_ENV_VAR)):
        if value is not None and value.strip():
            return value.strip()
    return None


def normalizeWorkloadIdentity(value: str) -> str:
    """`value`, an identity UUID bare or as `service:<uuid>`, as `service:<uuid>`
    (canonical lower-case UUID): the only form `/token` takes as `resource`.

    Raises:
        ValueError: `value` is neither form.
    """
    text = value.strip()
    bare = text[len(_SERVICE_PREFIX):] if text.startswith(_SERVICE_PREFIX) else text
    try:
        identity = uuid.UUID(bare)
    except (ValueError, AttributeError):
        raise ValueError(f"{value!r} is not an identity UUID, bare or as service:<uuid>") from None
    if str(identity) != bare.lower():
        raise ValueError(f"{value!r} is not an identity UUID, bare or as service:<uuid>")
    return f"{_SERVICE_PREFIX}{identity}"


def resolveExternalTokenFile(flagValue: str | None, environ: Mapping[str, str]) -> str | None:
    """`--external-token`, else `$LUMECTL_EXTERNAL_TOKEN_FILE`, else `None`. A blank value is unset."""
    for value in (flagValue, environ.get(EXTERNAL_TOKEN_FILE_ENV_VAR)):
        if value is not None and value.strip():
            return value.strip()
    return None


def resolveWorkloadIdentity(flagValue: str | None, environ: Mapping[str, str]) -> str | None:
    """`--workload-identity`, else `$LUMECTL_WORKLOAD_IDENTITY`, normalized
    (`normalizeWorkloadIdentity`); `None` when neither is set.

    Raises:
        LumeCliError: (validation, `10`) a value that is not an identity UUID.
    """
    for source, value in ((WORKLOAD_IDENTITY_FLAG, flagValue), (f"${WORKLOAD_IDENTITY_ENV_VAR}", environ.get(WORKLOAD_IDENTITY_ENV_VAR))):
        if value is not None and value.strip():
            try:
                return normalizeWorkloadIdentity(value)
            except ValueError:
                raise makeError(
                    ErrorType.validation,
                    f"{source} must be a workload identity's UUID, bare or as service:<uuid>, got "
                    f"{printable(value.strip())!r}.",
                    details={"workload_identity": printable(value.strip())},
                ) from None
    return None


def refuseStdinPromptWithExternalToken(
    environ: Mapping[str, str], externalTokenFile: str | None = None, *, remedy: str = "pass --yes"
) -> None:
    """Raise `10` before a prompt on stdin when `--external-token -` reads the token from stdin.

    The token and the answer cannot share stdin. `externalTokenFile` is the
    flag's value (`None` when not given); the variable in `environ` is read
    when it is not. `remedy` is the command's own way to skip its prompt.
    """
    if resolveExternalTokenFile(externalTokenFile, environ) == "-":
        raise makeError(
            ErrorType.validation,
            f"{EXTERNAL_TOKEN_FLAG} - reads the external token from stdin, which cannot also answer this "
            f"command's prompt: {remedy}, or give {EXTERNAL_TOKEN_FLAG} a file holding the token.",
        )


class AccessTokenFileSource:
    """A ready caller token in a file, for one invocation.

    The file holds one bearer token, a user's or a workload's. It overrides
    the active account, is never stored, and is never refreshed: a service
    that refuses it, as expired or otherwise, ends the command with exit `15`
    (`refresh` raises). Read once, on first use.
    """

    kind = "access_token_file"
    refreshesOnAuthenticationRequired = False

    def __init__(self, *, path: str, devDomain: str, userAgent: str) -> None:
        self._path = path
        self._devDomain = devDomain
        self._userAgent = userAgent
        self._token: UserToken | None = None

    @property
    def devDomain(self) -> str:
        return self._devDomain

    @property
    def userAgent(self) -> str:
        return self._userAgent

    def precheck(self) -> None:
        self.getToken()

    def getToken(self) -> UserToken:
        if self._token is None:
            self._token = self._read()
        return self._token

    def refresh(self) -> UserToken:
        raise makeError(
            ErrorType.precondition,
            f"The token in {self._shownPath()} was refused, and an access token file is never "
            f"refreshed. {self.signInInstruction()}",
            details={"access_token_file": self._shownPath()},
        )

    def signInInstruction(self) -> str:
        return (
            f"Put a fresh token in {self._shownPath()}, or drop {ACCESS_TOKEN_FILE_FLAG} "
            f"and ${ACCESS_TOKEN_FILE_ENV_VAR} to use the signed-in account."
        )

    def describe(self) -> str:
        return f"the token in {self._shownPath()}"

    def _shownPath(self) -> str:
        return printable(self._path)

    def _read(self) -> UserToken:
        path = Path(self._path)
        failure = None
        try:
            with path.open("rb") as handle:
                raw = handle.read(_MAX_TOKEN_FILE_BYTES + 1)
        except OSError as exc:
            failure = makeError(
                ErrorType.validation,
                f"Cannot read the access token file {self._shownPath()}: "
                f"{exc.strerror or type(exc).__name__}.",
                details={"access_token_file": self._shownPath()},
            )
        if failure is not None:
            raise failure
        token = None
        if len(raw) <= _MAX_TOKEN_FILE_BYTES:
            try:
                token = parseCallerToken(raw.decode("ascii").strip())
            except UnicodeDecodeError:
                token = None
        if token is None:
            # Nothing of the file is repeated: it may hold a secret.
            raise makeError(
                ErrorType.validation,
                f"The access token file {self._shownPath()} does not hold one bearer token: "
                "a compact JWT naming a sub and an organization_id.",
                details={"access_token_file": self._shownPath()},
            )
        return token

