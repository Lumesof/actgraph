"""Which `CallerTokenSource` a command uses (`auth/caller_token_source.py`).

1. `--access-token-file`, else `$LUMECTL_AUTH_ACCESS_TOKEN_FILE`: that file's
   token, whatever the active account; nothing is read from or written to the
   local state.
2. `--external-token`, else `$LUMECTL_EXTERNAL_TOKEN_FILE`, with the target
   workload identity (`--workload-identity`, else `$LUMECTL_WORKLOAD_IDENTITY`):
   the external token exchanged once for this invocation at
   `https://identity.api.<d>/token`, audience `identity.<d>`; nothing stored.
   Beside an access token file, or without a target identity: `10`.
3. Otherwise the dev domain's active account, by its `kind`: `user` (or no
   account at all, whose source raises the sign-in instruction on use) the
   session exchange; `workload_federated` the RFC 8693 exchange of its stored
   configuration; `workload_key` the key file at its stored path.

A target workload identity given with neither an external token nor an
active cred-file account is a usage error (`10`); one that differs from the
active cred-file account's stored identity is a config error (`11`), as is a
stored workload configuration lumectl can no longer use, naming `auth login
--cred-file`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
import shlex
import sys
import time
import urllib.request

from lumecode.actgraph.local_state.local_state import (
    ACCOUNT_KIND_WORKLOAD_FEDERATED,
    ACCOUNT_KIND_WORKLOAD_KEY,
)
from lumecode.actgraph.lumectl.auth.caller_token_source import (
    ACCESS_TOKEN_FILE_FLAG,
    EXTERNAL_TOKEN_FLAG,
    WORKLOAD_IDENTITY_FLAG,
    AccessTokenFileSource,
    CallerTokenSource,
    resolveAccessTokenFile,
    resolveExternalTokenFile,
    resolveWorkloadIdentity,
)
from lumecode.actgraph.lumectl.auth.external_account import (
    ExternalTokenSource,
    FederatedTokenSource,
    parseExternalAccountConfig,
)
from lumecode.actgraph.lumectl.core.environments import identityApiUrl
from lumecode.actgraph.lumectl.auth.login import normalizeServiceUrl
from lumecode.actgraph.lumectl.auth.session_store import ActiveAccount, readActiveAccount
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource, isCompactJwt
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError

__all__ = ["CREDENTIAL_FILE_KEY", "EXTERNAL_ACCOUNT_KEY", "IDENTITY_API_URL_FLAG", "callerTokenSource", "identityApiOriginFor", "identityTokenUrlFor"]

#: The global override of the identity API (`oidc-api`), as `--cts-api-url` is
#: CTS's: a local server or a test's. Unset, `https://identity.api.<d>`.
IDENTITY_API_URL_FLAG = "--identity-api-url"

#: `credential_config`'s members: the path `auth login --cred-file` was given
#: (absolute), and for an external account its checked configuration.
CREDENTIAL_FILE_KEY = "cred_file"
EXTERNAL_ACCOUNT_KEY = "external_account"


def callerTokenSource(
    *,
    environ: Mapping[str, str],
    devDomain: str,
    userAgent: str,
    accessTokenFile: str | None = None,
    externalTokenFile: str | None = None,
    workloadIdentity: str | None = None,
    clock: Callable[[], float] = time.time,
    opener: urllib.request.OpenerDirector | None = None,
    identityTokenUrl: str | None = None,
    stdin: Callable[[], str] | None = None,
) -> CallerTokenSource:
    """The caller token source for this invocation under `devDomain`.

    `accessTokenFile`, `externalTokenFile` and `workloadIdentity` are
    `--access-token-file`, `--external-token` and `--workload-identity`
    (`None` when not given); their variables in `environ` are read when they
    are not. `identityTokenUrl` is the exchange endpoint for an external
    token (default `https://identity.api.<d>/token`; a test's in-process
    oidc-api), and `stdin` reads `-` (default the process's stdin). Raises
    `LumeCliError` as the module docstring maps each refusal, and (`11`, `12`)
    when the local state cannot be read.
    """
    path = resolveAccessTokenFile(accessTokenFile, environ)
    externalToken = resolveExternalTokenFile(externalTokenFile, environ)
    selector = resolveWorkloadIdentity(workloadIdentity, environ)
    if path is not None and externalToken is not None:
        raise makeError(
            ErrorType.validation,
            f"{EXTERNAL_TOKEN_FLAG} and {ACCESS_TOKEN_FILE_FLAG} each supply the caller; give one.",
        )
    if externalToken is not None:
        if externalToken != "-" and isCompactJwt(externalToken) and not _isExistingFile(externalToken):
            # The token itself on the command line: it would sit in shell
            # history and the process list. Nothing of it is repeated.
            raise makeError(
                ErrorType.validation,
                f"{EXTERNAL_TOKEN_FLAG} takes `-` (the token on stdin) or a file holding it, never the "
                f"token itself: pipe it, e.g. `<your token command> | lumectl {EXTERNAL_TOKEN_FLAG} - "
                f"{WORKLOAD_IDENTITY_FLAG} <uuid> ...`.",
            )
        if selector is None:
            raise makeError(
                ErrorType.validation,
                f"{EXTERNAL_TOKEN_FLAG} needs the target workload identity: {WORKLOAD_IDENTITY_FLAG} <uuid> "
                "or $LUMECTL_WORKLOAD_IDENTITY.",
            )
        return ExternalTokenSource(
            tokenFile=externalToken,
            workloadIdentity=selector,
            tokenUrl=identityTokenUrl or f"{identityApiUrl(devDomain)}/token",
            audience=f"identity.{devDomain}",
            devDomain=devDomain,
            userAgent=userAgent,
            environ=environ,
            stdin=stdin if stdin is not None else sys.stdin.read,
            clock=clock,
            opener=opener,
        )
    if path is not None:
        if selector is not None:
            raise _selectorWithoutFederation()
        return AccessTokenFileSource(path=path, devDomain=devDomain, userAgent=userAgent)
    account = readActiveAccount(environ=environ, devDomain=devDomain)
    if selector is not None and (
        account is None or account.kind not in (ACCOUNT_KIND_WORKLOAD_FEDERATED, ACCOUNT_KIND_WORKLOAD_KEY)
    ):
        raise _selectorWithoutFederation()
    if account is None or account.isUser:
        return UserTokenSource(
            environ=environ, userAgent=userAgent, clock=clock, opener=opener, devDomain=devDomain
        )
    credFile = _storedCredFile(account)
    if account.kind == ACCOUNT_KIND_WORKLOAD_FEDERATED:
        config = None
        try:
            config = parseExternalAccountConfig(
                (account.credentialConfig or {}).get(EXTERNAL_ACCOUNT_KEY),
                credFile=credFile,
                workingDirectory=Path("/"),
            )
        except LumeCliError:
            config = None
        if config is None:
            raise _unusableStoredAccount(account, credFile)
        if selector is not None and selector != config.workloadIdentity:
            raise makeError(
                ErrorType.config,
                f"The target workload identity {selector} is not the active account's "
                f"{config.workloadIdentity}; sign in with `lumectl auth login --cred-file {credFile} "
                f"{WORKLOAD_IDENTITY_FLAG} <uuid>` to change it, or drop {WORKLOAD_IDENTITY_FLAG}.",
                details={"workload_identity": selector, "stored": config.workloadIdentity},
            )
        return FederatedTokenSource(
            config=config,
            credFile=credFile,
            devDomain=devDomain,
            userAgent=userAgent,
            environ=environ,
            clock=clock,
            opener=opener,
        )
    if account.kind == ACCOUNT_KIND_WORKLOAD_KEY:
        # Imported here: the key source needs `cryptography`, which no other
        # account kind does.
        from lumecode.actgraph.lumectl.auth.workload_key import (
            WorkloadKeyTokenSource,
            readWorkloadKeyFile,
        )

        keyFile = readWorkloadKeyFile(credFile, missingErrorType=ErrorType.config)
        # The file at the stored path must still be the signed-in workload's:
        # a key of another identity written over it would act as that one.
        identity = keyFile.certificate.certifiedIdentity
        keyAccount = f"service:{identity.identityUuid}" if identity is not None else ""
        if keyAccount != account.accountId:
            command = shlex.join(["lumectl", "auth", "login", "--cred-file", credFile])
            raise makeError(
                ErrorType.config,
                f"The key file {credFile} is now a key of {keyAccount or 'no identity'}, not of the stored "
                f"account {account.accountId}. Run `{command}` again to sign in as the file's workload.",
                details={"account_id": account.accountId, "key_account_id": keyAccount, "kind": account.kind},
            )
        if selector is not None and selector != keyAccount:
            raise makeError(
                ErrorType.config,
                f"The target workload identity {selector} is not the active key account's {keyAccount}; drop "
                f"{WORKLOAD_IDENTITY_FLAG}, or sign in with that identity's key.",
                details={"workload_identity": selector, "stored": keyAccount},
            )
        return WorkloadKeyTokenSource(keyFile=keyFile, devDomain=devDomain, userAgent=userAgent, clock=clock)
    raise _unusableStoredAccount(account, credFile)


def identityApiOriginFor(args: object) -> str | None:
    """`--identity-api-url`, checked and normalized as a bare origin (https, or
    http on loopback; else `10` naming the flag); `None` when the flag is
    absent or blank (the dev domain's)."""
    origin = getattr(args, "identity_api_url", None)
    if origin is None or not str(origin).strip():
        return None
    return normalizeServiceUrl(str(origin), flag=IDENTITY_API_URL_FLAG)


def identityTokenUrlFor(args: object) -> str | None:
    """`--identity-api-url`'s `/token` (`identityApiOriginFor`); `None` when
    the flag is absent or blank."""
    origin = identityApiOriginFor(args)
    return None if origin is None else f"{origin}/token"


def _isExistingFile(value: str) -> bool:
    """Whether `value` names an existing file; an OS refusal (a name too long,
    say -- a token passed as the path) is "no", never an error carrying it."""
    try:
        return Path(value).is_file()
    except (OSError, ValueError):
        return False


def _selectorWithoutFederation() -> LumeCliError:
    return makeError(
        ErrorType.validation,
        f"{WORKLOAD_IDENTITY_FLAG} (or $LUMECTL_WORKLOAD_IDENTITY) names the target of a federated exchange: "
        f"give it with {EXTERNAL_TOKEN_FLAG}, or at `lumectl auth login --cred-file`.",
    )


def _storedCredFile(account: ActiveAccount) -> str:
    credFile = (account.credentialConfig or {}).get(CREDENTIAL_FILE_KEY)
    if not isinstance(credFile, str) or not credFile:
        raise _unusableStoredAccount(account, "<path>")
    return credFile


def _unusableStoredAccount(account: ActiveAccount, credFile: str) -> LumeCliError:
    command = shlex.join(["lumectl", "auth", "login", "--cred-file", credFile])
    return makeError(
        ErrorType.config,
        f"The stored workload account {account.accountId} ({account.kind}) cannot be used. "
        f"Run `{command}` again.",
        details={"account_id": account.accountId, "kind": account.kind},
    )
