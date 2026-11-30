"""Where `lumectl auth login` keeps the session it obtained.

The signed-in account's row of `tab_accounts` in `lumectl`'s local state
database (`//lumecode/actgraph/local_state`, `lumectl.db` in the config
directory: the directory named by `local_state.CONFIG_DIR_ENV_VAR`, else
`local_state.DEFAULT_CONFIG_DIR`). Accounts are kept per
[dev domain](`core/environments.py`): signing in upserts the account's row and
makes it the only active one for that dev domain, in one transaction, and every
reader reads the current dev domain's active account. Signing in to staging
does not sign production out.

The session cookie is a bearer credential for the account. The store creates
the database file `0600` before SQLite opens it and a missing config directory
`0700`; the file mode is the cookie's only protection.

An account is a user's (the browser sign-in's session) or a workload's (`auth
login --cred-file`: an external-account configuration, or the path of a
workload identity key file, in `credential_config`; never a token). Readers of
a session (`readSession`) see only a user account's; `readActiveAccount` reads
either kind.

A database this `lumectl` cannot use -- not a database, newer than it knows, or
in a directory it cannot create or write -- is a config error (exit `11`); one
another process holds locked past the busy timeout is a dependency error
(exit `12`). Every message names the database.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
import time

from lumecode.actgraph.local_state.local_state import (
    ACCOUNT_KIND_USER,
    DATABASE_FILE_NAME,
    LocalStateBusyError,
    LocalStateError,
    LocalStateStore,
    configDir,
)
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.printable import printable

__all__ = [
    "ActiveAccount",
    "StoredAccount",
    "StoredSession",
    "configDir",
    "databasePath",
    "listSessions",
    "notSignedInError",
    "readSession",
    "readActiveAccount",
    "requireUsableSession",
    "writeSession",
    "writeWorkloadAccount",
]

#: Test seam: how long opening the store and each of its transactions wait for
#: another process's lock, in milliseconds. `None` is the store's own default.
_busyTimeoutMs: int | None = None


@dataclass(frozen=True)
class StoredSession:
    authUrl: str
    cookieName: str
    sessionCookie: str
    expiresAtUnix: int
    displayEmail: str

    def __repr__(self) -> str:
        return (
            f"StoredSession(authUrl={self.authUrl!r}, cookieName={self.cookieName!r}, "
            f"expiresAtUnix={self.expiresAtUnix!r}, displayEmail={self.displayEmail!r})"
        )


@dataclass(frozen=True)
class StoredAccount:
    """One stored sign-in, as `lumectl auth list` shows it.

    Carries no cookie: nothing built from a `StoredAccount` can print the
    session credential.
    """

    devDomain: str
    accountId: str
    displayEmail: str
    authUrl: str
    expiresAtUnix: int
    isActive: bool
    kind: str = ACCOUNT_KIND_USER


@dataclass(frozen=True)
class ActiveAccount:
    """A dev domain's active account, of either kind.

    `session` is the user's stored session, `None` for a workload;
    `credentialConfig` the workload's configuration, `None` for a user. The
    `repr` carries neither.
    """

    accountId: str
    kind: str
    displayEmail: str
    session: StoredSession | None
    credentialConfig: dict | None

    @property
    def isUser(self) -> bool:
        return self.kind == ACCOUNT_KIND_USER

    def __repr__(self) -> str:
        return (
            f"ActiveAccount(accountId={self.accountId!r}, kind={self.kind!r}, "
            f"displayEmail={self.displayEmail!r})"
        )


def databasePath(environ: Mapping[str, str]) -> Path:
    """The local state database the session is stored in."""
    return configDir(environ) / DATABASE_FILE_NAME


def _openStore(environ: Mapping[str, str]) -> LocalStateStore:
    if _busyTimeoutMs is None:
        return LocalStateStore.open(configDir(environ))
    return LocalStateStore.open(configDir(environ), busyTimeoutMs=_busyTimeoutMs)


def _storeError(exc: LocalStateError, *, action: str) -> LumeCliError:
    # `str(exc)` names the database; it never carries a cookie.
    errorType = ErrorType.dependency if isinstance(exc, LocalStateBusyError) else ErrorType.config
    return makeError(errorType, f"Could not {action}: {exc}.")


def _devDomainOrCurrent(devDomain: str | None, environ: Mapping[str, str]) -> str:
    # `None`: the caller has no `--dev-domain` to pass, so the environment
    # (`$LUMESOF_DEV_DOMAIN`, else the default) decides.
    return devDomain if devDomain is not None else resolveDevDomain(None, environ)


def writeSession(
    session: StoredSession,
    *,
    accountId: str,
    environ: Mapping[str, str],
    devDomain: str | None = None,
    nowUnix: float | None = None,
) -> Path:
    """Record `session` as account `accountId`, the active one for `devDomain`.

    `devDomain` defaults to the environment's current one. Returns the
    database it was written to.

    Raises `LumeCliError`: config (`11`) when the session cannot be saved --
    the config directory cannot be created or written, its path is not a
    directory, or the database is unusable -- and dependency (`12`) when
    another process holds the database locked.
    """
    domain = _devDomainOrCurrent(devDomain, environ)
    now = time.time() if nowUnix is None else nowUnix
    try:
        with _openStore(environ) as store:
            store.upsertActiveAccount(
                accountId=accountId,
                devDomain=domain,
                authUrl=session.authUrl,
                displayEmail=session.displayEmail,
                cookieName=session.cookieName,
                sessionCookie=session.sessionCookie,
                expiresAtUnix=int(session.expiresAtUnix),
                now=int(now),
            )
            return store.path
    except LocalStateError as exc:
        raise _storeError(exc, action="save the session") from exc


def writeWorkloadAccount(
    *,
    accountId: str,
    displayEmail: str,
    kind: str,
    credentialConfig: Mapping[str, object],
    environ: Mapping[str, str],
    devDomain: str | None = None,
    nowUnix: float | None = None,
) -> Path:
    """Record a workload sign-in as account `accountId`, the active one for `devDomain`.

    `kind` is `workload_federated` or `workload_key`; `credentialConfig` is
    what the account signs in with again (never a token). The session columns
    stay empty. Returns the database written to; raises as `writeSession`.
    """
    domain = _devDomainOrCurrent(devDomain, environ)
    now = time.time() if nowUnix is None else nowUnix
    try:
        with _openStore(environ) as store:
            store.upsertActiveAccount(
                accountId=accountId,
                devDomain=domain,
                authUrl="",
                displayEmail=displayEmail,
                cookieName="",
                sessionCookie="",
                expiresAtUnix=0,
                now=int(now),
                kind=kind,
                credentialConfig=credentialConfig,
            )
            return store.path
    except LocalStateError as exc:
        raise _storeError(exc, action="save the account") from exc


def readActiveAccount(
    *,
    environ: Mapping[str, str],
    devDomain: str | None = None,
) -> ActiveAccount | None:
    """`devDomain`'s active account of either kind, or `None` when there is none.

    Reads as `readSession` does: a missing database is no account and nothing
    is created. Raises `LumeCliError` (`11`, `12`) as `writeSession` does.
    """
    domain = _devDomainOrCurrent(devDomain, environ)
    if not databasePath(environ).exists():
        return None
    try:
        with _openStore(environ) as store:
            row = store.readActiveAccount(domain)
    except LocalStateError as exc:
        raise _storeError(exc, action="read the stored session") from exc
    if row is None:
        return None
    session = None
    if row.kind == ACCOUNT_KIND_USER:
        session = StoredSession(
            authUrl=row.authUrl,
            cookieName=row.cookieName,
            sessionCookie=row.sessionCookie,
            expiresAtUnix=row.expiresAtUnix,
            displayEmail=row.displayEmail,
        )
    return ActiveAccount(
        accountId=row.accountId,
        kind=row.kind,
        displayEmail=row.displayEmail,
        session=session,
        credentialConfig=row.credentialConfig,
    )


def readSession(
    *,
    environ: Mapping[str, str],
    devDomain: str | None = None,
) -> StoredSession | None:
    """The active account's session for `devDomain`, or `None` when there is none.

    `None` too when the active account is a workload's, which has no session.
    `devDomain` defaults to the environment's current one. A missing database
    is no session, and reading creates nothing: only signing in writes the
    store.

    Raises `LumeCliError`, config (`11`) or dependency (`12`), as
    `writeSession` does, when the database cannot be read.
    """
    account = readActiveAccount(environ=environ, devDomain=devDomain)
    return None if account is None else account.session


def listSessions(*, environ: Mapping[str, str]) -> list[StoredAccount]:
    """Every stored account across all dev domains, by dev domain with each
    one's active account first.

    A missing database is no accounts, and listing creates nothing: only
    signing in writes the store.

    Raises `LumeCliError`, config (`11`) or dependency (`12`), as
    `writeSession` does, when the database cannot be read.
    """
    if not databasePath(environ).exists():
        return []
    try:
        with _openStore(environ) as store:
            rows = store.listAccounts()
    except LocalStateError as exc:
        raise _storeError(exc, action="read the stored sessions") from exc
    return [
        StoredAccount(
            devDomain=row.devDomain,
            accountId=row.accountId,
            displayEmail=row.displayEmail,
            authUrl=row.authUrl,
            expiresAtUnix=row.expiresAtUnix,
            isActive=row.isActive,
            kind=row.kind,
        )
        for row in rows
    ]


def notSignedInError(*, environ: Mapping[str, str], devDomain: str) -> LumeCliError:
    """The precondition error (`15`) for no active account under `devDomain`."""
    return makeError(
        ErrorType.precondition,
        f"Not signed in to {devDomain}: no session is stored at {databasePath(environ)}. "
        "Run `lumectl auth login --email <you>` first.",
        details={"dev_domain": devDomain},
    )


def requireUsableSession(
    *,
    authUrl: str,
    nowUnix: float,
    environ: Mapping[str, str],
    devDomain: str | None = None,
) -> StoredSession:
    """`devDomain`'s active session for `authUrl`, unexpired, or a `LumeCliError`."""
    domain = _devDomainOrCurrent(devDomain, environ)
    account = readActiveAccount(environ=environ, devDomain=domain)
    if account is None:
        raise notSignedInError(environ=environ, devDomain=domain)
    if account.session is None:
        raise makeError(
            ErrorType.precondition,
            f"The active account for {domain}, {printable(account.displayEmail)}, is a workload "
            f"({account.kind}): it has no session to print. Sign in as a user with "
            "`lumectl auth login --email <you>` first.",
            details={"dev_domain": domain, "kind": account.kind},
        )
    session = account.session
    if session.authUrl != authUrl:
        raise makeError(
            ErrorType.precondition,
            f"The stored session is for {session.authUrl}, not {authUrl}. "
            f"Run `lumectl auth login --auth-url {authUrl} --email <you>`.",
        )
    if session.expiresAtUnix <= nowUnix:
        raise makeError(
            ErrorType.precondition,
            f"The stored session for {session.displayEmail} has expired. "
            "Run `lumectl auth login` again.",
        )
    return session
