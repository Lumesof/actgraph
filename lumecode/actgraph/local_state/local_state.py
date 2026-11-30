"""The one SQLite database `lumectl` keeps its local state in.

`lumectl.db` in the config directory holds the accounts signed in on this
machine (at most one active per dev domain; a user or a workload, its `kind`),
the direct-provider clusters this machine
created, each `fake` cluster's fixed capability token on its cluster's row,
and the cluster shapes those clusters were deployed with (the lumectl design's
*Local state*). Standard library only and importing nothing from `lumectl` or
the runtime, so `lumectl`, the cluster deploy path and Flow Server's
capability token source can all depend on it without a cycle.

Every method is one transaction and every write is `BEGIN IMMEDIATE`, so a
second `lumectl` waits for the first (up to the busy timeout) instead of
reading half a change. The file is created `0600` before SQLite opens it, and
SQLite is opened in `mode=rw` so it never creates the file itself; the file is
never chmod-ed afterwards: its mode is the only protection the session cookie
and the fixed tokens have. Nothing here logs a cookie or a token, and no row's
`repr` contains one.
"""

from __future__ import annotations

import contextlib
import errno
import json
import logging
import os
import sqlite3
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

__all__ = [
    "ACCOUNT_KINDS",
    "ACCOUNT_KIND_USER",
    "ACCOUNT_KIND_WORKLOAD_FEDERATED",
    "ACCOUNT_KIND_WORKLOAD_KEY",
    "CONFIG_DIR_ENV_VAR",
    "DATABASE_FILE_NAME",
    "DEFAULT_CONFIG_DIR",
    "PROVIDERS",
    "SCHEMA_VERSION",
    "AccountListing",
    "AccountRow",
    "ClusterNameConflictError",
    "ClusterRow",
    "LocalStateBusyError",
    "LocalStateError",
    "LocalStateStore",
    "ShapeRow",
    "UnknownSchemaVersionError",
    "canonicalClusterUuid",
    "configDir",
]

logger = logging.getLogger(__name__)

#: Overrides where the local state lives. Set by tests, and by a developer who
#: keeps several environments' state apart.
CONFIG_DIR_ENV_VAR = "LUMESOF_CONFIG_DIR"

#: The XDG-shaped default. `~/.config/lumesof`, not a dot-directory of its own,
#: because nothing here is worth a top-level entry in a home directory.
DEFAULT_CONFIG_DIR = Path("~/.config/lumesof")

DATABASE_FILE_NAME = "lumectl.db"

#: The direct providers a `tab_clusters` row may name. `lumesof` clusters are
#: never recorded: Cluster Manager is their authority.
PROVIDERS = ("local", "gke", "kubeconfig")

_DEFAULT_BUSY_TIMEOUT_MS = 30000

#: What a `tab_accounts` row signed in as: a user's browser session, or a
#: workload through an external-account configuration or a workload identity
#: key (the lumectl design's *Auth*, "Workload accounts").
ACCOUNT_KIND_USER = "user"
ACCOUNT_KIND_WORKLOAD_FEDERATED = "workload_federated"
ACCOUNT_KIND_WORKLOAD_KEY = "workload_key"
ACCOUNT_KINDS = (ACCOUNT_KIND_USER, ACCOUNT_KIND_WORKLOAD_FEDERATED, ACCOUNT_KIND_WORKLOAD_KEY)

#: Ordered schema steps: `_SCHEMA_STEPS[n]` takes a database from
#: `user_version == n` to `n + 1`. Steps are append-only; a released step is
#: never edited.
_SCHEMA_STEPS: tuple[tuple[str, ...], ...] = (
    # Version 1: the initial schema.
    (
        """
        CREATE TABLE tab_accounts (
            account_id TEXT PRIMARY KEY NOT NULL,
            dev_domain TEXT NOT NULL,
            auth_url TEXT NOT NULL,
            display_email TEXT NOT NULL,
            cookie_name TEXT NOT NULL,
            session_cookie TEXT NOT NULL,
            expires_at_unix INTEGER NOT NULL,
            is_active INTEGER NOT NULL CHECK (is_active IN (0, 1)),
            created_at INTEGER NOT NULL
        )
        """,
        """
        CREATE UNIQUE INDEX idx_accounts_one_active_per_dev_domain
            ON tab_accounts(dev_domain) WHERE is_active = 1
        """,
        """
        CREATE TABLE tab_cluster_shapes (
            shape_hash TEXT PRIMARY KEY NOT NULL,
            name TEXT NOT NULL,
            canonical_document TEXT NOT NULL,
            created_at INTEGER NOT NULL
        )
        """,
        """
        CREATE TABLE tab_clusters (
            cluster_uuid TEXT PRIMARY KEY NOT NULL,
            cluster_name TEXT NOT NULL,
            provider TEXT NOT NULL
                CHECK (provider IN ('local', 'gke', 'kubeconfig')),
            kube_context TEXT,
            namespace TEXT,
            cluster_api_url TEXT,
            service_identity_authority TEXT,
            provision_inputs TEXT NOT NULL,
            deploy_inputs TEXT NOT NULL,
            fixed_capability_token TEXT,
            shape_name TEXT,
            shape_hash TEXT REFERENCES tab_cluster_shapes(shape_hash),
            created_at INTEGER NOT NULL,
            deployed_at INTEGER,
            UNIQUE (cluster_name, provider)
        )
        """,
    ),
    # Version 2: workload accounts. Every existing row was a user's sign-in.
    # A workload row keeps the session columns empty (`''`, `0`): it has no
    # session, and its credential is `credential_config` -- an external-account
    # configuration, or the path of a workload identity key file -- never a
    # token.
    (
        """
        ALTER TABLE tab_accounts ADD COLUMN kind TEXT NOT NULL DEFAULT 'user'
            CHECK (kind IN ('user', 'workload_federated', 'workload_key'))
        """,
        """
        ALTER TABLE tab_accounts ADD COLUMN credential_config TEXT
        """,
    ),
)

SCHEMA_VERSION = len(_SCHEMA_STEPS)


def configDir(environ: Mapping[str, str] | None = None) -> Path:
    """`$LUMESOF_CONFIG_DIR` when set and non-blank, else `~/.config/lumesof`."""
    source = os.environ if environ is None else environ
    root = (source.get(CONFIG_DIR_ENV_VAR, "") or "").strip()
    return Path(root) if root else DEFAULT_CONFIG_DIR.expanduser()


def canonicalClusterUuid(text: str) -> str:
    """The one spelling of a cluster UUID this machine keys state by.

    A UUID has several spellings naming the same cluster -- hyphenated or not,
    upper or lower case, braced -- so every row is keyed by
    `str(uuid.UUID(...))`, whichever spelling the caller was handed.

    Raises:
        ValueError: when the text is not a UUID at all, naming the input.
    """
    stripped = str(text).strip()
    try:
        return str(uuid.UUID(stripped))
    except (ValueError, AttributeError, TypeError) as exc:
        raise ValueError(
            f"cluster UUID {text!r} is not a UUID, so there is no cluster "
            f"state for it."
        ) from exc


def _maybeCanonicalClusterUuid(text: str) -> str | None:
    try:
        return canonicalClusterUuid(text)
    except ValueError:
        return None


def _canonicalInputs(inputs: Mapping[str, Any], *, what: str) -> str:
    """`inputs` as canonical JSON object text.

    Raises:
        ValueError: `inputs` is not a mapping or is not JSON-serialisable.
    """
    if not isinstance(inputs, Mapping):
        raise ValueError(f"{what} must be a JSON object, not {type(inputs).__name__}")
    try:
        return json.dumps(
            dict(inputs), sort_keys=True, separators=(",", ":"), allow_nan=False
        )
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{what} is not a JSON object: {exc}") from exc


class LocalStateError(Exception):
    """The local state database could not be opened, read or written."""

    def __init__(self, message: str, *, path: Path) -> None:
        super().__init__(f"{message} (local state file {path})")
        self.path = path


class UnknownSchemaVersionError(LocalStateError):
    """The database is at a schema version newer than this `lumectl` knows."""

    def __init__(self, *, found: int, known: int, path: Path) -> None:
        super().__init__(
            f"local state schema version {found} is newer than the version "
            f"{known} this lumectl knows; upgrade lumectl",
            path=path,
        )
        self.found = found
        self.known = known


class LocalStateBusyError(LocalStateError):
    """Another process held the database's write lock past the busy timeout."""


class ClusterNameConflictError(LocalStateError):
    """A (cluster name, provider) is already recorded for a different UUID."""

    def __init__(
        self,
        *,
        name: str,
        provider: str,
        existingClusterUuid: str,
        requestedClusterUuid: str,
        path: Path,
    ) -> None:
        super().__init__(
            f"cluster name {name!r} on provider {provider!r} is already recorded "
            f"for cluster {existingClusterUuid}, not {requestedClusterUuid}",
            path=path,
        )
        self.name = name
        self.provider = provider
        self.existingClusterUuid = existingClusterUuid
        self.requestedClusterUuid = requestedClusterUuid


@dataclass(frozen=True)
class AccountRow:
    """One signed-in account. Its `repr` leaves out the session cookie and the
    credential configuration (a `url` source's headers can carry a secret).

    `kind` is one of `ACCOUNT_KINDS`; `credentialConfig` is the JSON object a
    workload account signs in with, `None` for a user.
    """

    accountId: str
    devDomain: str
    authUrl: str
    displayEmail: str
    cookieName: str
    sessionCookie: str
    expiresAtUnix: int
    isActive: bool
    createdAt: int
    kind: str = ACCOUNT_KIND_USER
    credentialConfig: dict[str, Any] | None = None

    def __repr__(self) -> str:
        return (
            f"AccountRow(accountId={self.accountId!r}, devDomain={self.devDomain!r}, "
            f"authUrl={self.authUrl!r}, "
            f"displayEmail={self.displayEmail!r}, cookieName={self.cookieName!r}, "
            f"expiresAtUnix={self.expiresAtUnix!r}, isActive={self.isActive!r}, "
            f"createdAt={self.createdAt!r}, kind={self.kind!r})"
        )


@dataclass(frozen=True)
class AccountListing:
    """One signed-in account as `listAccounts` reads it: no cookie, which the
    listing's query never selects."""

    accountId: str
    devDomain: str
    authUrl: str
    displayEmail: str
    expiresAtUnix: int
    isActive: bool
    createdAt: int
    kind: str = ACCOUNT_KIND_USER


@dataclass(frozen=True)
class ClusterRow:
    """One recorded direct-provider cluster.

    Carries no token: a `fake` cluster's fixed capability token is read with
    `readFixedCapabilityToken`, so no `ClusterRow` -- and no `repr` or
    `clusters list` output built from one -- can contain it.
    """

    clusterUuid: str
    clusterName: str
    provider: str
    kubeContext: str | None
    namespace: str | None
    clusterApiUrl: str | None
    serviceIdentityAuthority: str | None
    provisionInputs: dict[str, Any]
    deployInputs: dict[str, Any]
    shapeName: str | None
    shapeHash: str | None
    createdAt: int
    deployedAt: int | None


@dataclass(frozen=True)
class ShapeRow:
    shapeHash: str
    name: str
    canonicalDocument: str
    createdAt: int


_ACCOUNT_COLUMNS = (
    "account_id, dev_domain, auth_url, display_email, cookie_name, session_cookie, "
    "expires_at_unix, is_active, created_at, kind, credential_config"
)

# `listAccounts`' columns: no `session_cookie` (nor its name), so listing the
# accounts never reads a cookie.
_ACCOUNT_LISTING_COLUMNS = (
    "account_id, dev_domain, auth_url, display_email, expires_at_unix, is_active, created_at, kind"
)

_CLUSTER_COLUMNS = (
    "cluster_uuid, cluster_name, provider, kube_context, namespace, cluster_api_url, "
    "service_identity_authority, provision_inputs, deploy_inputs, shape_name, "
    "shape_hash, created_at, deployed_at"
)


def _accountFromRow(row: tuple) -> AccountRow:
    return AccountRow(
        accountId=row[0],
        devDomain=row[1],
        authUrl=row[2],
        displayEmail=row[3],
        cookieName=row[4],
        sessionCookie=row[5],
        expiresAtUnix=row[6],
        isActive=bool(row[7]),
        createdAt=row[8],
        kind=row[9],
        credentialConfig=None if row[10] is None else json.loads(row[10]),
    )


def _isBusy(exc: sqlite3.Error) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    message = str(exc).lower()
    return "database is locked" in message or "busy" in message


class LocalStateStore:
    """An open connection to `lumectl.db`; use as a context manager.

    Construct with `LocalStateStore.open(...)`, which creates the directory and
    the file when absent and brings the schema up to `SCHEMA_VERSION`.

    Every method that takes a cluster UUID accepts any spelling
    `canonicalClusterUuid` does and raises `ValueError` (not a
    `LocalStateError`) for text that is not a UUID.
    """

    def __init__(self, *, path: Path, connection: sqlite3.Connection) -> None:
        self._path = path
        self._connection = connection

    @property
    def path(self) -> Path:
        return self._path

    @classmethod
    def open(
        cls,
        directory: Path | None = None,
        *,
        busyTimeoutMs: int = _DEFAULT_BUSY_TIMEOUT_MS,
    ) -> LocalStateStore:
        """Open (creating if absent) the database in `directory`.

        `directory` defaults to `configDir()`. It is created `0700` when
        missing; a path that exists and is not a directory is refused. The file
        is created `0600` before SQLite sees it, and SQLite opens it `mode=rw`,
        so a file that vanished or a dangling symlink is refused rather than
        created by SQLite with the umask's mode; an existing file's mode is
        left as it is.

        Raises:
            UnknownSchemaVersionError: the file is newer than this package.
            LocalStateBusyError: a schema step could not take the write lock.
            LocalStateError: anything else that stops the store opening.
        """
        base = Path(directory) if directory is not None else configDir()
        path = base / DATABASE_FILE_NAME
        cls._ensureDirectory(base, path=path)
        cls._ensureFile(path)
        try:
            connection = sqlite3.connect(
                f"{path.absolute().as_uri()}?mode=rw",
                uri=True,
                timeout=busyTimeoutMs / 1000.0,
                isolation_level=None,
            )
        except sqlite3.Error as exc:
            raise LocalStateError(f"cannot open the database: {exc}", path=path) from exc
        store = cls(path=path, connection=connection)
        try:
            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute(f"PRAGMA busy_timeout={int(busyTimeoutMs)}")
            store._applySchemaSteps()
        except BaseException as exc:
            connection.close()
            if isinstance(exc, sqlite3.Error):
                raise store._mapError(exc) from exc
            raise
        return store

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> LocalStateStore:
        return self

    def __exit__(self, *excInfo: object) -> None:
        self.close()

    # -- tab_accounts -------------------------------------------------------

    def upsertActiveAccount(
        self,
        *,
        accountId: str,
        devDomain: str,
        authUrl: str,
        displayEmail: str,
        cookieName: str,
        sessionCookie: str,
        expiresAtUnix: int,
        now: int,
        kind: str = ACCOUNT_KIND_USER,
        credentialConfig: Mapping[str, Any] | None = None,
    ) -> AccountRow:
        """Record a sign-in under `devDomain` and make the account the only
        active one for that dev domain.

        One transaction: every other active account of the same dev domain is
        deactivated (other dev domains' accounts are untouched), then the
        account's row is inserted (with `created_at = now`) or updated
        (keeping `created_at`) and marked active.

        `kind` is one of `ACCOUNT_KINDS`. A workload account (`kind` not
        `user`) carries `credentialConfig`, a JSON object, and passes empty
        session values; a user account carries none.

        Raises:
            ValueError: an unknown `kind`, a workload without a
                `credentialConfig`, a user with one, or a configuration that is
                not a JSON object.
        """
        if kind not in ACCOUNT_KINDS:
            raise ValueError(f"account kind {kind!r} is not one of {list(ACCOUNT_KINDS)}")
        if (kind == ACCOUNT_KIND_USER) != (credentialConfig is None):
            raise ValueError(
                f"a {kind} account must {'not ' if kind == ACCOUNT_KIND_USER else ''}"
                "carry a credential configuration"
            )
        configText = (
            None
            if credentialConfig is None
            else _canonicalInputs(credentialConfig, what="credential_config")
        )
        with self._transaction(write=True) as connection:
            connection.execute(
                "UPDATE tab_accounts SET is_active = 0 "
                "WHERE is_active = 1 AND dev_domain = ? AND account_id != ?",
                (devDomain, accountId),
            )
            connection.execute(
                "INSERT INTO tab_accounts (account_id, dev_domain, auth_url, "
                "display_email, cookie_name, session_cookie, expires_at_unix, "
                "is_active, created_at, kind, credential_config) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?) "
                "ON CONFLICT(account_id) DO UPDATE SET dev_domain = excluded.dev_domain, "
                "auth_url = excluded.auth_url, "
                "display_email = excluded.display_email, "
                "cookie_name = excluded.cookie_name, "
                "session_cookie = excluded.session_cookie, "
                "expires_at_unix = excluded.expires_at_unix, is_active = 1, "
                "kind = excluded.kind, credential_config = excluded.credential_config",
                (
                    accountId,
                    devDomain,
                    authUrl,
                    displayEmail,
                    cookieName,
                    sessionCookie,
                    int(expiresAtUnix),
                    int(now),
                    kind,
                    configText,
                ),
            )
            row = connection.execute(
                f"SELECT {_ACCOUNT_COLUMNS} FROM tab_accounts WHERE account_id = ?",
                (accountId,),
            ).fetchone()
        return _accountFromRow(row)

    def readActiveAccount(self, devDomain: str) -> AccountRow | None:
        """`devDomain`'s active account, whether or not its credential has
        expired."""
        with self._transaction(write=False) as connection:
            row = connection.execute(
                f"SELECT {_ACCOUNT_COLUMNS} FROM tab_accounts "
                "WHERE is_active = 1 AND dev_domain = ?",
                (devDomain,),
            ).fetchone()
        return None if row is None else _accountFromRow(row)

    def listAccounts(self) -> list[AccountListing]:
        """Every stored account across all dev domains, whether or not its
        credential has expired: by dev domain, the active account first, then
        by email and account id. No cookie is read."""
        with self._transaction(write=False) as connection:
            rows = connection.execute(
                f"SELECT {_ACCOUNT_LISTING_COLUMNS} FROM tab_accounts "
                "ORDER BY dev_domain, is_active DESC, display_email, account_id"
            ).fetchall()
        return [
            AccountListing(
                accountId=row[0],
                devDomain=row[1],
                authUrl=row[2],
                displayEmail=row[3],
                expiresAtUnix=row[4],
                isActive=bool(row[5]),
                createdAt=row[6],
                kind=row[7],
            )
            for row in rows
        ]

    def deleteAccount(self, accountId: str) -> bool:
        """Remove the account's row. Returns False when there was none."""
        with self._transaction(write=True) as connection:
            deleted = connection.execute(
                "DELETE FROM tab_accounts WHERE account_id = ?", (accountId,)
            ).rowcount
        return deleted > 0

    # -- tab_clusters -------------------------------------------------------

    def upsertClusterForDeploy(
        self,
        *,
        clusterUuid: str,
        clusterName: str,
        provider: str,
        kubeContext: str | None,
        namespace: str | None,
        clusterApiUrl: str | None,
        serviceIdentityAuthority: str | None,
        provisionInputs: Mapping[str, Any],
        deployInputs: Mapping[str, Any],
        now: int,
        shape: ShapeRow | None = None,
    ) -> ClusterRow:
        """Record a cluster at the start of a deploy.

        A first deploy inserts the row with `deployed_at` null; a later one
        updates the deploy-time fields and the inputs and keeps `created_at`,
        `deployed_at`, the fixed token and, unless `shape` is given, the shape
        columns.

        With `shape`, the same transaction also inserts the shape into
        `tab_cluster_shapes` unless its hash is recorded (never updating one)
        and sets the row's `shape_name` and `shape_hash` to it, so the row
        and its shape are written together or not at all: a failure leaves
        no record with a null hash behind (CLUSTER_SHAPES_DESIGN.md
        section 4.5).

        `provisionInputs` and `deployInputs` are the provider's provisioning
        inputs and the deploy inputs `create` used, stored as canonical JSON
        objects; the store does not inspect their keys. Callers never pass a
        credential in them: access tokens and token files are given on each
        call, not recorded.

        Raises:
            ValueError: `clusterUuid` is not a UUID, or an inputs value is not
                a JSON-serialisable mapping.
            ClusterNameConflictError: (`clusterName`, `provider`) is recorded
                for another UUID.
            LocalStateError: `provider` is not one of `PROVIDERS` (the
                column's check), or the write failed (the shape's among
                them; nothing is then written).
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        provisionText = _canonicalInputs(provisionInputs, what="provision inputs")
        deployText = _canonicalInputs(deployInputs, what="deploy inputs")
        with self._transaction(write=True) as connection:
            row = self._upsertClusterRow(
                connection,
                canonicalUuid=canonicalUuid,
                clusterName=clusterName,
                provider=provider,
                kubeContext=kubeContext,
                namespace=namespace,
                clusterApiUrl=clusterApiUrl,
                serviceIdentityAuthority=serviceIdentityAuthority,
                provisionText=provisionText,
                deployText=deployText,
                now=now,
            )
            if shape is None:
                return row
            self._insertShapeIfAbsent(connection, shape)
            self._setClusterShape(
                connection,
                canonicalUuid=canonicalUuid,
                shapeName=shape.name,
                shapeHash=shape.shapeHash,
            )
            return self._selectClusterByUuid(connection, canonicalUuid)

    def updateDeployInputs(self, clusterUuid: str, deployInputs: Mapping[str, Any]) -> None:
        """Replace a recorded cluster's deploy inputs (a redeploy's overrides).

        Stored as a canonical JSON object; the store does not inspect its keys,
        and callers never pass a credential in it.

        Raises:
            ValueError: `clusterUuid` is not a UUID, or `deployInputs` is not a
                JSON-serialisable mapping.
            LocalStateError: no cluster has that UUID.
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        deployText = _canonicalInputs(deployInputs, what="deploy inputs")
        with self._transaction(write=True) as connection:
            updated = connection.execute(
                "UPDATE tab_clusters SET deploy_inputs = ? WHERE cluster_uuid = ?",
                (deployText, canonicalUuid),
            ).rowcount
            if updated == 0:
                raise LocalStateError(
                    f"no cluster {canonicalUuid} is recorded", path=self._path
                )

    def markClusterDeployed(
        self,
        clusterUuid: str,
        now: int,
        *,
        deployInputs: Mapping[str, Any] | None = None,
    ) -> None:
        """Set `deployed_at` after a deploy succeeds, and with `deployInputs`
        the deploy inputs it ran with, in one transaction.

        Raises:
            ValueError: `clusterUuid` is not a UUID, or `deployInputs` is not
                a JSON-serialisable mapping.
            LocalStateError: no cluster has that UUID.
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        deployText = (
            None if deployInputs is None else _canonicalInputs(deployInputs, what="deploy inputs")
        )
        with self._transaction(write=True) as connection:
            if deployText is None:
                updated = connection.execute(
                    "UPDATE tab_clusters SET deployed_at = ? WHERE cluster_uuid = ?",
                    (int(now), canonicalUuid),
                ).rowcount
            else:
                updated = connection.execute(
                    "UPDATE tab_clusters SET deployed_at = ?, deploy_inputs = ? "
                    "WHERE cluster_uuid = ?",
                    (int(now), deployText, canonicalUuid),
                ).rowcount
            if updated == 0:
                raise LocalStateError(
                    f"no cluster {canonicalUuid} is recorded", path=self._path
                )

    def getClusterByUuid(self, clusterUuid: str) -> ClusterRow | None:
        """The cluster recorded under `clusterUuid`, or None.

        Raises:
            ValueError: `clusterUuid` is not a UUID.
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        with self._transaction(write=False) as connection:
            row = connection.execute(
                f"SELECT {_CLUSTER_COLUMNS} FROM tab_clusters WHERE cluster_uuid = ?",
                (canonicalUuid,),
            ).fetchone()
            return None if row is None else self._clusterFromRow(row)

    def findClusters(
        self, *, nameOrUuid: str, provider: str | None = None
    ) -> list[ClusterRow]:
        """Every record whose name is `nameOrUuid` or, when the text parses as
        a UUID, whose UUID is its canonical form; narrowed to `provider` when
        given. Ordered by name, then provider.

        Names are unique only per provider, so more than one row can match;
        the caller decides what an ambiguous or empty match means.
        """
        canonicalUuid = _maybeCanonicalClusterUuid(nameOrUuid)
        query = (
            f"SELECT {_CLUSTER_COLUMNS} FROM tab_clusters "
            "WHERE (cluster_name = ? OR cluster_uuid = ?)"
        )
        params: list[object] = [nameOrUuid, canonicalUuid]
        if provider is not None:
            query += " AND provider = ?"
            params.append(provider)
        query += " ORDER BY cluster_name, provider"
        with self._transaction(write=False) as connection:
            rows = connection.execute(query, params).fetchall()
            return [self._clusterFromRow(row) for row in rows]

    def listClusters(self) -> list[ClusterRow]:
        """Every recorded cluster, ordered by name, then provider."""
        with self._transaction(write=False) as connection:
            rows = connection.execute(
                f"SELECT {_CLUSTER_COLUMNS} FROM tab_clusters "
                "ORDER BY cluster_name, provider"
            ).fetchall()
            return [self._clusterFromRow(row) for row in rows]

    def deleteCluster(self, clusterUuid: str) -> bool:
        """Remove the cluster's record, its fixed token with it.

        Returns False when no cluster has that UUID, which is not an error.

        Raises:
            ValueError: `clusterUuid` is not a UUID.
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        with self._transaction(write=True) as connection:
            deleted = connection.execute(
                "DELETE FROM tab_clusters WHERE cluster_uuid = ?", (canonicalUuid,)
            ).rowcount
        return deleted > 0

    def writeFixedCapabilityToken(self, clusterUuid: str, token: str) -> None:
        """Store (or replace) a `fake` cluster's fixed capability token on its row.

        The row must already exist: the deploy path upserts it at the start.

        Raises:
            ValueError: `clusterUuid` is not a UUID.
            LocalStateError: no cluster has that UUID.
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        with self._transaction(write=True) as connection:
            updated = connection.execute(
                "UPDATE tab_clusters SET fixed_capability_token = ? "
                "WHERE cluster_uuid = ?",
                (token, canonicalUuid),
            ).rowcount
            if updated == 0:
                raise LocalStateError(
                    f"no cluster {canonicalUuid} is recorded", path=self._path
                )

    def readFixedCapabilityToken(self, clusterUuid: str) -> str | None:
        """The cluster's fixed token; None when unwritten or no such cluster.

        Raises:
            ValueError: `clusterUuid` is not a UUID.
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        with self._transaction(write=False) as connection:
            row = connection.execute(
                "SELECT fixed_capability_token FROM tab_clusters WHERE cluster_uuid = ?",
                (canonicalUuid,),
            ).fetchone()
        return None if row is None else row[0]

    # -- tab_cluster_shapes ---------------------------------------------------

    def insertShapeIfAbsent(self, shape: ShapeRow) -> bool:
        """Insert the shape unless its hash is recorded; never updates one.

        Returns True when this call inserted the row.
        """
        with self._transaction(write=True) as connection:
            return self._insertShapeIfAbsent(connection, shape)

    def getShape(self, shapeHash: str) -> ShapeRow | None:
        with self._transaction(write=False) as connection:
            row = connection.execute(
                "SELECT shape_hash, name, canonical_document, created_at "
                "FROM tab_cluster_shapes WHERE shape_hash = ?",
                (shapeHash,),
            ).fetchone()
        if row is None:
            return None
        return ShapeRow(
            shapeHash=row[0], name=row[1], canonicalDocument=row[2], createdAt=row[3]
        )

    def setClusterShape(self, clusterUuid: str, shapeName: str, shapeHash: str) -> None:
        """Record the shape a cluster was deployed with.

        The shape row must already exist; an unknown hash is refused by its
        foreign key.

        Raises:
            ValueError: `clusterUuid` is not a UUID.
            LocalStateError: no cluster has that UUID, or the hash is unknown.
        """
        canonicalUuid = canonicalClusterUuid(clusterUuid)
        with self._transaction(write=True) as connection:
            self._setClusterShape(
                connection,
                canonicalUuid=canonicalUuid,
                shapeName=shapeName,
                shapeHash=shapeHash,
            )

    def _insertShapeIfAbsent(self, connection: sqlite3.Connection, shape: ShapeRow) -> bool:
        """`insertShapeIfAbsent`'s write, inside the caller's transaction."""
        inserted = connection.execute(
            "INSERT INTO tab_cluster_shapes (shape_hash, name, canonical_document, "
            "created_at) VALUES (?, ?, ?, ?) ON CONFLICT(shape_hash) DO NOTHING",
            (shape.shapeHash, shape.name, shape.canonicalDocument, int(shape.createdAt)),
        ).rowcount
        return inserted > 0

    def _setClusterShape(
        self,
        connection: sqlite3.Connection,
        *,
        canonicalUuid: str,
        shapeName: str,
        shapeHash: str,
    ) -> None:
        """`setClusterShape`'s write, inside the caller's transaction."""
        updated = connection.execute(
            "UPDATE tab_clusters SET shape_name = ?, shape_hash = ? "
            "WHERE cluster_uuid = ?",
            (shapeName, shapeHash, canonicalUuid),
        ).rowcount
        if updated == 0:
            raise LocalStateError(
                f"no cluster {canonicalUuid} is recorded", path=self._path
            )

    # -- internals ------------------------------------------------------------

    @staticmethod
    def _ensureDirectory(directory: Path, *, path: Path) -> None:
        try:
            os.makedirs(directory, mode=0o700, exist_ok=True)
        except OSError as exc:
            raise LocalStateError(
                f"cannot create the config directory {directory}: {exc}", path=path
            ) from exc
        if not directory.is_dir():
            raise LocalStateError(
                f"the config directory {directory} is not a directory", path=path
            )

    @staticmethod
    def _ensureFile(path: Path) -> None:
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            return
        except OSError as exc:
            if exc.errno == errno.EEXIST:
                return
            raise LocalStateError(f"cannot create the database: {exc}", path=path) from exc
        os.close(fd)

    def _readUserVersion(self) -> int:
        return int(self._connection.execute("PRAGMA user_version").fetchone()[0])

    def _applySchemaSteps(self) -> None:
        current = self._readUserVersion()
        if current > SCHEMA_VERSION:
            raise UnknownSchemaVersionError(
                found=current, known=SCHEMA_VERSION, path=self._path
            )
        if current == SCHEMA_VERSION:
            return
        with self._transaction(write=True) as connection:
            # Re-read under the write lock: another process may have applied
            # the steps between the read above and taking the lock.
            current = self._readUserVersion()
            if current > SCHEMA_VERSION:
                raise UnknownSchemaVersionError(
                    found=current, known=SCHEMA_VERSION, path=self._path
                )
            for version in range(current, SCHEMA_VERSION):
                for statement in _SCHEMA_STEPS[version]:
                    connection.execute(statement)
            connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        if current < SCHEMA_VERSION:
            logger.info(
                f"local state {self._path}: schema version {current} -> {SCHEMA_VERSION}"
            )

    def _mapError(self, exc: sqlite3.Error) -> LocalStateError:
        if _isBusy(exc):
            return LocalStateBusyError(
                f"the database is locked by another process: {exc}", path=self._path
            )
        if isinstance(exc, sqlite3.IntegrityError):
            return LocalStateError(f"constraint violated: {exc}", path=self._path)
        return LocalStateError(f"database error: {exc}", path=self._path)

    @contextlib.contextmanager
    def _transaction(self, *, write: bool) -> Iterator[sqlite3.Connection]:
        connection = self._connection
        try:
            connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        except sqlite3.Error as exc:
            raise self._mapError(exc) from exc
        try:
            yield connection
            connection.execute("COMMIT")
        except BaseException as exc:
            if connection.in_transaction:
                with contextlib.suppress(sqlite3.Error):
                    connection.execute("ROLLBACK")
            if isinstance(exc, sqlite3.Error):
                raise self._mapError(exc) from exc
            raise

    def _parseInputs(self, text: str, *, column: str, clusterUuid: str) -> dict[str, Any]:
        try:
            value = json.loads(text)
        except ValueError as exc:
            raise LocalStateError(
                f"cluster {clusterUuid}'s {column} is not JSON: {exc}", path=self._path
            ) from exc
        if not isinstance(value, dict):
            raise LocalStateError(
                f"cluster {clusterUuid}'s {column} is not a JSON object", path=self._path
            )
        return value

    def _clusterFromRow(self, row: tuple) -> ClusterRow:
        return ClusterRow(
            clusterUuid=row[0],
            clusterName=row[1],
            provider=row[2],
            kubeContext=row[3],
            namespace=row[4],
            clusterApiUrl=row[5],
            serviceIdentityAuthority=row[6],
            provisionInputs=self._parseInputs(
                row[7], column="provision_inputs", clusterUuid=row[0]
            ),
            deployInputs=self._parseInputs(row[8], column="deploy_inputs", clusterUuid=row[0]),
            shapeName=row[9],
            shapeHash=row[10],
            createdAt=row[11],
            deployedAt=row[12],
        )

    def _upsertClusterRow(
        self,
        connection: sqlite3.Connection,
        *,
        canonicalUuid: str,
        clusterName: str,
        provider: str,
        kubeContext: str | None,
        namespace: str | None,
        clusterApiUrl: str | None,
        serviceIdentityAuthority: str | None,
        provisionText: str,
        deployText: str,
        now: int,
    ) -> ClusterRow:
        """`upsertClusterForDeploy`'s write, inside the caller's transaction."""
        holder = connection.execute(
            "SELECT cluster_uuid FROM tab_clusters "
            "WHERE cluster_name = ? AND provider = ?",
            (clusterName, provider),
        ).fetchone()
        if holder is not None and holder[0] != canonicalUuid:
            raise ClusterNameConflictError(
                name=clusterName,
                provider=provider,
                existingClusterUuid=holder[0],
                requestedClusterUuid=canonicalUuid,
                path=self._path,
            )
        values = (
            clusterName,
            provider,
            kubeContext,
            namespace,
            clusterApiUrl,
            serviceIdentityAuthority,
            provisionText,
            deployText,
        )
        updated = connection.execute(
            "UPDATE tab_clusters SET cluster_name = ?, provider = ?, "
            "kube_context = ?, namespace = ?, cluster_api_url = ?, "
            "service_identity_authority = ?, provision_inputs = ?, "
            "deploy_inputs = ? WHERE cluster_uuid = ?",
            (*values, canonicalUuid),
        ).rowcount
        if updated == 0:
            connection.execute(
                "INSERT INTO tab_clusters (cluster_uuid, cluster_name, provider, "
                "kube_context, namespace, cluster_api_url, "
                "service_identity_authority, provision_inputs, deploy_inputs, "
                "created_at, deployed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)",
                (canonicalUuid, *values, int(now)),
            )
        return self._selectClusterByUuid(connection, canonicalUuid)

    def _selectClusterByUuid(
        self, connection: sqlite3.Connection, clusterUuid: str
    ) -> ClusterRow:
        row = connection.execute(
            f"SELECT {_CLUSTER_COLUMNS} FROM tab_clusters WHERE cluster_uuid = ?",
            (clusterUuid,),
        ).fetchone()
        return self._clusterFromRow(row)
