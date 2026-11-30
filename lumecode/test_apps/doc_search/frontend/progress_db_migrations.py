"""Applies the progress database's migrations before a deploy.

APP_DESIGN.md §6, Migrations and grants.

The schema has no Lumesof instance: it lives in the customer's Cloud SQL, and
operators never run DDL. So the front end's deploy step applies the generated
migration SQL (`lumecode/crdb/schemas/doc_search_db/migrations/*.sql`, in file
name order, which is version order) with the user's own credential, through
the Cloud SQL Python Connector with IAM database authentication.

Each migration is applied once. The applied versions are recorded in
`doc_search_frontend_migrations`, a bookkeeping table of this front end (as
`atlas_schema_revisions` is Atlas's): one transaction takes an advisory lock,
reads the recorded versions, and runs each missing migration and records it.
PostgreSQL DDL is transactional, so a failed migration leaves nothing applied.
The lock serializes the migrations only: two front ends launched at once both
migrate (each migration still runs once) and both submit the job, and the
second submit is refused because the app id is taken; that front end shows
the refusal and connects on relaunch.

In the same transaction the operators' IAM database users get the access
they need on the progress tables (`PROGRESS_TABLES`): read and write
(`SELECT`, `INSERT`, `UPDATE` on every table, and `DELETE` on `tab_shards`
only, where `embed` deletes a losing delivery's `WRITING` shard rows) for
`index_tool`, `frontier` and `embed`, read (`SELECT`) for `status_tool`. `GRANT` is idempotent, so every
deploy grants again; each user must already exist in the instance.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import os
import shutil
import subprocess
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Sequence

import google.auth.credentials

from lumecode.test_apps.doc_search.frontend.frontend_config import ProgressDatabaseConfig

LOG = logging.getLogger(__name__)

MIGRATIONS_TABLE = "doc_search_frontend_migrations"
#: The tables the operators read and write (`doc_search_db`'s schema).
PROGRESS_TABLES = ("tab_indexes", "tab_urls", "tab_shards")
#: Each grant: privileges, then the tables they are granted on.
_READ_WRITE_GRANTS = (("SELECT, INSERT, UPDATE", PROGRESS_TABLES), ("DELETE", ("tab_shards",)))
_READ_GRANTS = (("SELECT", PROGRESS_TABLES),)
#: `pg_advisory_xact_lock` key serializing deploys of one database: "docsrch1" as a big-endian int64.
_ADVISORY_LOCK_KEY = int.from_bytes(b"docsrch1", "big", signed=True)
#: Real gcloud can take seconds to refresh a token; this bounds a hung one.
_GCLOUD_TIMEOUT_SECONDS = 60
#: The most of gcloud's last stderr line a `GcloudCredentialError` carries.
_REASON_LIMIT = 300

#: Opens an asyncpg connection to the progress database; the caller closes it.
ConnectionFactory = Callable[[], Awaitable[Any]]


@dataclass(frozen=True)
class Migration:
    version: str
    sql: str


def loadMigrations(migrationsDir: str) -> list[Migration]:
    """The directory's `*.sql` files in version order; the version is the file name without `.sql`."""

    names = sorted(name for name in os.listdir(migrationsDir) if name.endswith(".sql"))
    if not names:
        raise FileNotFoundError(f"no migrations (*.sql) in {migrationsDir}")
    migrations = []
    for name in names:
        with open(os.path.join(migrationsDir, name), encoding="utf-8") as handle:
            migrations.append(Migration(version=name[: -len(".sql")], sql=handle.read()))
    return migrations


async def async_applyMigrations(
    connect: ConnectionFactory,
    migrations: list[Migration],
    *,
    readWriteUsers: Sequence[str] = (),
    readUsers: Sequence[str] = (),
) -> list[str]:
    """Apply each migration not yet recorded, then grant the operators' users; the versions applied now, in order."""

    connection = await connect()
    try:
        async with connection.transaction():
            await connection.execute("SELECT pg_advisory_xact_lock($1)", _ADVISORY_LOCK_KEY)
            await connection.execute(
                f"CREATE TABLE IF NOT EXISTS {MIGRATIONS_TABLE} ("
                "version text PRIMARY KEY, "
                "applied_at timestamptz NOT NULL DEFAULT now())"
            )
            recorded = {row["version"] for row in await connection.fetch(f"SELECT version FROM {MIGRATIONS_TABLE}")}
            applied = []
            for migration in migrations:
                if migration.version in recorded:
                    continue
                LOG.info(f"applying progress database migration {migration.version}")
                await connection.execute(migration.sql)
                await connection.execute(f"INSERT INTO {MIGRATIONS_TABLE} (version) VALUES ($1)", migration.version)
                applied.append(migration.version)
            await _async_grant(connection, readWriteUsers, _READ_WRITE_GRANTS)
            await _async_grant(connection, readUsers, _READ_GRANTS)
        LOG.info(f"progress database migrations: applied {applied or 'none'}, {len(recorded)} already recorded")
        return applied
    finally:
        await connection.close()


async def _async_grant(
    connection: Any, users: Sequence[str], grants: Sequence[tuple[str, Sequence[str]]]
) -> None:
    for user in users:
        role = _quoteIdentifier(user)
        await connection.execute(f"GRANT USAGE ON SCHEMA public TO {role}")
        for privileges, tables in grants:
            onTables = ", ".join(f"public.{table}" for table in tables)
            LOG.info(f"granting {privileges} on {onTables} to {user}")
            await connection.execute(f"GRANT {privileges} ON {onTables} TO {role}")


def _quoteIdentifier(name: str) -> str:
    """`name` as a PostgreSQL quoted identifier: IAM database users are emails, which need quoting."""

    return '"' + name.replace('"', '""') + '"'


class GcloudCredentialError(RuntimeError):
    """The gcloud identity `dbUser` names could not be had: the progress database is not reached as anyone else."""


def gcloudAccountForDbUser(dbUser: str) -> str:
    """The gcloud account an IAM database user name stands for.

    A Cloud SQL IAM user for a service account is its email without
    `.gserviceaccount.com` (so it ends in `.iam`); a user's name is their email.
    """

    return f"{dbUser}.gserviceaccount.com" if dbUser.endswith(".iam") else dbUser


async def async_gcloudCredentials(
    account: str, gcloudBinary: str | None = None
) -> google.auth.credentials.Credentials:
    """`account`'s gcloud identity as a credential that refreshes itself from gcloud.

    The token is for the account `dbUser` names, asked of gcloud with
    `--account`, so gcloud's active account (on a VM, possibly its metadata
    service account) never stands in. gcloud's own impersonation or token-file
    settings, which a user sets on purpose, are honoured; a token for another
    identity then fails the IAM database login. Never Application Default Credentials: on a VM without the user's ADC they
    silently become the VM's service account. The credential carries gcloud's
    expiry, and its refresh asks gcloud again, as the Cloud SQL connector's
    down-scoping refresh needs. `gcloudBinary` defaults to `gcloud` on the PATH.
    Raises `GcloudCredentialError` with gcloud's reason (never the token).
    """

    gcloud = gcloudBinary if gcloudBinary is not None else shutil.which("gcloud")
    if gcloud is None:
        raise _gcloudCredentialError("gcloud is not installed")
    token, expiry = await asyncio.to_thread(_gcloudToken, account, gcloud)
    return _GcloudCredentials(account, gcloud, token, expiry)


class _GcloudCredentials(google.auth.credentials.Credentials):
    """`account`'s gcloud token and expiry; `refresh` asks gcloud again.

    The base class, not `google.oauth2.credentials.Credentials`: the connector's
    down-scoping `copy.copy`s the credential, and the latter's pickling hooks
    drop what a copy needs to refresh. The base class has none, so a copy keeps
    the account and binary. The token carries cloud-platform, which Cloud SQL
    IAM login accepts, so the connector's `_scopes` is not asked of gcloud.
    """

    def __init__(self, account: str, gcloud: str, token: str, expiry: datetime.datetime) -> None:
        super().__init__()
        self.token = token
        self.expiry = expiry
        self._account = account
        self._gcloud = gcloud

    def refresh(self, request: Any) -> None:
        # The connector refreshes synchronously on the event loop (its refresh_utils is sync), so this
        # blocks it for the ~1 s gcloud takes; accepted at a one-off migration connect.
        self.token, self.expiry = _gcloudToken(self._account, self._gcloud)


def _gcloudToken(account: str, gcloud: str) -> tuple[str, datetime.datetime]:
    """`account`'s access token from gcloud (`--account`, not the active account), and its expiry as naive UTC.

    google-auth keeps expiries as naive UTC.
    """

    try:
        result = subprocess.run(
            [gcloud, "config", "config-helper", "--format=json", "--account", account],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_GCLOUD_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise _gcloudCredentialError(f"gcloud did not answer within {_GCLOUD_TIMEOUT_SECONDS} s") from exc
    except OSError as exc:
        raise _gcloudCredentialError(f"gcloud could not be run ({exc})") from exc
    if result.returncode != 0:
        lines = result.stderr.strip().splitlines()
        reason = lines[-1][:_REASON_LIMIT] if lines else f"exit {result.returncode}"
        raise _gcloudCredentialError(f"gcloud config config-helper --account {account} failed ({reason})")
    # stdout holds the token: no reason below quotes it.
    try:
        helper = json.loads(result.stdout)
        token = helper["credential"]["access_token"]
        tokenExpiry = helper["credential"]["token_expiry"]
    except (ValueError, KeyError, TypeError) as exc:
        raise _gcloudCredentialError(
            f"gcloud config config-helper printed no access token and expiry ({type(exc).__name__})"
        ) from None
    if not isinstance(token, str) or not token:
        raise _gcloudCredentialError("gcloud config config-helper printed an empty access token")
    try:
        expiry = datetime.datetime.fromisoformat(str(tokenExpiry).replace("Z", "+00:00"))
    except ValueError:
        raise _gcloudCredentialError(f"gcloud's token expiry {str(tokenExpiry)[:64]!r} is not a timestamp") from None
    if expiry.tzinfo is not None:
        expiry = expiry.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return token, expiry


def _gcloudCredentialError(reason: str) -> GcloudCredentialError:
    return GcloudCredentialError(
        f"the progress database needs your gcloud identity; run `gcloud auth login` ({reason})"
    )


def cloudSqlConnectionFactory(config: ProgressDatabaseConfig) -> ConnectionFactory:
    """Connections to the customer's Cloud SQL as the user: the gcloud identity `config.dbUser` names.

    The account is asked of gcloud by name (`gcloud config config-helper --account`), never Application
    Default Credentials, and not gcloud's active account, which may be another identity.
    """

    async def async_connect() -> Any:
        from google.cloud.sql.connector import create_async_connector

        credentials = await async_gcloudCredentials(gcloudAccountForDbUser(config.dbUser))
        connector = await create_async_connector(credentials=credentials, enable_iam_auth=True)
        LOG.info(
            f"progress database: Cloud SQL instance={config.cloudSqlInstance} database={config.database} "
            f"user={config.dbUser}"
        )
        try:
            connection = await connector.connect_async(
                config.cloudSqlInstance,
                "asyncpg",
                user=config.dbUser,
                db=config.database,
                enable_iam_auth=True,
            )
        except BaseException:
            await connector.close_async()
            raise
        return _ConnectorConnection(connection, connector)

    return async_connect


class _ConnectorConnection:
    """An asyncpg connection whose close also closes the connector that opened it."""

    def __init__(self, connection: Any, connector: Any) -> None:
        self._connection = connection
        self._connector = connector

    def transaction(self) -> Any:
        return self._connection.transaction()

    async def execute(self, *args: Any) -> Any:
        return await self._connection.execute(*args)

    async def fetch(self, *args: Any) -> Any:
        return await self._connection.fetch(*args)

    async def close(self) -> None:
        try:
            await self._connection.close()
        finally:
            await self._connector.close_async()
