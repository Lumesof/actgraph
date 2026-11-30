"""The progress database (APP_DESIGN.md section 4): its states, its configuration, and its engine.

`index_tool`, `status_tool`, `frontier` and `embed` reach the database through
`ProgressDb`. In a cluster that is the customer's Cloud SQL for PostgreSQL,
through the Cloud SQL Python Connector with IAM database authentication as the
operator's workload connection (section 5): `--connection_id`,
`--cloud_sql_instance` (`project:region:instance`), `--database` and
`--db_user` (the IAM database user of the connection's service account: its
email without `.gserviceaccount.com`).

`--db_target` (`tcp://host:port` or `unix:///<dir>/.s.PGSQL.<port>`) replaces
the connector with a plain connection, without a password, to a database the
operator can reach directly; the shape test points it at its in-memory
PostgreSQL.

The connection credential refreshes synchronously and refuses a thread with a
running event loop, while the connector refreshes on its loop. So the
connector gets `LoopSafeCredentials`: before each connection it refreshes the
connection credential on a worker thread (`asyncio.to_thread`), and the
connector's own refreshes only copy that token, while it has not reached its
expiry. The connector refreshes lazily, inside a connect, never on a timer of
its own.

Token scope: the connector down-scopes its credential to `sqlservice.login`
before it puts the token in the ephemeral certificate it presents to the
instance, but `LoopSafeCredentials` is not a scoped credential, so it copies
the connection's token as it is: the ephemeral certificate carries the
connection's `cloud-platform` token. It goes only to Google (the SQL Admin API,
then the customer's own instance over mTLS) and is bounded by the customer's
grant to the connection. A real down-scope needs a `sqlservice.login`-scoped
credential from `googleCredentials`, an SDK change recorded as a follow-up
(APP_DESIGN.md section 5).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import logging
import os
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

import google.auth.credentials
import google.auth.exceptions
import google.auth.transport.requests
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from lumecode.crdb.schemas.doc_search_db.db_orm_models import TabIndexes, TabUrls
from lumesof.actgraph import googleCredentials
from lumesof.pylib import Net

LOG = logging.getLogger(__name__)

#: `tab_indexes.state`.
INDEX_CRAWLING = "CRAWLING"
INDEX_DONE = "DONE"
INDEX_FAILED = "FAILED"

#: `tab_urls.state` (section 4).
URL_QUEUED = "QUEUED"
URL_FETCHING = "FETCHING"
URL_EXTRACTED = "EXTRACTED"
URL_EMBEDDED = "EMBEDDED"
URL_FAILED = "FAILED"
URL_SKIPPED = "SKIPPED"
#: The `tab_urls` states a URL can leave: an index is `DONE` when none of its URLs is in one.
PENDING_URL_STATES = (URL_QUEUED, URL_FETCHING, URL_EXTRACTED)

#: `tab_shards.state`.
SHARD_WRITING = "WRITING"
SHARD_SEALED = "SEALED"

_DIALECT_URL = "postgresql+asyncpg://"
_UDS_SOCKET = re.compile(r"^\.s\.PGSQL\.([0-9]+)$")


def defineProgressDbArgs(parser: argparse.ArgumentParser) -> None:
    """The init args of an operator that uses the progress database."""

    parser.add_argument("--connection_id", default="")
    parser.add_argument("--cloud_sql_instance", default="")
    parser.add_argument("--database", default="")
    parser.add_argument("--db_user", default="")
    parser.add_argument("--db_target", default="")


@dataclass(frozen=True)
class ProgressDbConfig:
    database: str
    dbUser: str
    connectionId: str = ""
    cloudSqlInstance: str = ""
    dbTarget: str = ""

    def __post_init__(self) -> None:
        if not self.database or not self.dbUser:
            raise ValueError("the progress database needs --database and --db_user")
        if self.dbTarget:
            if self.connectionId or self.cloudSqlInstance:
                raise ValueError("--db_target replaces --connection_id and --cloud_sql_instance; give one or the other")
            _directConnectArgs(self.dbTarget)
        elif not self.connectionId or not self.cloudSqlInstance:
            raise ValueError("the progress database needs --connection_id and --cloud_sql_instance, or --db_target")


async def async_closeIfDone(session: AsyncSession, index: TabIndexes) -> bool:
    """Mark a `CRAWLING` index `DONE` when it has URLs and none is pending; return whether it did.

    An index with no URL yet (created by `index_tool`, its seed not handled)
    stays open, so a `frontier` sweep between the two cannot end it. The caller
    holds `index`'s row lock (`frontier` and `embed` both take it before
    changing a URL's state), so no URL changes state under the count.
    """

    if index.state != INDEX_CRAWLING:
        return False
    total, pending = (
        await session.execute(
            select(func.count(), func.count().filter(TabUrls.state.in_(PENDING_URL_STATES)))
            .select_from(TabUrls)
            .where(TabUrls.index_id == index.index_id)
        )
    ).one()
    if total == 0 or pending:
        return False
    index.state = INDEX_DONE
    index.updated_at = func.now()
    return True


class ProgressDb:
    """The progress database's engine and sessions, opened on first use."""

    def __init__(
        self,
        config: Optional[ProgressDbConfig] = None,
        *,
        engineFactory: Optional[Callable[[], Awaitable[AsyncEngine]]] = None,
    ) -> None:
        if (config is None) == (engineFactory is None):
            raise ValueError("ProgressDb takes a config or an engine factory")
        self._config = config
        self._engineFactory = engineFactory
        self._engine: Optional[AsyncEngine] = None
        # What the engine needs closed beside it (the connector), when it was opened from a config.
        self._closeAlso: Optional[Callable[[], Awaitable[None]]] = None
        self._sessionMaker: Optional[async_sessionmaker[AsyncSession]] = None
        self._lock = asyncio.Lock()

    async def async_sessionMaker(self) -> async_sessionmaker[AsyncSession]:
        if self._sessionMaker is None:
            async with self._lock:
                if self._sessionMaker is None:
                    if self._engineFactory is not None:
                        self._engine = await self._engineFactory()
                    else:
                        opened = await _async_openEngine(self._config)
                        self._engine, self._closeAlso = opened.engine, opened.closeAlso
                    self._sessionMaker = async_sessionmaker(self._engine, expire_on_commit=False, class_=AsyncSession)
        return self._sessionMaker

    async def async_close(self) -> None:
        if self._engine is not None:
            await self._engine.dispose()
        if self._closeAlso is not None:
            await self._closeAlso()
        self._engine = None
        self._closeAlso = None
        self._sessionMaker = None


@dataclass(frozen=True)
class _OpenedEngine:
    engine: AsyncEngine
    closeAlso: Optional[Callable[[], Awaitable[None]]] = None


async def _async_openEngine(config: ProgressDbConfig) -> _OpenedEngine:
    if config.dbTarget:
        connectArgs = _directConnectArgs(config.dbTarget)
        LOG.info(f"progress database: direct connection target={config.dbTarget} database={config.database}")

        async def _async_connectDirect() -> Any:
            import asyncpg

            return await asyncpg.connect(**connectArgs, user=config.dbUser, database=config.database, ssl=False)

        return _OpenedEngine(create_async_engine(_DIALECT_URL, async_creator=_async_connectDirect, pool_pre_ping=True))

    from google.cloud.sql.connector import create_async_connector

    # googleCredentials fetches its first artifact synchronously and refuses the loop's thread.
    credentials = LoopSafeCredentials(await asyncio.to_thread(googleCredentials, config.connectionId))
    await credentials.async_ensureFresh()
    connector = await create_async_connector(credentials=credentials, enable_iam_auth=True, refresh_strategy="lazy")
    LOG.info(
        f"progress database: Cloud SQL instance={config.cloudSqlInstance} database={config.database} "
        f"user={config.dbUser} connection_id={config.connectionId}"
    )

    async def _async_connectCloudSql() -> Any:
        await credentials.async_ensureFresh()
        return await connector.connect_async(
            config.cloudSqlInstance,
            "asyncpg",
            user=config.dbUser,
            db=config.database,
            enable_iam_auth=True,
        )

    return _OpenedEngine(
        create_async_engine(_DIALECT_URL, async_creator=_async_connectCloudSql, pool_pre_ping=True),
        closeAlso=connector.close_async,
    )


def _directConnectArgs(dbTarget: str) -> dict[str, Any]:
    target = Net.NetTarget.parseTarget(dbTarget)
    if target.getPath() is not None:
        socketDir, socketName = os.path.split(target.getPath())
        match = _UDS_SOCKET.match(socketName)
        if match is None:
            raise ValueError(f"--db_target {dbTarget!r} must name a PostgreSQL socket, .s.PGSQL.<port>")
        return {"host": socketDir, "port": int(match.group(1))}
    if target.isTls():
        raise ValueError(f"--db_target {dbTarget!r}: tls:// is not supported")
    return {"host": target.getHost(), "port": target.getPort()}


class LoopSafeCredentials(google.auth.credentials.Credentials):
    """A credential the connector may refresh on its event loop: it copies the token `async_ensureFresh` obtained."""

    def __init__(
        self,
        inner: google.auth.credentials.Credentials,
        *,
        requestFactory: Callable[[], google.auth.transport.Request] = google.auth.transport.requests.Request,
    ) -> None:
        super().__init__()
        self._inner = inner
        self._requestFactory = requestFactory

    async def async_ensureFresh(self) -> None:
        """Refresh the connection credential on a worker thread unless its token is fresh, then take its token."""

        if self._inner.token_state != google.auth.credentials.TokenState.FRESH:
            await asyncio.to_thread(self._inner.refresh, self._requestFactory())
        self._take()

    def refresh(self, request: google.auth.transport.Request) -> None:
        """Copy the connection credential's token while it has not reached its expiry.

        Not `inner.valid`: the connection credential reports itself expired some
        minutes early and keeps serving its token when a refresh fails, and
        that token is still good until its real expiry.
        """

        del request
        token, expiry = self._inner.token, self._inner.expiry
        if token is None or (expiry is not None and expiry <= _utcNow()):
            raise google.auth.exceptions.RefreshError(
                "the connection credential has no unexpired token; async_ensureFresh refreshes it off the event loop"
            )
        self._take()

    def _take(self) -> None:
        self.token = self._inner.token
        self.expiry = self._inner.expiry


def _utcNow() -> datetime.datetime:
    """Now as google-auth keeps `expiry`: naive UTC."""

    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
