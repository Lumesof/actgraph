"""The front end's deploy path on the schema's in-memory PostgreSQL.

APP_DESIGN.md §6, Migrations and grants.

The migrations are the generated ones in `doc_search_db/migrations`, from
this test's runfiles, applied by the real migrator to a fresh, empty database
on the in-memory server (the fixture's own database already has them, applied
by Atlas). The end-to-end test runs the app on textual's pilot with no job
listed: it migrates that database, submits the job through a fake lumectl
executable, and chats with it through the real SDK client on an
`httpx.MockTransport` cluster API. The operators' database users are real
login roles on the server, and each reads and writes as the deploy granted.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import os
import tempfile
import unittest

import asyncpg
from python.runfiles import Runfiles

from lumecode.test_apps.doc_search.frontend.doc_search_app import DocSearchApp
from lumecode.test_apps.doc_search.frontend.frontend_config import FrontendConfig, ProgressDatabaseConfig
from lumecode.test_apps.doc_search.frontend.lumectl_access import Lumectl
from lumecode.test_apps.doc_search.frontend.progress_db_migrations import (
    MIGRATIONS_TABLE,
    PROGRESS_TABLES,
    async_applyMigrations,
    loadMigrations,
)
from lumecode.test_apps.doc_search.frontend.startup import Startup
from lumecode.test_apps.doc_search.frontend.tests.frontend_test_support import (
    FakeClusterApi,
    FakeLumectl,
    echoReply,
    fixtureClusters,
    fixtureJobs,
)
from lumecode.crdb.schemas.doc_search_db.inmemory_db import InmemoryDocSearchDb

LOG = logging.getLogger(__name__)

APP_ID = "doc-search"
_ATLAS_SUM_RUNFILE = "_main/lumecode/crdb/schemas/doc_search_db/migrations/atlas.sum"
_databaseCounter = itertools.count()


def _migrationsDir() -> str:
    atlasSum = Runfiles.Create().Rlocation(_ATLAS_SUM_RUNFILE)
    assert atlasSum and os.path.exists(atlasSum), _ATLAS_SUM_RUNFILE
    return os.path.dirname(atlasSum)


class _DeployTestBase(unittest.IsolatedAsyncioTestCase):
    """One in-memory PostgreSQL serves the module; each test migrates its own fresh database."""

    db: InmemoryDocSearchDb

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        cls.db = InmemoryDocSearchDb(database="doc_search")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.db.tearDown()

    async def asyncSetUp(self) -> None:
        self.database = f"fresh_{next(_databaseCounter)}"
        admin = await self._async_connect("postgres")
        try:
            await admin.execute(f'CREATE DATABASE "{self.database}"')
        finally:
            await admin.close()
        self.migrations = loadMigrations(_migrationsDir())

    async def _async_connect(self, database: str) -> asyncpg.Connection:
        return await asyncpg.connect(
            host=self.db.getSocketDir(), port=self.db.getPort(), user=self.db.getUser(), database=database, ssl=False
        )

    async def async_connectFresh(self) -> asyncpg.Connection:
        return await self._async_connect(self.database)

    async def _async_tables(self) -> set[str]:
        connection = await self.async_connectFresh()
        try:
            rows = await connection.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        finally:
            await connection.close()
        return {row["tablename"] for row in rows}


class MigrationsTest(_DeployTestBase):
    async def test_migrationsAreAppliedOnce(self) -> None:
        versions = [migration.version for migration in self.migrations]
        self.assertEqual(versions, sorted(versions))
        self.assertNotIn("tab_indexes", await self._async_tables())

        self.assertEqual(await async_applyMigrations(self.async_connectFresh, self.migrations), versions)
        self.assertTrue({"tab_indexes", "tab_urls", "tab_shards", MIGRATIONS_TABLE} <= await self._async_tables())

        # Again: every migration is recorded, so none runs (a re-run would fail on CREATE TABLE).
        self.assertEqual(await async_applyMigrations(self.async_connectFresh, self.migrations), [])

    async def test_concurrentDeploysApplyEachMigrationOnce(self) -> None:
        results = await asyncio.gather(
            *(async_applyMigrations(self.async_connectFresh, self.migrations) for _ in range(3))
        )
        self.assertEqual(sorted(len(applied) for applied in results), [0, 0, len(self.migrations)])
        connection = await self.async_connectFresh()
        try:
            recorded = [row["version"] for row in await connection.fetch(f"SELECT version FROM {MIGRATIONS_TABLE}")]
        finally:
            await connection.close()
        self.assertEqual(sorted(recorded), [migration.version for migration in self.migrations])


class DeployAbsentJobTest(_DeployTestBase):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        # IAM database users are emails; the roles stand in for the operators' connection accounts.
        suffix = self.database
        self.writer = f"frontier-{suffix}@my-project.iam"
        self.reader = f"status-{suffix}@my-project.iam"
        admin = await self._async_connect("postgres")
        try:
            for role in (self.writer, self.reader):
                await admin.execute(f'CREATE ROLE "{role}" LOGIN')
        finally:
            await admin.close()

    async def test_appMigratesSubmitsAndChats(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        # Another app's job runs; doc_search's does not.
        lumectl = FakeLumectl(tmp.name, clusters=fixtureClusters(), jobs=[fixtureJobs()[0]])
        config = FrontendConfig(
            cluster="demo",
            provider="lumesof",
            appId=APP_ID,
            dagFile="/work/doc_search_dag.json",
            progressDatabase=ProgressDatabaseConfig(
                cloudSqlInstance="my-project:us-central1:doc-search",
                database=self.database,
                dbUser="me@example.com",
                readWriteDbUsers=(self.writer,),
                readDbUsers=(self.reader,),
            ),
            initArgsOverrides={
                "chat": {"connection_id": "conn-vertex", "project": "my-project"},
                "frontier": {"connection_id": "conn-sql"},
            },
        )
        api = FakeClusterApi(APP_ID, echoReply)
        startup = Startup(
            config,
            lumectl=Lumectl(lumectl.path),
            connectDatabase=self.async_connectFresh,
            migrations=self.migrations,
            httpClient=api.httpClient(),
        )
        app = DocSearchApp(startup.async_connect)
        async with app.run_test(size=(120, 40)) as pilot:
            await app.workers.wait_for_complete()
            await pilot.pause()
            progress = app.progressText()
            await pilot.click("#message")
            await pilot.press(*"index https://docs.example.com/", "enter")
            await app.workers.wait_for_complete()
            await pilot.pause()
            transcript = app.transcriptText()

        self.assertEqual(progress, f"Connected to {APP_ID}.")
        self.assertIn("tab_indexes", await self._async_tables())
        calls = lumectl.calls()
        self.assertEqual([call[2:4] for call in calls], [["clusters", "list"], ["jobs", "list"], ["jobs", "submit"]])
        self.assertEqual(
            calls[2],
            [
                "--output",
                "json",
                "jobs",
                "submit",
                "--cluster",
                "demo",
                "--provider",
                "lumesof",
                "--dag-file",
                "/work/doc_search_dag.json",
                "--allow-loop",
                "--app-id",
                APP_ID,
                "--submit-wait-timeout",
                "580",
                "--init-args-override",
                "chat.connection_id=conn-vertex",
                "--init-args-override",
                "chat.project=my-project",
                "--init-args-override",
                "frontier.connection_id=conn-sql",
            ],
        )
        self.assertEqual([job["appId"] for job in lumectl.jobs()], ["smoke", APP_ID])
        await self._async_checkGrants()
        self.assertEqual(
            transcript, ["You: index https://docs.example.com/", "Agent: re: index https://docs.example.com/ (history 0)"]
        )


    async def _async_checkGrants(self) -> None:
        """The read/write user writes and reads every table and deletes from tab_shards only; the read user reads."""

        writer = await asyncpg.connect(
            host=self.db.getSocketDir(), port=self.db.getPort(), user=self.writer, database=self.database, ssl=False
        )
        try:
            indexId = await writer.fetchval(
                "INSERT INTO tab_indexes (request_key, start_url, scope_host, scope_path_prefix, max_depth, "
                "max_pages, state) VALUES ('k1', 'https://docs.example.com/', 'docs.example.com', '/', 2, 500, "
                "'CRAWLING') RETURNING index_id"
            )
            await writer.execute("UPDATE tab_indexes SET discovered_count = 1 WHERE index_id = $1", indexId)
            for table in PROGRESS_TABLES:
                await writer.fetch(f"SELECT * FROM {table}")
            # DELETE on tab_shards only (embed's losing WRITING shard rows); the privilege is checked with no row.
            await writer.execute("DELETE FROM tab_shards WHERE false")
            for table in ("tab_indexes", "tab_urls"):
                with self.assertRaises(asyncpg.exceptions.InsufficientPrivilegeError):
                    await writer.execute(f"DELETE FROM {table} WHERE false")
        finally:
            await writer.close()
        reader = await asyncpg.connect(
            host=self.db.getSocketDir(), port=self.db.getPort(), user=self.reader, database=self.database, ssl=False
        )
        try:
            self.assertEqual(await reader.fetchval("SELECT discovered_count FROM tab_indexes"), 1)
            for table in PROGRESS_TABLES:
                await reader.fetch(f"SELECT * FROM {table}")
            with self.assertRaises(asyncpg.exceptions.InsufficientPrivilegeError):
                await reader.execute("UPDATE tab_indexes SET discovered_count = 2")
        finally:
            await reader.close()


if __name__ == "__main__":
    unittest.main()
