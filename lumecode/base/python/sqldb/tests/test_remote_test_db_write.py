from __future__ import annotations

"""
Manual integration test that writes to remote CRDB test_db via SessionMaker.

This test uses ADC by default or a short-lived Google access token provided at runtime.
To use a token (valid for ~1 hour):
    export GCLOUD_ACCESS_TOKEN="$(gcloud auth print-access-token)"

How to run manually via Bazel:
    bazel test //lumecode/base/python/sqldb:remote_test_db_write_integration_test \
        --action_env=GCLOUD_ACCESS_TOKEN

Prerequisites:
- Ensure IAM access to the target secret in the active project.
- This test is for manual verification only and is tagged manual/integration.
"""

import unittest
import uuid
import os

import sqlalchemy.ext.asyncio as sa_async
from sqlalchemy import String, select, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from lumecode.base.python.sqldb.remote_connector import createRemoteSessionMaker


class _OrmBase(DeclarativeBase):
    pass


class TestingTableOrm(_OrmBase):
    __tablename__ = "testing_table_orm"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    val: Mapped[str] = mapped_column(String, nullable=False)


class RemoteTestDbWriteIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def _shouldRunIntegrationTests(self) -> bool:
        return os.getenv("RUN_GCP_INTEGRATION_TESTS", "").lower() in {"1", "true", "yes"}

    async def test_remoteTestDbPersistentTableWrite(self) -> None:
        if not self._shouldRunIntegrationTests():
            self.skipTest("Skipping by default; set RUN_GCP_INTEGRATION_TESTS=1 to enable.")
        session_maker = createRemoteSessionMaker(
            database="test_db",
            asyncSqlClient=sa_async,
            sslMode="require",
        )

        table_name = "testing_table"
        test_id = uuid.uuid4().hex
        create_stmt = text(
            f"CREATE TABLE IF NOT EXISTS {table_name} (id STRING PRIMARY KEY, val STRING NOT NULL)"
        )
        insert_stmt = text(
            f"UPSERT INTO {table_name} (id, val) VALUES (:id, :val)"
        )
        select_stmt = text(f"SELECT val FROM {table_name} WHERE id = :id")

        async with session_maker() as session:
            await session.execute(create_stmt)
            await session.execute(insert_stmt, {"id": test_id, "val": "ok"})
            await session.commit()

            result = await session.execute(select_stmt, {"id": test_id})
            row = result.fetchone()
            self.assertIsNotNone(row)
            assert row is not None
            self.assertEqual(row[0], "ok")

    async def test_remoteTestDbOrmTableWrite(self) -> None:
        if not self._shouldRunIntegrationTests():
            self.skipTest("Skipping by default; set RUN_GCP_INTEGRATION_TESTS=1 to enable.")
        session_maker = createRemoteSessionMaker(
            database="test_db",
            asyncSqlClient=sa_async,
            sslMode="require",
        )

        create_stmt = text(
            "CREATE TABLE IF NOT EXISTS testing_table_orm (id STRING PRIMARY KEY, val STRING NOT NULL)"
        )
        test_id = uuid.uuid4().hex
        test_val = f"orm-{test_id[:8]}"

        async with session_maker() as session:
            await session.execute(create_stmt)
            session.add(TestingTableOrm(id=test_id, val=test_val))
            await session.commit()

            result = await session.execute(
                select(TestingTableOrm).where(TestingTableOrm.id == test_id)
            )
            row = result.scalar_one_or_none()
            self.assertIsNotNone(row)
            assert row is not None
            self.assertEqual(row.val, test_val)


if __name__ == "__main__":
    unittest.main()
