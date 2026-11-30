import argparse
import asyncio
import os
import time
import uuid

from sqlalchemy import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from lumecode.crdb.schemas.flow.db_orm_models import TabClusters


def _requireDbUrl(dbUrl: str | None) -> str:
    if dbUrl:
        return dbUrl
    envValue = os.getenv("DATABASE_URL")
    if envValue:
        return envValue
    raise RuntimeError("DATABASE_URL must be set or --db-url provided.")


def _parseClusterId(value: str) -> uuid.UUID:
    if not value:
        raise RuntimeError("--cluster-id must be provided.")
    try:
        return uuid.UUID(value)
    except ValueError as exc:
        raise RuntimeError("--cluster-id must be a valid UUID.") from exc


async def async_seedCluster(args: argparse.Namespace) -> None:
    dbUrl = _requireDbUrl(args.db_url)
    clusterId = _parseClusterId(args.cluster_id)
    clusterName = args.cluster_name or f"cluster-{clusterId.hex[:8]}"
    deadline = time.monotonic() + max(args.ready_timeout_s, 1)
    lastError: Exception | None = None

    while time.monotonic() < deadline:
        engine = create_async_engine(dbUrl, pool_pre_ping=True)
        sessionMaker = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        try:
            async with sessionMaker.begin() as session:
                await session.execute(
                    insert(TabClusters).values(
                        id=clusterId,
                        name=clusterName,
                    )
                )
            return
        except IntegrityError:
            return
        except Exception as exc:
            lastError = exc
            await asyncio.sleep(0.25)
        finally:
            await engine.dispose()

    raise RuntimeError(f"timed out seeding cluster row: {lastError}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Insert a flow cluster row if missing.",
    )
    parser.add_argument("--cluster-id", required=True)
    parser.add_argument("--cluster-name", default="")
    parser.add_argument("--db-url", default="")
    parser.add_argument("--ready-timeout-s", type=float, default=30.0)
    args = parser.parse_args(argv)
    asyncio.run(async_seedCluster(args))


if __name__ == "__main__":
    main()
