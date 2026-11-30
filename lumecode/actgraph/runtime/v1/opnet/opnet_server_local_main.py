from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import uuid

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.opnet.inmemory_opnet.inmemory_opnet_plugins import (
    InMemoryOpNetControllerPlugin,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller import OpNetControllerCollection

DEFAULT_USECASE = "OPERATORS"


def _parseClusterId(value: str) -> uuid.UUID:
    if not value:
        raise SystemExit("cluster-id must be provided.")
    try:
        return uuid.UUID(value)
    except ValueError as exc:
        raise SystemExit("cluster-id must be a valid UUID.") from exc


def _registerStopSignals(stopEvent: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stopEvent.set)
        except NotImplementedError:
            continue


async def async_runServer(args: argparse.Namespace) -> None:
    clusterId = _parseClusterId(args.cluster_id)
    usecase = args.usecase or DEFAULT_USECASE
    inmemoryDb = InmemoryDevClusterFlowDb()
    engine = create_async_engine(
        inmemoryDb.getSqlAlchemyDialectUrl(),
        async_creator=inmemoryDb.async_getAsyncPgConn,
        pool_pre_ping=True,
        poolclass=NullPool,
    )
    sessionMaker = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    plugin = InMemoryOpNetControllerPlugin()
    controllerCollection = OpNetControllerCollection(
        cluster_id=clusterId,
        usecase=usecase,
        plugin=plugin,
        node_session_maker=sessionMaker,
    )

    stopEvent = asyncio.Event()
    _registerStopSignals(stopEvent)

    logging.info(
        "In-memory OpNet controller runtime started cluster_id=%s usecase=%s",
        clusterId,
        usecase,
    )
    logging.info("No gRPC listener is started in local mode. Using in-memory CRDB backend.")

    try:
        await stopEvent.wait()
    finally:
        await controllerCollection.async_close()
        await engine.dispose()
        inmemoryDb.tearDown()


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description="OpNet controller local in-memory runtime")
    parser.add_argument(
        "--cluster-id",
        required=True,
        help="Cluster UUID for this in-memory OpNet controller runtime.",
    )
    parser.add_argument(
        "--usecase",
        default=DEFAULT_USECASE,
        help="OpNet usecase name (default: %(default)s).",
    )
    args = parser.parse_args(argv)

    asyncio.run(async_runServer(args))


if __name__ == "__main__":
    main()
