import argparse
import uuid
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from sqlalchemy.pool import NullPool

import lumecode.actgraph.runtime.v1.opnet.opnet_server_local_main as opnet_server_local_main


class OpNetServerLocalMainTests(unittest.IsolatedAsyncioTestCase):
    def test_parseClusterIdRejectsMissing(self) -> None:
        with self.assertRaises(SystemExit) as caught:
            opnet_server_local_main._parseClusterId("")
        self.assertEqual(str(caught.exception), "cluster-id must be provided.")

    def test_parseClusterIdRejectsInvalid(self) -> None:
        with self.assertRaises(SystemExit) as caught:
            opnet_server_local_main._parseClusterId("not-a-uuid")
        self.assertEqual(str(caught.exception), "cluster-id must be a valid UUID.")

    async def test_asyncRunServerWiresRuntimeAndCleansUp(self) -> None:
        clusterId = str(uuid.uuid4())
        args = argparse.Namespace(cluster_id=clusterId, usecase="OPERATORS")

        fakeDb = MagicMock()
        # Give the fixture a concrete dialect so the assertion below can fail:
        # a bare MagicMock would compare equal to itself and prove nothing.
        fakeDb.getSqlAlchemyDialectUrl.return_value = "cockroachdb+asyncpg://"
        fakeEngine = MagicMock()
        fakeEngine.dispose = AsyncMock()
        fakeSessionMaker = MagicMock()
        fakePlugin = MagicMock()
        fakeControllerCollection = MagicMock()
        fakeControllerCollection.async_close = AsyncMock()

        def _setStopEvent(stopEvent) -> None:
            stopEvent.set()

        with (
            patch.object(
                opnet_server_local_main,
                "InmemoryDevClusterFlowDb",
                return_value=fakeDb,
            ) as dbCtor,
            patch.object(
                opnet_server_local_main,
                "create_async_engine",
                return_value=fakeEngine,
            ) as createEngine,
            patch.object(
                opnet_server_local_main,
                "async_sessionmaker",
                return_value=fakeSessionMaker,
            ) as sessionMakerCtor,
            patch.object(
                opnet_server_local_main,
                "InMemoryOpNetControllerPlugin",
                return_value=fakePlugin,
            ) as pluginCtor,
            patch.object(
                opnet_server_local_main,
                "OpNetControllerCollection",
                return_value=fakeControllerCollection,
            ) as collectionCtor,
            patch.object(
                opnet_server_local_main,
                "_registerStopSignals",
                side_effect=_setStopEvent,
            ),
        ):
            await opnet_server_local_main.async_runServer(args)

        dbCtor.assert_called_once_with()
        createEngine.assert_called_once()
        # The dialect must come from the fixture, not a literal in main.
        fakeDb.getSqlAlchemyDialectUrl.assert_called_once_with()
        self.assertEqual(createEngine.call_args.args[0], "cockroachdb+asyncpg://")
        self.assertIs(createEngine.call_args.kwargs["async_creator"], fakeDb.async_getAsyncPgConn)
        self.assertTrue(createEngine.call_args.kwargs["pool_pre_ping"])
        self.assertIs(createEngine.call_args.kwargs["poolclass"], NullPool)
        sessionMakerCtor.assert_called_once_with(
            fakeEngine,
            expire_on_commit=False,
            class_=opnet_server_local_main.AsyncSession,
        )
        pluginCtor.assert_called_once_with()
        collectionCtor.assert_called_once_with(
            cluster_id=uuid.UUID(clusterId),
            usecase="OPERATORS",
            plugin=fakePlugin,
            node_session_maker=fakeSessionMaker,
        )
        fakeControllerCollection.async_close.assert_awaited_once_with()
        fakeEngine.dispose.assert_awaited_once_with()
        fakeDb.tearDown.assert_called_once_with()

    async def test_asyncRunServerUsesDefaultUsecase(self) -> None:
        args = argparse.Namespace(cluster_id=str(uuid.uuid4()), usecase=None)
        fakeControllerCollection = MagicMock()
        fakeControllerCollection.async_close = AsyncMock()
        fakeEngine = MagicMock()
        fakeEngine.dispose = AsyncMock()

        def _setStopEvent(stopEvent) -> None:
            stopEvent.set()

        with (
            patch.object(opnet_server_local_main, "InmemoryDevClusterFlowDb", return_value=MagicMock()),
            patch.object(opnet_server_local_main, "create_async_engine", return_value=fakeEngine),
            patch.object(opnet_server_local_main, "async_sessionmaker", return_value=MagicMock()),
            patch.object(opnet_server_local_main, "InMemoryOpNetControllerPlugin", return_value=MagicMock()),
            patch.object(
                opnet_server_local_main,
                "OpNetControllerCollection",
                return_value=fakeControllerCollection,
            ) as collectionCtor,
            patch.object(opnet_server_local_main, "_registerStopSignals", side_effect=_setStopEvent),
        ):
            await opnet_server_local_main.async_runServer(args)

        self.assertEqual(collectionCtor.call_args.kwargs["usecase"], "OPERATORS")

    def test_mainDispatchesToAsyncioRun(self) -> None:
        clusterId = str(uuid.uuid4())
        with patch("asyncio.run") as asyncioRun:
            opnet_server_local_main.main(["--cluster-id", clusterId])
        asyncioRun.assert_called_once()


if __name__ == "__main__":
    unittest.main()
