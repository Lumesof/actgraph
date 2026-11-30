import os
import sys
import types
import unittest
from unittest.mock import patch

from lumecode.base.python.sqldb.live_db_loader import (
    LiveDbLoadError,
    LiveDbSchemaMismatchError,
    loadLiveDb,
)


class LiveDbLoaderTest(unittest.TestCase):
    _importPathEnvVar = "TEST_LIVE_DB_IMPORT_PATH"

    def _module(
        self,
        name: str,
        *,
        schema: object = "user_db",
        factory: object | None = None,
    ) -> types.ModuleType:
        module = types.ModuleType(name)
        module.SCHEMA_NAME = schema
        if factory is not None:
            module.createConnectionInfo = factory
        return module

    def test_loadLiveDbReturnsFactoryObject(self) -> None:
        observed: dict[str, object] = {}

        def createConnectionInfo(**kwargs: object) -> object:
            observed.update(kwargs)
            return "connection-info"

        moduleName = "tests.fake_user_db"
        module = self._module(moduleName, factory=createConnectionInfo)
        with (
            patch.dict(sys.modules, {moduleName: module}),
            patch.dict(
                os.environ,
                {self._importPathEnvVar: moduleName},
                clear=False,
            ),
        ):
            result = loadLiveDb(
                expectedSchema="user_db",
                importPathEnvVar=self._importPathEnvVar,
                accessToken="token",
            )

        self.assertEqual(result, "connection-info")
        self.assertEqual(observed, {"accessToken": "token"})

    def test_loadLiveDbAcceptsDirectImportPath(self) -> None:
        moduleName = "tests.direct_user_db"
        module = self._module(
            moduleName,
            factory=lambda: "connection-info",
        )
        with (
            patch.dict(sys.modules, {moduleName: module}),
            patch.dict(os.environ, {}, clear=True),
        ):
            result = loadLiveDb(
                expectedSchema="user_db",
                importPath=moduleName,
            )

        self.assertEqual(result, "connection-info")

    def test_loadLiveDbRequiresExactlyOneImportPathSource(self) -> None:
        with self.assertRaisesRegex(ValueError, "exactly one"):
            loadLiveDb(expectedSchema="user_db")
        with self.assertRaisesRegex(ValueError, "exactly one"):
            loadLiveDb(
                expectedSchema="user_db",
                importPathEnvVar=self._importPathEnvVar,
                importPath="tests.direct_user_db",
            )

    def test_loadLiveDbRejectsMissingEnvironmentVariable(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(
                LiveDbLoadError,
                self._importPathEnvVar,
            ):
                loadLiveDb(
                    expectedSchema="user_db",
                    importPathEnvVar=self._importPathEnvVar,
                )

    def test_loadLiveDbRejectsEmptyEnvironmentVariable(self) -> None:
        with patch.dict(
            os.environ,
            {self._importPathEnvVar: "  "},
            clear=True,
        ):
            with self.assertRaises(LiveDbLoadError):
                loadLiveDb(
                    expectedSchema="user_db",
                    importPathEnvVar=self._importPathEnvVar,
                )

    def test_loadLiveDbRejectsInvalidArguments(self) -> None:
        with self.assertRaises(ValueError):
            loadLiveDb(
                expectedSchema="User-Db",
                importPathEnvVar=self._importPathEnvVar,
            )
        with self.assertRaises(ValueError):
            loadLiveDb(
                expectedSchema="user_db",
                importPathEnvVar="bad-name",
            )
        with self.assertRaises(ValueError):
            loadLiveDb(
                expectedSchema="user_db",
                importPath="  ",
            )

    def test_loadLiveDbRejectsMissingModule(self) -> None:
        with patch.dict(
            os.environ,
            {self._importPathEnvVar: "does.not.exist"},
            clear=True,
        ):
            with self.assertRaisesRegex(LiveDbLoadError, "does.not.exist"):
                loadLiveDb(
                    expectedSchema="user_db",
                    importPathEnvVar=self._importPathEnvVar,
                )

        with self.assertRaisesRegex(LiveDbLoadError, "importPath argument"):
            loadLiveDb(
                expectedSchema="user_db",
                importPath="does.not.exist",
            )

    def test_loadLiveDbRejectsMissingSchema(self) -> None:
        moduleName = "tests.no_schema"
        module = types.ModuleType(moduleName)
        module.createConnectionInfo = lambda: object()
        with (
            patch.dict(sys.modules, {moduleName: module}),
            patch.dict(
                os.environ,
                {self._importPathEnvVar: moduleName},
                clear=True,
            ),
        ):
            with self.assertRaisesRegex(LiveDbLoadError, "SCHEMA_NAME"):
                loadLiveDb(
                    expectedSchema="user_db",
                    importPathEnvVar=self._importPathEnvVar,
                )

    def test_loadLiveDbRejectsSchemaMismatchBeforeFactory(self) -> None:
        factoryCalled = False

        def createConnectionInfo() -> object:
            nonlocal factoryCalled
            factoryCalled = True
            return object()

        moduleName = "tests.wrong_schema"
        module = self._module(
            moduleName,
            schema="audit",
            factory=createConnectionInfo,
        )
        with (
            patch.dict(sys.modules, {moduleName: module}),
            patch.dict(
                os.environ,
                {self._importPathEnvVar: moduleName},
                clear=True,
            ),
        ):
            with self.assertRaises(LiveDbSchemaMismatchError):
                loadLiveDb(
                    expectedSchema="user_db",
                    importPathEnvVar=self._importPathEnvVar,
                )

        self.assertFalse(factoryCalled)

    def test_loadLiveDbRejectsMissingFactory(self) -> None:
        moduleName = "tests.no_factory"
        module = self._module(moduleName)
        with (
            patch.dict(sys.modules, {moduleName: module}),
            patch.dict(
                os.environ,
                {self._importPathEnvVar: moduleName},
                clear=True,
            ),
        ):
            with self.assertRaisesRegex(
                LiveDbLoadError,
                "createConnectionInfo",
            ):
                loadLiveDb(
                    expectedSchema="user_db",
                    importPathEnvVar=self._importPathEnvVar,
                )


if __name__ == "__main__":
    unittest.main()
