"""The local state store against real SQLite files in a throwaway directory.

Nothing is stubbed: every test opens `lumectl.db` with the real `sqlite3`
module under a temporary config directory, checks the real file modes, and
drives concurrency with a second real connection to the same file.
"""

from __future__ import annotations

import logging
import os
import sqlite3
import stat
import tempfile
import threading
import unittest
import uuid
from pathlib import Path

from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.local_state.local_state import (
    AccountRow,
    ClusterNameConflictError,
    LocalStateBusyError,
    LocalStateError,
    LocalStateStore,
    ShapeRow,
    UnknownSchemaVersionError,
)

logger = logging.getLogger(__name__)

_CLUSTER_UUID = "11111111-1111-4111-8111-111111111111"
_OTHER_CLUSTER_UUID = "22222222-2222-4222-8222-222222222222"
_TABLES = {
    "tab_accounts",
    "tab_clusters",
    "tab_cluster_shapes",
}
_PROVISION_INPUTS = {"region": "us-central1", "projectId": "example-project"}
_DEPLOY_INPUTS = {"imageTag": "v1", "executorReplicas": 2}
# A wait no passing test ever reaches; it only stops a broken test hanging.
_HANG_GUARD_SECONDS = 120


def _mode(path: Path) -> int:
    return stat.S_IMODE(os.stat(path).st_mode)


def _rawConnect(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(str(path), isolation_level=None, timeout=0)


def _tables(path: Path) -> set[str]:
    connection = _rawConnect(path)
    try:
        rows = connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()
    finally:
        connection.close()
    return {row[0] for row in rows}


def _userVersion(path: Path) -> int:
    connection = _rawConnect(path)
    try:
        return connection.execute("PRAGMA user_version").fetchone()[0]
    finally:
        connection.close()


_PRODUCTION = "lumesof.dev"
_STAGING = "lumesof-staging.dev"


def _signIn(
    store: LocalStateStore,
    *,
    accountId: str = "user-a",
    devDomain: str = _PRODUCTION,
    cookie: str = "cookie-secret-1",
    email: str = "a@example.com",
    now: int = 100,
) -> AccountRow:
    return store.upsertActiveAccount(
        accountId=accountId,
        devDomain=devDomain,
        authUrl=f"https://auth.api.{devDomain}",
        displayEmail=email,
        cookieName="lumesof_session",
        sessionCookie=cookie,
        expiresAtUnix=1_900_000_000,
        now=now,
    )


class _TempDirTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="local_state_test_")
        self.addCleanup(tmp.cleanup)
        self._root = Path(tmp.name)
        self._dir = self._root / "config"

    def _open(self, **kwargs: object) -> LocalStateStore:
        store = LocalStateStore.open(self._dir, **kwargs)
        self.addCleanup(store.close)
        return store

    def _upsert(
        self,
        store: LocalStateStore,
        *,
        clusterUuid: str = _CLUSTER_UUID,
        clusterName: str = "dev",
        provider: str = "local",
        now: int = 100,
        clusterApiUrl: str = "http://127.0.0.1:8080",
        provisionInputs: dict | None = None,
        deployInputs: dict | None = None,
    ) -> local_state.ClusterRow:
        return store.upsertClusterForDeploy(
            clusterUuid=clusterUuid,
            clusterName=clusterName,
            provider=provider,
            kubeContext="minikube",
            namespace="lumesof",
            clusterApiUrl=clusterApiUrl,
            serviceIdentityAuthority="https://sim.example.com",
            provisionInputs=_PROVISION_INPUTS if provisionInputs is None else provisionInputs,
            deployInputs=_DEPLOY_INPUTS if deployInputs is None else deployInputs,
            now=now,
        )


class OpenTest(_TempDirTest):
    def test_openCreatesPrivateDirectoryAndFile(self) -> None:
        previous = os.umask(0)
        try:
            with LocalStateStore.open(self._dir) as store:
                path = store.path
        finally:
            os.umask(previous)

        self.assertEqual(path, self._dir / local_state.DATABASE_FILE_NAME)
        self.assertEqual(_mode(self._dir), 0o700)
        self.assertEqual(_mode(path), 0o600)

    def test_openLeavesExistingFileModeAlone(self) -> None:
        self._dir.mkdir(mode=0o700)
        path = self._dir / local_state.DATABASE_FILE_NAME
        path.touch()
        os.chmod(path, 0o644)

        with LocalStateStore.open(self._dir):
            pass

        self.assertEqual(_mode(path), 0o644)

    def test_openRefusesANonDirectory(self) -> None:
        self._dir.write_text("not a directory")

        with self.assertRaises(LocalStateError) as caught:
            LocalStateStore.open(self._dir)

        self.assertIn(str(self._dir), str(caught.exception))

    def test_openRefusesADanglingSymlinkAndCreatesNoTarget(self) -> None:
        """SQLite must never create the file: `_ensureFile` sees the dangling
        link as existing, and a create-capable open would follow it and make
        the target with the umask's mode."""
        self._dir.mkdir(mode=0o700)
        target = self._root / "elsewhere.db"
        (self._dir / local_state.DATABASE_FILE_NAME).symlink_to(target)

        with self.assertRaises(LocalStateError) as caught:
            LocalStateStore.open(self._dir)

        self.assertIn(local_state.DATABASE_FILE_NAME, str(caught.exception))
        self.assertFalse(os.path.lexists(target))

    def test_openHandlesAPathNeedingUriQuoting(self) -> None:
        directory = self._root / "with space?and#hash%"

        with LocalStateStore.open(directory) as store:
            _signIn(store)
        with LocalStateStore.open(directory) as store:
            self.assertEqual(store.readActiveAccount(_PRODUCTION).accountId, "user-a")

        self.assertEqual(
            sorted(os.listdir(directory)), [local_state.DATABASE_FILE_NAME]
        )

    def test_configDirFollowsEnvironment(self) -> None:
        self.assertEqual(
            local_state.configDir({local_state.CONFIG_DIR_ENV_VAR: str(self._dir)}),
            self._dir,
        )
        self.assertEqual(
            local_state.configDir({local_state.CONFIG_DIR_ENV_VAR: "  "}),
            local_state.DEFAULT_CONFIG_DIR.expanduser(),
        )


class SchemaTest(_TempDirTest):
    def test_freshDatabaseReachesSchemaVersion(self) -> None:
        with LocalStateStore.open(self._dir) as store:
            path = store.path

        self.assertEqual(_userVersion(path), local_state.SCHEMA_VERSION)
        self.assertEqual(_tables(path), _TABLES)

    def test_reopenIsANoOpAndKeepsRows(self) -> None:
        with LocalStateStore.open(self._dir) as store:
            written = _signIn(store)
            path = store.path

        with LocalStateStore.open(self._dir) as store:
            self.assertEqual(store.readActiveAccount(_PRODUCTION), written)

        self.assertEqual(_userVersion(path), local_state.SCHEMA_VERSION)
        self.assertEqual(_tables(path), _TABLES)

    def test_unknownSchemaVersionIsRefusedAndChangesNothing(self) -> None:
        with LocalStateStore.open(self._dir) as store:
            path = store.path
        newer = local_state.SCHEMA_VERSION + 1
        connection = _rawConnect(path)
        connection.execute(f"PRAGMA user_version={newer}")
        connection.close()

        with self.assertRaises(UnknownSchemaVersionError) as caught:
            LocalStateStore.open(self._dir)

        self.assertEqual(caught.exception.found, newer)
        self.assertEqual(caught.exception.known, local_state.SCHEMA_VERSION)
        self.assertIn(str(path), str(caught.exception))
        self.assertEqual(_userVersion(path), newer)
        self.assertEqual(_tables(path), _TABLES)

    def test_unknownSchemaVersionOnEmptyFileCreatesNoTables(self) -> None:
        self._dir.mkdir(mode=0o700)
        path = self._dir / local_state.DATABASE_FILE_NAME
        connection = _rawConnect(path)
        connection.execute(f"PRAGMA user_version={local_state.SCHEMA_VERSION + 1}")
        connection.close()

        with self.assertRaises(UnknownSchemaVersionError):
            LocalStateStore.open(self._dir)

        self.assertEqual(_tables(path), set())

    def test_interruptedSchemaSetupIsRolledBackWhole(self) -> None:
        """A version-0 file already holding `tab_clusters` -- what a setup that
        ran its steps outside one transaction and died part-way would leave --
        fails the step, and nothing the step created before `tab_clusters`
        survives: the schema steps are one transaction."""
        self._dir.mkdir(mode=0o700)
        path = self._dir / local_state.DATABASE_FILE_NAME
        connection = _rawConnect(path)
        connection.execute("CREATE TABLE tab_clusters (stray INTEGER)")
        connection.close()

        with self.assertRaises(LocalStateError) as caught:
            LocalStateStore.open(self._dir)

        self.assertIn("tab_clusters", str(caught.exception))
        self.assertEqual(_userVersion(path), 0)
        self.assertEqual(_tables(path), {"tab_clusters"})


class AccountKindTest(_TempDirTest):
    """Schema version 2: an account's `kind` and a workload's `credential_config`."""

    def _versionOneDatabase(self) -> Path:
        """A file exactly as a version-1 lumectl left it, with one signed-in user."""
        self._dir.mkdir(mode=0o700)
        path = self._dir / local_state.DATABASE_FILE_NAME
        connection = _rawConnect(path)
        try:
            for statement in local_state._SCHEMA_STEPS[0]:
                connection.execute(statement)
            connection.execute(
                "INSERT INTO tab_accounts (account_id, dev_domain, auth_url, display_email, "
                "cookie_name, session_cookie, expires_at_unix, is_active, created_at) "
                "VALUES ('user-a', 'lumesof.dev', 'https://auth.api.lumesof.dev', "
                "'a@example.com', 'lumesof_session', 'cookie-secret-1', 1900000000, 1, 100)"
            )
            connection.execute("PRAGMA user_version=1")
        finally:
            connection.close()
        return path

    def test_aVersionOneDatabaseUpgradesAndItsAccountsAreUsers(self) -> None:
        path = self._versionOneDatabase()
        self.assertEqual(_userVersion(path), 1)

        store = self._open()

        self.assertEqual(_userVersion(path), local_state.SCHEMA_VERSION)
        self.assertEqual(local_state.SCHEMA_VERSION, 2)
        row = store.readActiveAccount(_PRODUCTION)
        self.assertEqual(row.accountId, "user-a")
        self.assertEqual(row.sessionCookie, "cookie-secret-1")
        self.assertEqual(row.kind, local_state.ACCOUNT_KIND_USER)
        self.assertIsNone(row.credentialConfig)
        self.assertEqual([listed.kind for listed in store.listAccounts()], ["user"])
        # The upgraded table takes a workload sign-in beside the user's.
        store.upsertActiveAccount(
            accountId="service:6f1d2c3b-4a5e-4f60-8172-839405a6b7c8",
            devDomain=_PRODUCTION,
            authUrl="",
            displayEmail="ci@org-workloads.lumesof.dev",
            cookieName="",
            sessionCookie="",
            expiresAtUnix=0,
            now=200,
            kind=local_state.ACCOUNT_KIND_WORKLOAD_KEY,
            credentialConfig={"key_file": "/keys/ci.json"},
        )
        self.assertEqual(
            [(listed.accountId, listed.kind, listed.isActive) for listed in store.listAccounts()],
            [
                ("service:6f1d2c3b-4a5e-4f60-8172-839405a6b7c8", "workload_key", True),
                ("user-a", "user", False),
            ],
        )

    def test_aWorkloadAccountKeepsItsKindAndConfiguration(self) -> None:
        store = self._open()
        config = {
            "type": "external_account",
            "credential_source": {"url": "http://127.0.0.1:1/token", "headers": {"X": "secret"}},
        }
        written = store.upsertActiveAccount(
            accountId="service:abc",
            devDomain=_STAGING,
            authUrl="",
            displayEmail="ci@org-workloads.lumesof.dev",
            cookieName="",
            sessionCookie="",
            expiresAtUnix=0,
            now=100,
            kind=local_state.ACCOUNT_KIND_WORKLOAD_FEDERATED,
            credentialConfig=config,
        )
        self.assertEqual(written.kind, "workload_federated")
        self.assertEqual(written.credentialConfig, config)
        self.assertEqual(store.readActiveAccount(_STAGING), written)
        # A `url` source's headers can carry a secret: never in the repr.
        self.assertNotIn("secret", repr(written))
        # Signing in as a user under the same id replaces the workload's credential.
        user = store.upsertActiveAccount(
            accountId="service:abc",
            devDomain=_STAGING,
            authUrl="https://auth.api.lumesof-staging.dev",
            displayEmail="a@example.com",
            cookieName="lumesof_session",
            sessionCookie="cookie",
            expiresAtUnix=1_900_000_000,
            now=200,
        )
        self.assertEqual(user.kind, "user")
        self.assertIsNone(user.credentialConfig)

    def test_aKindAndConfigurationThatDoNotAgreeAreRefused(self) -> None:
        store = self._open()
        common = dict(
            accountId="x",
            devDomain=_PRODUCTION,
            authUrl="",
            displayEmail="x",
            cookieName="",
            sessionCookie="",
            expiresAtUnix=0,
            now=1,
        )
        for kind, config in (
            ("robot", {"key_file": "/k"}),
            ("workload_key", None),
            ("user", {"key_file": "/k"}),
        ):
            with self.subTest(kind=kind, config=config):
                with self.assertRaises(ValueError):
                    store.upsertActiveAccount(kind=kind, credentialConfig=config, **common)
        self.assertEqual(store.listAccounts(), [])
        # The column's own CHECK refuses a kind written past the store.
        connection = _rawConnect(self._dir / local_state.DATABASE_FILE_NAME)
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    "INSERT INTO tab_accounts (account_id, dev_domain, auth_url, display_email, "
                    "cookie_name, session_cookie, expires_at_unix, is_active, created_at, kind) "
                    "VALUES ('y', 'd', '', '', '', '', 0, 0, 0, 'robot')"
                )
        finally:
            connection.close()


class AccountTest(_TempDirTest):
    def test_signInWriteReadUpdateDelete(self) -> None:
        store = self._open()
        self.assertIsNone(store.readActiveAccount(_PRODUCTION))

        first = _signIn(store, now=100)
        self.assertEqual(
            first,
            AccountRow(
                accountId="user-a",
                devDomain=_PRODUCTION,
                authUrl="https://auth.api.lumesof.dev",
                displayEmail="a@example.com",
                cookieName="lumesof_session",
                sessionCookie="cookie-secret-1",
                expiresAtUnix=1_900_000_000,
                isActive=True,
                createdAt=100,
            ),
        )
        self.assertEqual(store.readActiveAccount(_PRODUCTION), first)

        again = _signIn(store, cookie="cookie-secret-2", email="a2@example.com", now=200)
        self.assertEqual(again.sessionCookie, "cookie-secret-2")
        self.assertEqual(again.displayEmail, "a2@example.com")
        self.assertEqual(again.createdAt, 100)
        self.assertEqual(store.readActiveAccount(_PRODUCTION), again)

        self.assertTrue(store.deleteAccount("user-a"))
        self.assertIsNone(store.readActiveAccount(_PRODUCTION))
        self.assertFalse(store.deleteAccount("user-a"))

    def test_secondActivationDeactivatesOnlyItsDevDomainsFirst(self) -> None:
        store = self._open()
        _signIn(store, accountId="prod-a", cookie="cookie-pa")
        _signIn(store, accountId="stage-a", devDomain=_STAGING, cookie="cookie-sa")
        _signIn(store, accountId="prod-b", cookie="cookie-pb", email="b@example.com")

        self.assertEqual(store.readActiveAccount(_PRODUCTION).accountId, "prod-b")
        self.assertEqual(store.readActiveAccount(_STAGING).accountId, "stage-a")
        self.assertEqual(
            self._accountRows(store),
            [
                ("prod-a", _PRODUCTION, 0, "cookie-pa"),
                ("prod-b", _PRODUCTION, 1, "cookie-pb"),
                ("stage-a", _STAGING, 1, "cookie-sa"),
            ],
        )

        _signIn(store, accountId="prod-a", cookie="cookie-pa2")
        self.assertEqual(store.readActiveAccount(_PRODUCTION).accountId, "prod-a")
        self.assertEqual(store.readActiveAccount(_STAGING).accountId, "stage-a")

    def test_listAccountsReturnsEveryDevDomainActiveFirst(self) -> None:
        store = self._open()
        self.assertEqual(store.listAccounts(), [])
        _signIn(store, accountId="stage-a", devDomain=_STAGING, cookie="cookie-sa")
        _signIn(store, accountId="prod-a", cookie="cookie-pa", email="a@example.com")
        _signIn(store, accountId="prod-b", cookie="cookie-pb", email="b@example.com")

        self.assertEqual(
            [(row.devDomain, row.accountId, row.isActive) for row in store.listAccounts()],
            [
                (_STAGING, "stage-a", True),
                (_PRODUCTION, "prod-b", True),
                (_PRODUCTION, "prod-a", False),
            ],
        )

    def test_listAccountsNeverReadsTheCookie(self) -> None:
        store = self._open()
        _signIn(store, accountId="prod-a", cookie="cookie-pa")
        read: list[str] = []

        def _authorize(action: int, table: str | None, column: str | None, *_: object) -> int:
            # Refuse any read of the cookie's column, as SQLite enforces it.
            if action == sqlite3.SQLITE_READ and table == "tab_accounts":
                read.append(column)
                if column == "session_cookie":
                    return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        store._connection.set_authorizer(_authorize)
        self.addCleanup(store._connection.set_authorizer, None)
        listed = store.listAccounts()
        logger.info(f"tab_accounts columns read: {read}")

        self.assertEqual([(row.accountId, row.isActive) for row in listed], [("prod-a", True)])
        self.assertNotIn("session_cookie", read)
        self.assertFalse(hasattr(listed[0], "sessionCookie"))

    def test_stagingAndProductionAreActiveAtOnce(self) -> None:
        store = self._open()
        production = _signIn(store, accountId="prod-a")
        staging = _signIn(store, accountId="stage-a", devDomain=_STAGING)

        self.assertEqual(store.readActiveAccount(_PRODUCTION), production)
        self.assertEqual(store.readActiveAccount(_STAGING), staging)
        self.assertEqual(staging.authUrl, "https://auth.api.lumesof-staging.dev")
        self.assertIsNone(store.readActiveAccount("example.dev"))

        self.assertTrue(store.deleteAccount("stage-a"))
        self.assertIsNone(store.readActiveAccount(_STAGING))
        self.assertEqual(store.readActiveAccount(_PRODUCTION), production)

    def test_aSecondActiveRowInOneDevDomainViolatesTheIndex(self) -> None:
        store = self._open()
        _signIn(store, accountId="user-a")
        connection = _rawConnect(store.path)
        self.addCleanup(connection.close)
        insert = (
            "INSERT INTO tab_accounts (account_id, dev_domain, auth_url, display_email, "
            "cookie_name, session_cookie, expires_at_unix, is_active, created_at) "
            "VALUES (?, ?, 'u', 'b@example.com', 'n', 'c', 1, 1, 1)"
        )

        with self.assertRaises(sqlite3.IntegrityError):
            connection.execute(insert, ("user-b", _PRODUCTION))
        connection.execute(insert, ("user-c", _STAGING))

        self.assertEqual(store.readActiveAccount(_PRODUCTION).accountId, "user-a")
        self.assertEqual(store.readActiveAccount(_STAGING).accountId, "user-c")

    def _accountRows(self, store: LocalStateStore) -> list[tuple]:
        connection = _rawConnect(store.path)
        try:
            return connection.execute(
                "SELECT account_id, dev_domain, is_active, session_cookie "
                "FROM tab_accounts ORDER BY account_id"
            ).fetchall()
        finally:
            connection.close()

    def test_accountReprOmitsCookie(self) -> None:
        store = self._open()
        text = repr(_signIn(store, cookie="cookie-secret-1"))

        self.assertNotIn("cookie-secret-1", text)
        self.assertIn("a@example.com", text)


class ClusterTest(_TempDirTest):
    def test_upsertThenMarkDeployedThenUpdate(self) -> None:
        store = self._open()

        first = self._upsert(
            store, clusterUuid=_CLUSTER_UUID.replace("-", "").upper(), now=100
        )
        self.assertEqual(first.clusterUuid, _CLUSTER_UUID)
        self.assertEqual(first.clusterName, "dev")
        self.assertEqual(first.provisionInputs, _PROVISION_INPUTS)
        self.assertEqual(first.deployInputs, _DEPLOY_INPUTS)
        self.assertIsNone(first.deployedAt)
        self.assertEqual(first.createdAt, 100)

        store.markClusterDeployed(_CLUSTER_UUID, 200)
        self.assertEqual(store.getClusterByUuid(_CLUSTER_UUID).deployedAt, 200)

        second = self._upsert(
            store,
            now=300,
            clusterApiUrl="http://127.0.0.1:9090",
            deployInputs={"imageTag": "v2"},
        )
        self.assertEqual(second.clusterApiUrl, "http://127.0.0.1:9090")
        self.assertEqual(second.deployInputs, {"imageTag": "v2"})
        self.assertEqual(second.createdAt, 100)
        self.assertEqual(second.deployedAt, 200)
        self.assertEqual(store.findClusters(nameOrUuid="dev"), [second])

    def test_redeployUpsertKeepsShapeAndFixedToken(self) -> None:
        store = self._open()
        self._upsert(store, now=100)
        store.insertShapeIfAbsent(
            ShapeRow(shapeHash="h1", name="small", canonicalDocument="{}", createdAt=10)
        )
        store.setClusterShape(_CLUSTER_UUID, "small", "h1")
        store.writeFixedCapabilityToken(_CLUSTER_UUID, "fixed-token")

        again = self._upsert(store, now=300, clusterApiUrl="http://127.0.0.1:9090")

        self.assertEqual((again.shapeName, again.shapeHash), ("small", "h1"))
        self.assertEqual(store.readFixedCapabilityToken(_CLUSTER_UUID), "fixed-token")

    def test_inputsAreStoredCanonical(self) -> None:
        store = self._open()
        self._upsert(store, deployInputs={"b": 1, "a": {"y": True, "x": None}})
        store.updateDeployInputs(_CLUSTER_UUID.upper(), {"z": "1", "c": [2, 1]})

        connection = _rawConnect(store.path)
        try:
            row = connection.execute(
                "SELECT provision_inputs, deploy_inputs FROM tab_clusters"
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(
            row, ('{"projectId":"example-project","region":"us-central1"}', '{"c":[2,1],"z":"1"}')
        )
        self.assertEqual(
            store.getClusterByUuid(_CLUSTER_UUID).deployInputs, {"z": "1", "c": [2, 1]}
        )

    def test_inputsThatAreNotAJsonObjectAreRefused(self) -> None:
        store = self._open()
        self._upsert(store)

        for bad in (["not", "an", "object"], {"when": object()}, {"x": float("nan")}):
            with self.subTest(bad=repr(bad)):
                with self.assertRaises(ValueError):
                    store.updateDeployInputs(_CLUSTER_UUID, bad)
                with self.assertRaises(ValueError):
                    self._upsert(store, provisionInputs=bad)
        self.assertEqual(store.getClusterByUuid(_CLUSTER_UUID).deployInputs, _DEPLOY_INPUTS)

    def test_updateDeployInputsForMissingClusterIsRefused(self) -> None:
        store = self._open()

        with self.assertRaises(LocalStateError):
            store.updateDeployInputs(_CLUSTER_UUID, {})

    def test_unknownProviderIsRefused(self) -> None:
        store = self._open()

        with self.assertRaises(LocalStateError):
            self._upsert(store, provider="lumesof")

        self.assertEqual(store.listClusters(), [])

    def test_sameNameOnTwoProvidersIsAllowed(self) -> None:
        store = self._open()
        local = self._upsert(store, clusterUuid=_CLUSTER_UUID, provider="local")
        gke = self._upsert(store, clusterUuid=_OTHER_CLUSTER_UUID, provider="gke")

        self.assertEqual(store.listClusters(), [gke, local])

    def test_sameNameAndProviderOnAnotherUuidIsRefused(self) -> None:
        store = self._open()
        self._upsert(store, clusterUuid=_CLUSTER_UUID, clusterName="dev")

        with self.assertRaises(ClusterNameConflictError) as caught:
            self._upsert(store, clusterUuid=_OTHER_CLUSTER_UUID, clusterName="dev")

        self.assertEqual(caught.exception.name, "dev")
        self.assertEqual(caught.exception.provider, "local")
        self.assertEqual(caught.exception.existingClusterUuid, _CLUSTER_UUID)
        self.assertEqual(caught.exception.requestedClusterUuid, _OTHER_CLUSTER_UUID)
        self.assertIn(_CLUSTER_UUID, str(caught.exception))
        self.assertIn(_OTHER_CLUSTER_UUID, str(caught.exception))
        self.assertIsNone(store.getClusterByUuid(_OTHER_CLUSTER_UUID))

    def test_findClustersByNameAndByUuid(self) -> None:
        store = self._open()
        local = self._upsert(store, clusterUuid=_CLUSTER_UUID, provider="local")
        gke = self._upsert(store, clusterUuid=_OTHER_CLUSTER_UUID, provider="gke")

        self.assertEqual(store.findClusters(nameOrUuid="dev"), [gke, local])
        self.assertEqual(store.findClusters(nameOrUuid="dev", provider="local"), [local])
        self.assertEqual(store.findClusters(nameOrUuid="dev", provider="kubeconfig"), [])
        self.assertEqual(store.findClusters(nameOrUuid=_CLUSTER_UUID.upper()), [local])
        self.assertEqual(
            store.findClusters(nameOrUuid=_OTHER_CLUSTER_UUID, provider="gke"), [gke]
        )
        self.assertEqual(
            store.findClusters(nameOrUuid=_OTHER_CLUSTER_UUID, provider="local"), []
        )
        self.assertEqual(store.findClusters(nameOrUuid="nope"), [])

    def test_findClustersMatchesANameThatIsAnotherClustersUuid(self) -> None:
        store = self._open()
        byUuid = self._upsert(store, clusterUuid=_CLUSTER_UUID, clusterName="dev")
        byName = self._upsert(
            store, clusterUuid=_OTHER_CLUSTER_UUID, clusterName=_CLUSTER_UUID
        )

        self.assertEqual(store.findClusters(nameOrUuid=_CLUSTER_UUID), [byName, byUuid])

    def test_deleteClusterRemovesRowAndToken(self) -> None:
        store = self._open()
        self._upsert(store)
        store.writeFixedCapabilityToken(_CLUSTER_UUID, "fixed-token")

        self.assertTrue(store.deleteCluster(_CLUSTER_UUID.upper()))

        self.assertIsNone(store.getClusterByUuid(_CLUSTER_UUID))
        self.assertIsNone(store.readFixedCapabilityToken(_CLUSTER_UUID))
        self.assertFalse(store.deleteCluster(_CLUSTER_UUID))

    def test_markClusterDeployedWithInputsSetsBothInOneWrite(self) -> None:
        store = self._open()
        self._upsert(store, now=100)

        store.markClusterDeployed(_CLUSTER_UUID.upper(), 200, deployInputs={"imageTag": "v2"})

        row = store.getClusterByUuid(_CLUSTER_UUID)
        self.assertEqual((row.deployedAt, row.deployInputs), (200, {"imageTag": "v2"}))
        self.assertEqual(row.provisionInputs, _PROVISION_INPUTS)

    def test_markClusterDeployedWithInputsThatAreNotAnObjectChangesNothing(self) -> None:
        store = self._open()
        self._upsert(store, now=100)

        with self.assertRaises(ValueError):
            store.markClusterDeployed(_CLUSTER_UUID, 200, deployInputs=["not", "an", "object"])

        row = store.getClusterByUuid(_CLUSTER_UUID)
        self.assertEqual((row.deployedAt, row.deployInputs), (None, _DEPLOY_INPUTS))

    def test_nonUuidClusterUuidIsAValueError(self) -> None:
        store = self._open()

        with self.assertRaises(ValueError):
            store.getClusterByUuid("not-a-uuid")
        with self.assertRaises(ValueError):
            store.deleteCluster("not-a-uuid")

    def test_canonicalClusterUuid(self) -> None:
        for spelling in (
            _CLUSTER_UUID,
            _CLUSTER_UUID.replace("-", ""),
            _CLUSTER_UUID.upper(),
            "{" + _CLUSTER_UUID + "}",
            f"  {_CLUSTER_UUID}  ",
        ):
            self.assertEqual(local_state.canonicalClusterUuid(spelling), _CLUSTER_UUID)
        self.assertEqual(
            local_state.canonicalClusterUuid(str(uuid.UUID(_CLUSTER_UUID))), _CLUSTER_UUID
        )

        with self.assertRaises(ValueError) as caught:
            local_state.canonicalClusterUuid("not-a-cluster-id")
        self.assertIn("not-a-cluster-id", str(caught.exception))


class FixedTokenTest(_TempDirTest):
    def test_tokenForMissingClusterIsRefused(self) -> None:
        store = self._open()

        with self.assertRaises(LocalStateError):
            store.writeFixedCapabilityToken(_CLUSTER_UUID, "fixed-token")

        self.assertIsNone(store.readFixedCapabilityToken(_CLUSTER_UUID))

    def test_tokenWriteReadOverwrite(self) -> None:
        store = self._open()
        self._upsert(store)
        self.assertIsNone(store.readFixedCapabilityToken(_CLUSTER_UUID))

        store.writeFixedCapabilityToken(_CLUSTER_UUID, "fixed-token-1")
        self.assertEqual(store.readFixedCapabilityToken(_CLUSTER_UUID.upper()), "fixed-token-1")

        store.writeFixedCapabilityToken(_CLUSTER_UUID, "fixed-token-2")
        self.assertEqual(store.readFixedCapabilityToken(_CLUSTER_UUID), "fixed-token-2")

    def test_tokenIsAbsentFromClusterRows(self) -> None:
        store = self._open()
        self._upsert(store)
        store.writeFixedCapabilityToken(_CLUSTER_UUID, "fixed-token-secret")

        for row in (
            store.getClusterByUuid(_CLUSTER_UUID),
            *store.listClusters(),
            *store.findClusters(nameOrUuid="dev"),
            self._upsert(store, now=200),
        ):
            self.assertNotIn("fixed-token-secret", repr(row))
            self.assertNotIn("fixed-token-secret", str(vars(row)))


class ShapeTest(_TempDirTest):
    def test_insertIfAbsentKeepsFirstRow(self) -> None:
        store = self._open()
        first = ShapeRow(shapeHash="h1", name="small", canonicalDocument="{}", createdAt=10)

        self.assertTrue(store.insertShapeIfAbsent(first))
        self.assertFalse(
            store.insertShapeIfAbsent(
                ShapeRow(shapeHash="h1", name="other", canonicalDocument="{\"x\":1}", createdAt=20)
            )
        )

        self.assertEqual(store.getShape("h1"), first)
        self.assertIsNone(store.getShape("h2"))

    def test_setClusterShape(self) -> None:
        store = self._open()
        self._upsert(store)
        store.insertShapeIfAbsent(
            ShapeRow(shapeHash="h1", name="small", canonicalDocument="{}", createdAt=10)
        )

        store.setClusterShape(_CLUSTER_UUID, "small", "h1")

        row = store.getClusterByUuid(_CLUSTER_UUID)
        self.assertEqual((row.shapeName, row.shapeHash), ("small", "h1"))

    def test_upsertWithShapeWritesTheRowAndItsShapeTogether(self) -> None:
        store = self._open()
        shape = ShapeRow(shapeHash="h1", name="small", canonicalDocument="{}", createdAt=10)

        row = store.upsertClusterForDeploy(
            clusterUuid=_CLUSTER_UUID,
            clusterName="dev",
            provider="local",
            kubeContext="minikube",
            namespace="lumesof",
            clusterApiUrl="http://127.0.0.1:8080",
            serviceIdentityAuthority=None,
            provisionInputs=_PROVISION_INPUTS,
            deployInputs=_DEPLOY_INPUTS,
            now=100,
            shape=shape,
        )

        self.assertEqual((row.shapeName, row.shapeHash), ("small", "h1"))
        self.assertEqual(store.getClusterByUuid(_CLUSTER_UUID), row)
        self.assertEqual(store.getShape("h1"), shape)

    def test_upsertWithARecordedShapeHashKeepsTheFirstShapeRow(self) -> None:
        store = self._open()
        first = ShapeRow(shapeHash="h1", name="small", canonicalDocument="{}", createdAt=10)
        store.insertShapeIfAbsent(first)

        row = store.upsertClusterForDeploy(
            clusterUuid=_CLUSTER_UUID,
            clusterName="dev",
            provider="local",
            kubeContext="minikube",
            namespace="lumesof",
            clusterApiUrl="http://127.0.0.1:8080",
            serviceIdentityAuthority=None,
            provisionInputs=_PROVISION_INPUTS,
            deployInputs=_DEPLOY_INPUTS,
            now=100,
            shape=ShapeRow(shapeHash="h1", name="small", canonicalDocument="{\"x\":1}", createdAt=20),
        )

        self.assertEqual(row.shapeHash, "h1")
        self.assertEqual(store.getShape("h1"), first)

    def test_aShapeWriteFailingAfterTheRowLeavesNoRecord(self) -> None:
        # The shape insert runs after the cluster row is written and fails on
        # the table's NOT NULL: the whole create must roll back, never leave a
        # record with a null hash that `redeploy` refuses and a repeated
        # `create` reports as already recorded.
        store = self._open()
        brokenShape = ShapeRow(
            shapeHash="h1", name="small", canonicalDocument=None, createdAt=10
        )

        with self.assertRaises(LocalStateError):
            store.upsertClusterForDeploy(
                clusterUuid=_CLUSTER_UUID,
                clusterName="dev",
                provider="local",
                kubeContext="minikube",
                namespace="lumesof",
                clusterApiUrl="http://127.0.0.1:8080",
                serviceIdentityAuthority=None,
                provisionInputs=_PROVISION_INPUTS,
                deployInputs=_DEPLOY_INPUTS,
                now=100,
                shape=brokenShape,
            )

        self.assertIsNone(store.getClusterByUuid(_CLUSTER_UUID))
        self.assertEqual(store.listClusters(), [])
        self.assertIsNone(store.getShape("h1"))

    def test_setClusterShapeWithUnknownHashIsRefused(self) -> None:
        store = self._open()
        self._upsert(store)

        with self.assertRaises(LocalStateError):
            store.setClusterShape(_CLUSTER_UUID, "small", "unknown-hash")

        self.assertIsNone(store.getClusterByUuid(_CLUSTER_UUID).shapeHash)


class _TracedOpenStore(LocalStateStore):
    """The real store with an observation hook: before `open()` runs the
    schema steps it installs a trace callback, so a test can see the moment
    the open issues `BEGIN IMMEDIATE`. Behaviour is otherwise unchanged."""

    onStatement: object = None

    def _applySchemaSteps(self) -> None:
        if _TracedOpenStore.onStatement is not None:
            self._connection.set_trace_callback(_TracedOpenStore.onStatement)
        super()._applySchemaSteps()


class ConcurrencyTest(_TempDirTest):
    def test_secondWriterWaitsForFirst(self) -> None:
        """A write blocked behind another process's lock completes after it.

        The holder is a second real connection to the same file, standing in
        for another `lumectl`. It writes account A inside `BEGIN IMMEDIATE`
        and commits only after the store's sign-in of account B has started;
        the final active account is B, so the store's write ran after the
        holder's commit rather than failing or overtaking it.
        """
        with LocalStateStore.open(self._dir) as store:
            path = store.path

        holder = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False)
        self.addCleanup(holder.close)
        holder.execute("BEGIN IMMEDIATE")
        holder.execute(
            "INSERT INTO tab_accounts (account_id, dev_domain, auth_url, display_email, "
            "cookie_name, session_cookie, expires_at_unix, is_active, created_at) "
            "VALUES ('user-a', 'lumesof.dev', 'u', 'held@example.com', 'n', 'held', 1, 1, 1)"
        )

        attempting = threading.Event()
        outcome: list[object] = []

        def _write() -> None:
            try:
                with LocalStateStore.open(self._dir) as second:
                    def _trace(statement: str) -> None:
                        if statement == "BEGIN IMMEDIATE":
                            attempting.set()

                    second._connection.set_trace_callback(_trace)
                    _signIn(second, accountId="user-b", email="b@example.com")
                    outcome.append("written")
            except BaseException as exc:  # reported on the main thread
                outcome.append(exc)

        writer = threading.Thread(target=_write)
        writer.start()
        self.assertTrue(attempting.wait(_HANG_GUARD_SECONDS))
        self.assertEqual(outcome, [])
        holder.execute("COMMIT")
        writer.join(_HANG_GUARD_SECONDS)

        self.assertFalse(writer.is_alive())
        self.assertEqual(outcome, ["written"])
        with LocalStateStore.open(self._dir) as store:
            active = store.readActiveAccount(_PRODUCTION)
        self.assertEqual((active.accountId, active.displayEmail), ("user-b", "b@example.com"))

    def test_openWaitingOnAnotherSchemaSetupUsesItsTables(self) -> None:
        """Two `lumectl`s start on a fresh directory. The first (a raw holder)
        applies the v1 schema and sets `user_version` inside `BEGIN IMMEDIATE`;
        the store's `open()`, having read version 0, blocks on the lock. When
        the holder commits, the open re-reads the version under the lock and
        succeeds on the holder's tables instead of replaying the step."""
        self._dir.mkdir(mode=0o700)
        path = self._dir / local_state.DATABASE_FILE_NAME
        holder = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False)
        self.addCleanup(holder.close)
        holder.execute("BEGIN IMMEDIATE")
        for statement in local_state._SCHEMA_STEPS[0]:
            holder.execute(statement)
        holder.execute(
            "INSERT INTO tab_accounts (account_id, dev_domain, auth_url, display_email, "
            "cookie_name, session_cookie, expires_at_unix, is_active, created_at) "
            "VALUES ('holder', 'lumesof.dev', 'u', 'holder@example.com', 'n', 'held', 1, 1, 1)"
        )
        holder.execute("PRAGMA user_version=1")

        attempting = threading.Event()
        outcome: list[object] = []

        def _trace(statement: str) -> None:
            if statement == "BEGIN IMMEDIATE":
                attempting.set()

        _TracedOpenStore.onStatement = _trace
        self.addCleanup(setattr, _TracedOpenStore, "onStatement", None)

        def _openStore() -> None:
            try:
                with _TracedOpenStore.open(self._dir) as store:
                    outcome.append(store.readActiveAccount(_PRODUCTION).accountId)
            except BaseException as exc:  # reported on the main thread
                outcome.append(exc)

        opener = threading.Thread(target=_openStore)
        opener.start()
        self.assertTrue(attempting.wait(_HANG_GUARD_SECONDS))
        self.assertEqual(outcome, [])
        holder.execute("COMMIT")
        opener.join(_HANG_GUARD_SECONDS)

        self.assertFalse(opener.is_alive())
        self.assertEqual(outcome, ["holder"])
        self.assertEqual(_userVersion(path), local_state.SCHEMA_VERSION)
        self.assertEqual(_tables(path), _TABLES)

    def test_lockHeldPastTimeoutIsBusy(self) -> None:
        store = self._open(busyTimeoutMs=0)
        holder = _rawConnect(store.path)
        self.addCleanup(holder.close)
        holder.execute("BEGIN IMMEDIATE")

        with self.assertRaises(LocalStateBusyError) as caught:
            _signIn(store)

        self.assertIn(str(store.path), str(caught.exception))
        holder.execute("ROLLBACK")
        _signIn(store)
        self.assertEqual(store.readActiveAccount(_PRODUCTION).accountId, "user-a")


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)
    unittest.main()
