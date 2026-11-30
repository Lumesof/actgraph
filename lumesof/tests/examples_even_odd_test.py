"""Tests for `lumesof.examples.even_odd`.

The clusters and their tokens are recorded in the real local state database,
the way `lumectl clusters create` and a `fake`-mode deploy record them, under a
throwaway `LUMESOF_CONFIG_DIR`.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
import tempfile
import unittest

from lumecode.actgraph.local_state import local_state
from lumesof.examples.even_odd import readLocalCapabilityToken, resolveLocalCluster

_TOKEN = "fixed-token-for-the-example-cluster"
# A cluster UUID as `lumectl clusters create` generates them (uuid4).
_CLUSTER_UUID = "3f0f6c9e-3c64-4bb0-9a7d-8c1b6a5e2d10"
_OTHER_UUID = "9b2c4e1a-7d3f-4c55-8e6a-0f1d2c3b4a59"


def _recordCluster(
    configDir: str, *, clusterUuid: str, name: str, provider: str = "local", token: str | None = None
) -> None:
    """What `lumectl clusters create` and its deploy record, through the real store."""
    with local_state.LocalStateStore.open(Path(configDir)) as store:
        store.upsertClusterForDeploy(
            clusterUuid=clusterUuid,
            clusterName=name,
            provider=provider,
            kubeContext="minikube",
            namespace="lumeflow-local",
            clusterApiUrl=f"http://127.0.0.1:8080/{name}",
            serviceIdentityAuthority="fake",
            provisionInputs={},
            deployInputs={},
            now=0,
        )
        if token is not None:
            store.writeFixedCapabilityToken(clusterUuid, token)


class ReadLocalCapabilityTokenTest(unittest.TestCase):
    def setUp(self) -> None:
        self._configDir = tempfile.TemporaryDirectory(prefix="examples_even_odd_test_")
        self.addCleanup(self._configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = self._configDir.name

        def _restore() -> None:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.addCleanup(_restore)
        self._databasePath = Path(self._configDir.name) / local_state.DATABASE_FILE_NAME

    def _record(self, token: str) -> None:
        with local_state.LocalStateStore.open(Path(self._configDir.name)) as store:
            store.upsertClusterForDeploy(
                clusterUuid=_CLUSTER_UUID,
                clusterName="example-cluster",
                provider="local",
                kubeContext="minikube",
                namespace=None,
                clusterApiUrl=None,
                serviceIdentityAuthority="fake",
                provisionInputs={},
                deployInputs={},
                now=0,
            )
            store.writeFixedCapabilityToken(_CLUSTER_UUID, token)

    def test_readLocalCapabilityTokenReturnsTheStoredToken(self) -> None:
        self._record(_TOKEN)

        self.assertEqual(readLocalCapabilityToken(clusterId=_CLUSTER_UUID), _TOKEN)
        # Any spelling of the UUID names the same cluster.
        self.assertEqual(readLocalCapabilityToken(clusterId=_CLUSTER_UUID.replace("-", "")), _TOKEN)

    def test_readLocalCapabilityTokenNamesTheDatabaseWhenAbsent(self) -> None:
        with self.assertRaises(FileNotFoundError) as raised:
            readLocalCapabilityToken(clusterId=_CLUSTER_UUID)

        self.assertIn(str(self._databasePath), str(raised.exception))
        self.assertFalse(self._databasePath.exists())

    def test_readLocalCapabilityTokenRejectsAnEmptyToken(self) -> None:
        self._record("")

        with self.assertRaises(ValueError) as raised:
            readLocalCapabilityToken(clusterId=_CLUSTER_UUID)

        self.assertIn(str(self._databasePath), str(raised.exception))
        self.assertIn("is empty", str(raised.exception))

    def test_readLocalCapabilityTokenRejectsAClusterIdThatIsNotAUuid(self) -> None:
        with self.assertRaises(ValueError) as raised:
            readLocalCapabilityToken(clusterId="not-a-uuid")

        self.assertIn("not-a-uuid", str(raised.exception))


class ResolveLocalClusterTest(unittest.TestCase):
    """`--cluster <name|uuid>` resolved as `lumectl` resolves it, over the real store."""

    def setUp(self) -> None:
        self._configDir = tempfile.TemporaryDirectory(prefix="examples_resolve_test_")
        self.addCleanup(self._configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = self._configDir.name

        def _restore() -> None:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.addCleanup(_restore)

    def test_aNameResolvesToItsRecord(self) -> None:
        _recordCluster(self._configDir.name, clusterUuid=_CLUSTER_UUID, name="dev")
        _recordCluster(self._configDir.name, clusterUuid=_OTHER_UUID, name="prod")

        row = resolveLocalCluster("dev")

        self.assertEqual((row.clusterUuid, row.clusterName), (_CLUSTER_UUID, "dev"))
        self.assertEqual(row.clusterApiUrl, "http://127.0.0.1:8080/dev")

    def test_aUuidInAnySpellingResolvesToItsRecord(self) -> None:
        _recordCluster(self._configDir.name, clusterUuid=_CLUSTER_UUID, name="dev")
        _recordCluster(self._configDir.name, clusterUuid=_OTHER_UUID, name="prod")

        for spelling in (_OTHER_UUID, _OTHER_UUID.upper(), _OTHER_UUID.replace("-", "")):
            with self.subTest(spelling=spelling):
                self.assertEqual(resolveLocalCluster(spelling).clusterName, "prod")

    def test_aNameThatLooksLikeAUuidIsNeverReachedByName(self) -> None:
        # `lumectl clusters create` refuses such a name; the rule holds anyway.
        _recordCluster(self._configDir.name, clusterUuid=_CLUSTER_UUID, name=_OTHER_UUID)

        with self.assertRaises(LookupError):
            resolveLocalCluster(_OTHER_UUID)

    def test_aNameRecordedOnTwoProvidersIsAmbiguousNamingEachMatch(self) -> None:
        _recordCluster(self._configDir.name, clusterUuid=_CLUSTER_UUID, name="dev", provider="local")
        _recordCluster(self._configDir.name, clusterUuid=_OTHER_UUID, name="dev", provider="gke")

        with self.assertRaises(ValueError) as raised:
            resolveLocalCluster("dev")

        message = str(raised.exception)
        self.assertIn(f"local:dev ({_CLUSTER_UUID})", message)
        self.assertIn(f"gke:dev ({_OTHER_UUID})", message)
        # Either UUID still names exactly one.
        self.assertEqual(resolveLocalCluster(_OTHER_UUID).provider, "gke")

    def test_noMatchNamesClustersListAndNoDatabaseIsCreated(self) -> None:
        with self.assertRaises(LookupError) as raised:
            resolveLocalCluster("dev")

        self.assertIn("lumectl clusters list", str(raised.exception))
        self.assertFalse((Path(self._configDir.name) / local_state.DATABASE_FILE_NAME).exists())

    def test_anEmptySelectorIsRefused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            resolveLocalCluster("  ")

        self.assertIn("LUMECTL_CLUSTER", str(raised.exception))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
