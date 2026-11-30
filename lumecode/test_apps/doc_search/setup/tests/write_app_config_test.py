"""`write_app_config`: the config the front end loads, and the DAG `lumectl jobs submit --dag-file` parses."""

from __future__ import annotations

import hashlib
import logging
import os
import tempfile
import unittest

from google.protobuf import json_format

from lumecode.test_apps.doc_search import doc_search_flow
from lumecode.test_apps.doc_search.frontend.frontend_config import loadConfig
from lumecode.test_apps.doc_search.setup import write_app_config
from lumesof.actgraph import dag_pb2

logging.basicConfig(level=logging.INFO)

_PROJECT = "acme-docs"
_INSTANCE = f"{_PROJECT}:us-central1:doc-search"
_CONNECTION_ID = "5b0d7a52-8f0e-4f7c-9a55-3e1f2d6c7b80"
_CONNECTION_DB_USER = f"lumesof-5b0d7a52@{_PROJECT}.iam"


def _digest(name: str) -> str:
    return f"sha256:{hashlib.sha256(name.encode()).hexdigest()}"


class WriteAppConfigTest(unittest.TestCase):
    def setUp(self) -> None:
        self.outDir = tempfile.mkdtemp(prefix="write_app_config_test.")
        self.images = {
            name: f"us-central1-docker.pkg.dev/{_PROJECT}/doc-search/{name}-operator@{_digest(name)}"
            for name in doc_search_flow.OPERATORS
        }
        self.imagesFile = os.path.join(self.outDir, "images.txt")
        with open(self.imagesFile, "w", encoding="utf-8") as handle:
            handle.writelines(f"{name} {image}\n" for name, image in self.images.items())

    def _argv(self, **overrides: str) -> list[str]:
        values = {
            "out_dir": self.outDir,
            "images_file": self.imagesFile,
            "project": _PROJECT,
            "region": "us-central1",
            "app_id": "doc-search",
            "cluster": "doc-search",
            "cloud_sql_instance": _INSTANCE,
            "database": "doc_search",
            "bucket": f"doc-search-{_PROJECT}",
            "connection_id": _CONNECTION_ID,
            "connection_db_user": _CONNECTION_DB_USER,
            "caller_db_user": "dana@example.com",
            **overrides,
        }
        return [item for key, value in values.items() for item in (f"--{key}", value)]

    def test_writtenConfigLoadsAndTheDagNamesEachImageAndItsInitArgs(self) -> None:
        self.assertEqual(write_app_config.main(self._argv()), 0)

        config = loadConfig(os.path.join(self.outDir, write_app_config.CONFIG_FILE))
        self.assertEqual(config.cluster, "doc-search")
        self.assertEqual(config.provider, "lumesof")
        self.assertEqual(config.appId, "doc-search")
        self.assertEqual(config.dagFile, os.path.join(self.outDir, write_app_config.DAG_FILE))
        self.assertEqual(config.progressDatabase.cloudSqlInstance, _INSTANCE)
        self.assertEqual(config.progressDatabase.database, "doc_search")
        self.assertEqual(config.progressDatabase.dbUser, "dana@example.com")
        self.assertEqual(config.progressDatabase.readWriteDbUsers, (_CONNECTION_DB_USER,))
        self.assertEqual(config.progressDatabase.readDbUsers, ())
        # The bucket `/reset` empties is the one the operators write to.
        self.assertEqual(config.storageBucket, f"doc-search-{_PROJECT}")
        self.assertEqual(dict(config.initArgsOverrides), {})

        # As `lumectl jobs submit --dag-file` reads it (`jobs/shared.py`, `_readDagFromFile`).
        dag = dag_pb2.Dag()
        with open(config.dagFile, encoding="utf-8") as handle:
            json_format.Parse(handle.read(), dag)
        byName = {operator.name: operator for operator in dag.operators}
        self.assertEqual(set(byName), set(doc_search_flow.OPERATORS))
        for name, operator in byName.items():
            self.assertEqual(operator.image_url, self.images[name])
            self.assertEqual(operator.instance_policy.num_min_instances, doc_search_flow.OPERATORS[name].replicas)
        database = {
            "connection_id": _CONNECTION_ID,
            "cloud_sql_instance": _INSTANCE,
            "database": "doc_search",
            "db_user": _CONNECTION_DB_USER,
        }
        bucket = {"connection_id": _CONNECTION_ID, "bucket": f"doc-search-{_PROJECT}"}
        vertex = {"project": _PROJECT, "location": "us-central1", "embedding_model": "text-embedding-005"}
        self.assertEqual(
            {name: dict(operator.init_args) for name, operator in byName.items()},
            {
                "chat": {
                    "connection_id": _CONNECTION_ID,
                    "project": _PROJECT,
                    "region": "global",
                    "model": "gemini-3.8-flash",
                },
                "index-tool": database,
                "status-tool": database,
                "frontier": database,
                "fetch": bucket,
                "extract": bucket,
                "embed": {**database, **vertex, "bucket": f"doc-search-{_PROJECT}"},
                "search-tool": {**bucket, **vertex},
            },
        )

    def test_chatModelAndRegionFlagsOverrideTheDefaultsAndLeaveTheEmbeddingsInTheRegion(self) -> None:
        argv = self._argv(chat_model="gemini-9-pro", chat_region="europe-west4")
        self.assertEqual(write_app_config.main(argv), 0)

        dag = dag_pb2.Dag()
        with open(os.path.join(self.outDir, write_app_config.DAG_FILE), encoding="utf-8") as handle:
            json_format.Parse(handle.read(), dag)
        byName = {operator.name: dict(operator.init_args) for operator in dag.operators}
        self.assertEqual((byName["chat"]["model"], byName["chat"]["region"]), ("gemini-9-pro", "europe-west4"))
        self.assertEqual(byName["embed"]["location"], "us-central1")
        self.assertEqual(byName["search-tool"]["location"], "us-central1")

    def test_anImageWithoutADigestIsRefused(self) -> None:
        with open(self.imagesFile, "a", encoding="utf-8") as handle:
            handle.write(f"chat us-central1-docker.pkg.dev/{_PROJECT}/doc-search/chat-operator:latest\n")

        self.assertEqual(write_app_config.main(self._argv()), 1)
        self.assertFalse(os.path.exists(os.path.join(self.outDir, write_app_config.CONFIG_FILE)))

    def test_aMissingOperatorImageIsRefused(self) -> None:
        with open(self.imagesFile, "w", encoding="utf-8") as handle:
            handle.writelines(f"{name} {image}\n" for name, image in self.images.items() if name != "embed")

        self.assertEqual(write_app_config.main(self._argv()), 1)
        self.assertFalse(os.path.exists(os.path.join(self.outDir, write_app_config.DAG_FILE)))


if __name__ == "__main__":
    unittest.main()
