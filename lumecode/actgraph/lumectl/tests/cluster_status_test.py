from __future__ import annotations

import unittest
from unittest.mock import patch

from lumecode.actgraph.lumectl.clusters.status import computeClusterStatus
from lumecode.actgraph.lumectl.core.command_runner import CommandResult
from lumecode.actgraph.lumectl.core.errors import LumeCliError
from lumecode.actgraph.lumectl.io.k8s_ops import _loadJson
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


class ClusterStatusTest(unittest.TestCase):
    def test_computeClusterStatusReady(self) -> None:
        result = computeClusterStatus(
            deployments={
                "items": [
                    {"metadata": {"name": "flow-db"}, "status": {"replicas": 1, "availableReplicas": 1}},
                    {"metadata": {"name": "opnet-server"}, "status": {"replicas": 1, "availableReplicas": 1}},
                    {"metadata": {"name": "executor-control"}, "status": {"replicas": 1, "availableReplicas": 1}},
                    {"metadata": {"name": "flow-server"}, "status": {"replicas": 1, "availableReplicas": 1}},
                ]
            },
            services={
                "items": [
                    {"metadata": {"name": "flow-server"}},
                    {"metadata": {"name": "opnet-server"}},
                    {"metadata": {"name": "executor-control"}},
                    {"metadata": {"name": "flow-db"}},
                ]
            },
            bootstrapJob={"items": [{"metadata": {"name": "flow-db-bootstrap-cluster"}, "status": {"succeeded": 1}}]},
            pods={"items": [{}, {}]},
            hpas={"items": [{}]},
        )

        self.assertEqual(result.verdict, "ready")
        self.assertEqual(result.podCount, 2)
        self.assertEqual(result.hpaCount, 1)

    def test_computeClusterStatusNotReady(self) -> None:
        result = computeClusterStatus(
            deployments={"items": []},
            services={"items": []},
            bootstrapJob={"items": []},
            pods={"items": []},
            hpas={"items": []},
        )

        self.assertEqual(result.verdict, "not-ready")

    def test_loadJsonRejectsMalformedJson(self) -> None:
        commandResult = CommandResult(argv=["kubectl"], returnCode=0, stdout="{", stderr="boom")

        with self.assertRaises(LumeCliError) as raised:
            _loadJson(commandResult, resource="deployments")

        self.assertEqual(raised.exception.code, "config.error")


if __name__ == "__main__":
    runTests()
