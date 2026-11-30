"""No `jobs` or `requests` command builds a Flow Server client (boundary design §14).

lumectl reaches a cluster's jobs only through its cluster API, with the SDK's
`Client` (`core/cluster_api_client.py`). This reads the shipped sources of
`jobs/`, `requests/` and that module -- passed in as data, so a new module there
is covered without editing this test -- and refuses any import of Flow Server's
client or gRPC stubs.
"""

from __future__ import annotations

import logging
import os
import re
import unittest

from python.runfiles import runfiles
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

_PACKAGE = "_main/lumecode/actgraph/lumectl"
#: An import of Flow Server's client or its gRPC stubs, in any spelling.
_FLOW_SERVER_CLIENT_IMPORT = re.compile(
    r"^\s*(from|import)\s+lumecode\.actgraph\.runtime\.v1\.flow_server"
    r"(\.flow_server_client|\.flow_server_grpc|\s+import\s+[^\n]*\b(flow_server_client|flow_server_grpc)\b)",
    re.MULTILINE,
)


class JobsFlowServerFreeTest(unittest.TestCase):
    def _sources(self) -> dict[str, str]:
        files = runfiles.Create()
        manifest = files.Rlocation(f"{_PACKAGE}/jobs/submit.py")
        self.assertTrue(manifest and os.path.exists(manifest), manifest)
        root = os.path.dirname(os.path.dirname(manifest))
        sources: dict[str, str] = {}
        for directory in ("jobs", "requests"):
            for name in sorted(os.listdir(os.path.join(root, directory))):
                if name.endswith(".py"):
                    with open(os.path.join(root, directory, name), encoding="utf-8") as handle:
                        sources[f"{directory}/{name}"] = handle.read()
        with open(os.path.join(root, "core", "cluster_api_client.py"), encoding="utf-8") as handle:
            sources["core/cluster_api_client.py"] = handle.read()
        return sources

    def test_noJobsOrRequestsModuleImportsTheFlowServerClient(self) -> None:
        sources = self._sources()
        logging.info("checked %s", sorted(sources))
        # Every command module is here, not an empty directory listing.
        self.assertTrue(
            {
                "jobs/submit.py",
                "jobs/list.py",
                "jobs/status.py",
                "jobs/wait.py",
                "jobs/cancel.py",
                "jobs/start.py",
                "jobs/delete.py",
                "jobs/logs.py",
                "jobs/shared.py",
                "requests/submit_sync.py",
            }
            <= set(sources)
        )
        offending = {
            path: match.group(0).strip()
            for path, text in sources.items()
            for match in [_FLOW_SERVER_CLIENT_IMPORT.search(text)]
            if match
        }
        self.assertEqual(offending, {})

    def test_thePatternCatchesEachSpelling(self) -> None:
        """The check itself can fail: each way of importing the client matches."""
        for line in (
            "from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import FlowServerClient",
            "import lumecode.actgraph.runtime.v1.flow_server.flow_server_client",
            "from lumecode.actgraph.runtime.v1.flow_server import flow_server_client",
            "from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_grpc",
        ):
            with self.subTest(line=line):
                self.assertIsNotNone(_FLOW_SERVER_CLIENT_IMPORT.search(f"x = 1\n{line}\n"))
        self.assertIsNone(
            _FLOW_SERVER_CLIENT_IMPORT.search(
                "from lumecode.actgraph.runtime.v1.flow_server import dag_pb2\n"
            )
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
