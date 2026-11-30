"""Every customer path reaches a cluster through its cluster API (boundary design §14, #8008).

The customer paths are what a user of a cluster runs or reads to reach one: the
ActGraph SDK and its documentation and examples, lumectl, the smoke apps, the
doc_search app, the demo and the reliability test, the self-hosted quickstart,
and the GKE end-to-end smoke. Their sources are passed in as data, by package
(`customer_path_sources` filegroups), so a new file there is covered without
editing this test.

None of them may name a Flow Server, Config Query or substrate target, or the
Flow Server and Config Query NodePorts (30070, 30074): no direct-target flag or
argument, no import of those services' clients, no port-forward to them. The
gateway, the internal components and their own tests are not customer paths and
are not read here.

The files below are the only exceptions, each for the reason given: they name
a retired flag or argument in order to refuse it, describe the internal
topology rather than tell a user how to reach it, or name a retired port in
order to prove it closed.
"""

from __future__ import annotations

import logging
import os
import re
import unittest

from python.runfiles import runfiles

#: Package-relative roots of the scanned files, under the runfiles `_main`.
_ROOTS = (
    "lumesof",
    # The ActGraph docs moved from lumesof/ to docs/ in the repository
    # reorganization.
    "docs/actgraph",
    "lumecode/test_apps/smoke_test",
    "lumecode/test_apps/scatter_gather_smoketest",
    "lumecode/test_apps/promise_smoketest",
    "lumecode/test_apps/langgraph_smoketest",
    "lumecode/test_apps/opnet_reliability_test",
    "lumecode/test_apps/doc_search",
    "lumecode/actgraph/runtime/v1/demo",
    "lumecode/sdk_artifacts",
    "lumecode/actgraph/lumectl",
    "lumecode/platform/cluster_manager",
)

#: What a customer path must not contain.
_DIRECT_TARGET = re.compile(
    r"|".join(
        (
            # The Flow Server and Config Query NodePorts.
            r"\b3007[04]\b",
            # The SDK's and the smoke apps' direct-target arguments.
            r"\b(?:flowServerTarget|configServiceTarget|tlsCaCertPath|endpointRemapper)\b",
            r"\b(?:flow_server_public_target|config_service_public_target)\b",
            r"(?:Flow server|Config service) public target",
            # The direct-target flags (not `--flow-server-ca-cert`).
            r"--(?:flow-server|config-service)(?![-\w])",
            # Clients of the internal services.
            r"\b(?:flow_server_client|flow_server_grpc|config_query_server_client)\b",
            r"\b(?:opnet_substrate_sync_client|OpNetSubstrateSyncClient)\b",
            # A port-forward to an internal service instead of the gateway.
            r"\b(?:svc|service)/(?:flow-server|config-query-server|opnet-substrate)",
        )
    )
)

#: The only customer-path files allowed to match, and why.
_ALLOWED = {
    "lumesof/_actgraph_sdk.py": (
        "names the arguments of the SDK that dialed Flow Server and Config Query, to refuse them"
    ),
    "lumesof/actgraph.py": (
        "re-exports the Config Query reader operators use inside their own cluster; "
        "no client of the SDK reaches a cluster through it"
    ),
    "docs/actgraph/API_REFERENCE.md": (
        "documents that the retired direct-target arguments raise TypeError"
    ),
    "lumecode/test_apps/smoke_test/cluster_api_access.py": (
        "names the retired direct-target flags, to refuse them"
    ),
    "lumecode/test_apps/smoke_test/even_odd/launch_test.sh": "refuses the retired direct-target flags",
    "lumecode/test_apps/scatter_gather_smoketest/launch_test.sh": "refuses the retired direct-target flags",
    "lumecode/test_apps/promise_smoketest/launch_test.sh": "refuses the retired direct-target flags",
    "lumecode/test_apps/langgraph_smoketest/launch_test.sh": "refuses the retired direct-target flags",
    "lumecode/test_apps/opnet_reliability_test/launch_test.sh": "refuses the retired direct-target flags",
    "lumecode/actgraph/runtime/v1/demo/README.md": "says the retired direct-target flags are refused",
    "lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh": (
        "probes the retired NodePorts after the deploy, to prove nothing answers on them"
    ),
    "lumecode/actgraph/lumectl/core/cli_root.py": "parses the retired direct-target flags, to refuse them",
    "lumecode/actgraph/lumectl/core/profiles.py": "names the retired direct-target flags, to refuse them",
    "lumecode/actgraph/lumectl/core/types.py": "documents the retired direct-target flags it records",
    "lumecode/actgraph/lumectl/LUMECTL_DESIGN.md": "says the retired direct-target flags are refused",
}

#: Callers that must be among the scanned files: a check over nothing passes.
_KNOWN_CALLERS = {
    "lumesof/_actgraph_sdk.py",
    "lumesof/examples/first_app.py",
    "lumecode/test_apps/smoke_test/cluster_api_access.py",
    "lumecode/test_apps/smoke_test/even_odd/smoke_flow.py",
    "lumecode/test_apps/smoke_test/even_odd/launch_test_main.py",
    "lumecode/test_apps/smoke_test/even_odd/launch_test.sh",
    "lumecode/test_apps/scatter_gather_smoketest/launch_test_main.py",
    "lumecode/test_apps/scatter_gather_smoketest/launch_test.sh",
    "lumecode/test_apps/promise_smoketest/launch_test_main.py",
    "lumecode/test_apps/promise_smoketest/launch_test.sh",
    "lumecode/test_apps/langgraph_smoketest/launch_test_main.py",
    "lumecode/test_apps/langgraph_smoketest/launch_test.sh",
    "lumecode/test_apps/opnet_reliability_test/main.py",
    "lumecode/test_apps/opnet_reliability_test/workloads.py",
    "lumecode/test_apps/opnet_reliability_test/launch_test.sh",
    # The doc_search graph, until PR 9 adds the front end's entry point.
    "lumecode/test_apps/doc_search/doc_search_flow.py",
    "lumecode/actgraph/runtime/v1/demo/demo_main.py",
    "lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh",
    "lumecode/actgraph/runtime/v1/demo/validate_local_cluster_flow.sh",
    "lumecode/actgraph/runtime/v1/demo/cluster_api_port_forward.sh",
    "lumecode/sdk_artifacts/SELF_HOSTED_QUICKSTART.md",
    "lumecode/actgraph/lumectl/jobs/submit.py",
    "lumecode/actgraph/lumectl/core/cluster_api_client.py",
    "lumecode/platform/cluster_manager/tests/test_gke_e2e.py",
}


def _isTestFile(path: str) -> bool:
    return "/tests/" in path and not path.endswith("tests/test_gke_e2e.py")


def findDirectTargets(sources: dict[str, str]) -> dict[str, list[str]]:
    """Each file outside `_ALLOWED` that names a direct target, with what it names."""
    offending: dict[str, list[str]] = {}
    for path, text in sorted(sources.items()):
        if path in _ALLOWED:
            continue
        found = sorted({match.group(0) for match in _DIRECT_TARGET.finditer(text)})
        if found:
            offending[path] = found
    return offending


class CustomerPathsClusterApiOnlyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        files = runfiles.Create()
        anchor = files.Rlocation("_main/lumecode/sdk_artifacts/SELF_HOSTED_QUICKSTART.md")
        assert anchor and os.path.exists(anchor), anchor
        mainRoot = os.path.dirname(os.path.dirname(os.path.dirname(anchor)))
        cls.sources: dict[str, str] = {}
        for root in _ROOTS:
            for directory, _, names in os.walk(os.path.join(mainRoot, root), followlinks=True):
                for name in names:
                    full = os.path.join(directory, name)
                    path = os.path.relpath(full, mainRoot)
                    if _isTestFile(path) or not name.endswith((".py", ".sh", ".md", ".puml")):
                        continue
                    with open(full, encoding="utf-8") as handle:
                        cls.sources[path] = handle.read()

    def test_noCustomerPathNamesAFlowServerConfigQueryOrSubstrateTarget(self) -> None:
        logging.info("checked %d customer-path files", len(self.sources))
        missing = _KNOWN_CALLERS - set(self.sources)
        self.assertEqual(missing, set(), "the scan must cover every known caller")
        self.assertEqual(findDirectTargets(self.sources), {})

    def test_everyExceptionIsScannedAndStillNeeded(self) -> None:
        """An exception for a file that is gone, or no longer matches, is removed."""
        for path in _ALLOWED:
            with self.subTest(path=path):
                self.assertIn(path, self.sources)
                self.assertIsNotNone(_DIRECT_TARGET.search(self.sources[path]))

    def test_thePatternCatchesEachKindOfDirectTarget(self) -> None:
        for line in (
            "FLOW_SERVER_NODEPORT=30070",
            'args.config_service = f"{host}:30074"',
            "Client(flowServerTarget=target)",
            "SyncJobClient(configServiceTarget=target)",
            "Client(base_url, tlsCaCertPath=path)",
            "context.flow_server_public_target",
            "Flow server public target: tls://35.1.2.3:50070",
            '"--flow-server=${FLOW_SERVER_TARGET}"',
            "parser.add_argument('--config-service', required=True)",
            "from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import FlowServerClient",
            "from lumecode.actgraph.runtime.v1.flow_server import flow_server_grpc",
            "from lumecode.actgraph.runtime.v1.config_query_server import config_query_server_client",
            "await OpNetSubstrateSyncClient.async_fromFlowServerAndNodeTarget(...)",
            "kubectl port-forward service/flow-server 50070:50070",
            "kubectl -n ns port-forward svc/config-query-server 50074:50074",
        ):
            with self.subTest(line=line):
                self.assertEqual(
                    findDirectTargets({"lumecode/test_apps/smoke_test/x.py": f"x = 1\n{line}\n"}),
                    {"lumecode/test_apps/smoke_test/x.py": [_DIRECT_TARGET.search(line).group(0)]},
                )
        for line in (
            "--flow-server-ca-cert=/etc/flow-server/ca.crt",
            "kubectl -n ns port-forward svc/cluster-api 8080:80",
            "--cluster-api-url=http://127.0.0.1:8080",
            "lumecode.actgraph.runtime.v1.flow_server import dag_pb2",
            "port 300700",
        ):
            with self.subTest(line=line):
                self.assertEqual(findDirectTargets({"a.py": line}), {})


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
