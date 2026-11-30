"""Tests for `lumesof.examples.first_app`.

The DAG is checked for the two operators and their pinned images,
`pinByDigest` talks to a real HTTP server on 127.0.0.1, and the cluster is
resolved from records written to the real local state database under a
throwaway `LUMESOF_CONFIG_DIR`.
"""

from __future__ import annotations

import http.server
import logging
import os
import pathlib
import tempfile
import threading
import unittest

from lumecode.actgraph.local_state import local_state
from lumesof.examples import first_app

_DIGEST = "sha256:" + "ab" * 32
_SORTER = "registry.example/repo/sorter@sha256:" + "11" * 32
_VERIFIER = "registry.example/repo/verifier@sha256:" + "22" * 32


class _RegistryHandler(http.server.BaseHTTPRequestHandler):
    """Answers a manifest HEAD, with the digest header when the server has one."""

    def do_HEAD(self) -> None:
        self.server.requests.append((self.command, self.path, self.headers.get("Accept", "")))
        self.send_response(200)
        if self.server.digest:
            self.send_header("Docker-Content-Digest", self.server.digest)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        logging.info(f"registry: {format % args}")


class FirstAppDagTest(unittest.TestCase):
    def test_firstAppDagCarriesThePinnedImages(self) -> None:
        dag = first_app.buildFirstAppDag(sorterImage=_SORTER, verifierImage=_VERIFIER)

        images = {operator.name: operator.image_url for operator in dag.operators}
        self.assertEqual(
            images,
            {"even-odd-sorter": _SORTER, "even-odd-verifier": _VERIFIER},
        )
        self.assertEqual(len(dag.operators), 2)


class PinByDigestTest(unittest.TestCase):
    def _startRegistry(self, *, digest: str) -> str:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RegistryHandler)
        server.digest = digest
        server.requests = []
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self._server = server
        host, port = server.server_address
        return f"{host}:{port}/repo/even_odd_sorter"

    def test_pinByDigestReturnsTheDigestTheRegistryServes(self) -> None:
        image = self._startRegistry(digest=_DIGEST)

        pinned = first_app.pinByDigest(image, "stable")

        self.assertEqual(pinned, f"{image}@{_DIGEST}")
        self.assertEqual(len(self._server.requests), 1)
        method, path, accept = self._server.requests[0]
        self.assertEqual(method, "HEAD")
        self.assertEqual(path, "/v2/repo/even_odd_sorter/manifests/stable")
        self.assertIn("application/vnd.oci.image.index.v1+json", accept)

    def test_pinByDigestRaisesWhenTheRegistrySendsNoDigest(self) -> None:
        image = self._startRegistry(digest="")

        with self.assertRaises(RuntimeError) as raised:
            first_app.pinByDigest(image, "stable")

        self.assertIn(image, str(raised.exception))


class ArgumentsTest(unittest.TestCase):
    def test_theAppTakesTheClusterByNameOrUuid(self) -> None:
        args = first_app.parseArguments(["--cluster", "dev"], environ={})

        self.assertEqual(args.cluster, "dev")
        self.assertEqual(args.cluster_api_url, "")
        self.assertEqual(args.release, "stable")

    def test_theClusterDefaultsToTheEnvironmentAndTheFlagWins(self) -> None:
        self.assertEqual(first_app.parseArguments([], environ={"LUMECTL_CLUSTER": "dev"}).cluster, "dev")
        self.assertEqual(
            first_app.parseArguments(["--cluster", "prod"], environ={"LUMECTL_CLUSTER": "dev"}).cluster,
            "prod",
        )

    def test_withNoClusterTheAppRefusesToStart(self) -> None:
        with self.assertRaises(SystemExit):
            first_app.parseArguments([], environ={})

    def test_theAppNoLongerTakesAHostForFlowServerPorts(self) -> None:
        # The SDK dials no Flow Server or Config Query NodePort any more.
        with self.assertRaises(SystemExit):
            first_app.parseArguments(["--cluster", "dev", "--host", "192.168.49.2"], environ={})


class ClusterConnectionTest(unittest.TestCase):
    """The URL and token come from the record `--cluster` names, in the real store."""

    _DEV = "3f0f6c9e-3c64-4bb0-9a7d-8c1b6a5e2d10"
    _PROD = "9b2c4e1a-7d3f-4c55-8e6a-0f1d2c3b4a59"

    def setUp(self) -> None:
        configDir = tempfile.TemporaryDirectory(prefix="examples_first_app_test_")
        self.addCleanup(configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir.name
        if previous is None:
            self.addCleanup(os.environ.pop, local_state.CONFIG_DIR_ENV_VAR, None)
        else:
            self.addCleanup(os.environ.__setitem__, local_state.CONFIG_DIR_ENV_VAR, previous)
        with local_state.LocalStateStore.open(pathlib.Path(configDir.name)) as store:
            for clusterUuid, name, port in ((self._DEV, "dev", 8080), (self._PROD, "prod", 9090)):
                store.upsertClusterForDeploy(
                    clusterUuid=clusterUuid,
                    clusterName=name,
                    provider="local",
                    kubeContext=name,
                    namespace="lumeflow-local",
                    clusterApiUrl=f"http://127.0.0.1:{port}",
                    serviceIdentityAuthority="fake",
                    provisionInputs={},
                    deployInputs={},
                    now=0,
                )
                store.writeFixedCapabilityToken(clusterUuid, f"{name}-token")

    def test_theNamedClustersRecordSuppliesTheUrlAndTheToken(self) -> None:
        for selector in ("prod", self._PROD):
            with self.subTest(selector=selector):
                connection = first_app.resolveClusterConnection(
                    first_app.parseArguments(["--cluster", selector], environ={})
                )
                self.assertEqual(connection, ("http://127.0.0.1:9090", "prod-token"))

    def test_theUrlFlagOverridesTheRecordedUrlButNotTheToken(self) -> None:
        connection = first_app.resolveClusterConnection(
            first_app.parseArguments(
                ["--cluster", "dev", "--cluster-api-url", "unix:///tmp/gateway.sock"], environ={}
            )
        )

        self.assertEqual(connection, ("unix:///tmp/gateway.sock", "dev-token"))

    def test_anUnrecordedClusterNamesClustersList(self) -> None:
        with self.assertRaises(LookupError) as raised:
            first_app.resolveClusterConnection(first_app.parseArguments(["--cluster", "qa"], environ={}))

        self.assertIn("lumectl clusters list", str(raised.exception))


class PublicSurfaceTest(unittest.TestCase):
    def test_moduleImportsOnlyThePublicSurface(self) -> None:
        source = pathlib.Path(first_app.__file__).read_text(encoding="utf-8")

        internal = [
            line
            for line in source.splitlines()
            if line.startswith("from lumecode") or line.startswith("import lumecode")
        ]
        self.assertEqual(internal, [])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
