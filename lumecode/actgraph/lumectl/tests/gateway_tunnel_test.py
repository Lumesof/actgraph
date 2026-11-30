"""The port-forward lumectl opens to a direct cluster's gateway (`core/gateway_tunnel.py`).

kubectl is a stand-in (`$LUMECTL_KUBECTL_BIN`) that behaves as `kubectl
port-forward` does from lumectl's side: it listens on a free port of its own
choosing, prints `Forwarding from 127.0.0.1:<port> -> 8080`, and serves what
the gateway would -- here the cluster API's `GET /v1/podhealth`. The command
under test is the real `lumectl clusters podhealth <name>`, through
`runCli`, the SDK client and the cluster record, so the test shows a recorded
direct cluster is reached with no port-forward of the user's, with the
record's context and namespace, and that the forward is gone when the command
ends.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import stat
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.local_state.local_state import LocalStateStore
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.gateway_tunnel import (
    KUBECTL_BIN_ENV_VAR,
    GatewayTunnelTarget,
    GatewayTunnel,
)
from lumecode.actgraph.lumectl.core.google_access_token import GCLOUD_BIN_ENV_VAR
from lumecode.actgraph.lumectl.core.profiles import resolveRuntimeConfig
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

logger = logging.getLogger(__name__)

_CLUSTER_UUID = "4fd902e6-615d-4524-892b-57eadf07063d"
_KUBE_CONTEXT = "gke_test-project_us-central1_tunnel-test"
_NAMESPACE = "lumeflow-demo"
#: What every `clusters create` recorded as a direct cluster's URL.
_GUIDANCE_URL = "http://127.0.0.1:8080"

#: The stand-in kubectl. `FAKE_KUBECTL_MODE`: `serve` forwards (serves the
#: canned pod health), `fail` exits 1 as kubectl does for an unknown context,
#: `fail-slow-exit` closes its output and exits 2 s later, `hang` never
#: reports a forward. It writes its argv to `FAKE_KUBECTL_LOG` and, once
#: stopped, `stopped` beside it.
_FAKE_KUBECTL = textwrap.dedent(
    '''
    import http.server, json, os, signal, sys, time
    from pathlib import Path

    log = Path(os.environ["FAKE_KUBECTL_LOG"])
    log.write_text(json.dumps(sys.argv[1:]))
    mode = os.environ.get("FAKE_KUBECTL_MODE", "serve")

    def stopped(*_):
        (log.parent / "stopped").write_text("yes")
        sys.exit(0)

    signal.signal(signal.SIGTERM, stopped)
    if mode == "fail":
        sys.stderr.write('error: context "nope" does not exist\\n')
        sys.exit(1)
    if mode == "fail-slow-exit":
        sys.stderr.write('error: context "nope" does not exist\\n')
        sys.stderr.flush()
        os.close(1)
        os.close(2)
        time.sleep(2)
        sys.exit(1)
    if mode == "hang":
        while True:
            time.sleep(1)

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/v1/podhealth":
                self.send_error(404)
                return
            body = json.dumps({
                "cluster_id": os.environ["FAKE_CLUSTER_ID"],
                "services": [{"app": "flow-server", "pods": [
                    {"name": "flow-server-0", "phase": "Running", "ready": True, "restart_count": 0}
                ]}],
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    print(f"Forwarding from 127.0.0.1:{server.server_port} -> 8080", flush=True)
    server.serve_forever()
    '''
)


class GatewayTunnelTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="gateway_tunnel_test_")
        self.addCleanup(tmp.cleanup)
        self._dir = Path(tmp.name)
        self._log = self._dir / "kubectl_argv.json"
        script = self._dir / "fake_kubectl.py"
        script.write_text(_FAKE_KUBECTL, encoding="utf-8")
        wrapper = self._dir / "kubectl"
        wrapper.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n', encoding="utf-8")
        wrapper.chmod(wrapper.stat().st_mode | stat.S_IXUSR)
        self._setEnv(KUBECTL_BIN_ENV_VAR, str(wrapper))
        self._setEnv("FAKE_KUBECTL_LOG", str(self._log))
        self._setEnv("FAKE_CLUSTER_ID", _CLUSTER_UUID)
        self._setEnv("FAKE_KUBECTL_MODE", "serve")
        self._setEnv(local_state.CONFIG_DIR_ENV_VAR, str(self._dir / "config"))
        self._setEnv("LUMECTL_CLUSTER_API_URL", None)
        # A gke record's forward carries the user's Google access token; gcloud
        # is a stand-in that prints one.
        gcloud = self._dir / "gcloud"
        gcloud.write_text("#!/bin/sh\nprintf 'ya29.fake-google-token'\n", encoding="utf-8")
        gcloud.chmod(gcloud.stat().st_mode | stat.S_IXUSR)
        self._setEnv(GCLOUD_BIN_ENV_VAR, str(gcloud))

    def _setEnv(self, name: str, value: str | None) -> None:
        previous = os.environ.get(name)
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value

        def restore() -> None:
            if previous is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = previous

        self.addCleanup(restore)

    def _recordCluster(
        self, *, clusterApiUrl: str | None = _GUIDANCE_URL, provider: str = "gke"
    ) -> None:
        """The row `clusters create tunnel-test --provider <provider>` writes."""
        with LocalStateStore.open(local_state.configDir()) as store:
            store.upsertClusterForDeploy(
                clusterUuid=_CLUSTER_UUID,
                clusterName="tunnel-test",
                provider=provider,
                kubeContext=_KUBE_CONTEXT,
                namespace=_NAMESPACE,
                clusterApiUrl=clusterApiUrl,
                serviceIdentityAuthority="fake",
                provisionInputs={},
                deployInputs={},
                now=int(time.time()),
            )

    def _lumectl(self, *argv: str) -> tuple[int, dict]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            exitCode = runCli(["--output", "json", *argv])
        logger.info(f"lumectl {' '.join(argv)} -> {exitCode}: {out.getvalue().strip()}")
        return exitCode, json.loads(out.getvalue())

    def _waitForStopped(self) -> bool:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if (self._dir / "stopped").exists():
                return True
            time.sleep(0.05)
        return False

    def test_aRecordedDirectClusterIsReachedThroughItsOwnForward(self) -> None:
        self._recordCluster()

        exitCode, payload = self._lumectl("clusters", "podhealth", "tunnel-test", "--provider", "gke")

        self.assertEqual(exitCode, 0, payload)
        self.assertEqual(payload["data"]["cluster_id"], _CLUSTER_UUID)
        self.assertEqual(payload["data"]["services"][0]["pods"][0]["name"], "flow-server-0")
        self.assertEqual(
            json.loads(self._log.read_text()),
            [
                "--context", _KUBE_CONTEXT,
                "--token=ya29.fake-google-token",
                "-n", _NAMESPACE,
                "port-forward", "svc/cluster-api", ":80",
                "--address", "127.0.0.1",
            ],
        )
        self.assertTrue(self._waitForStopped(), "the forward outlived the command")

    def test_anotherProvidersForwardCarriesNoToken(self) -> None:
        self._recordCluster(provider="kubeconfig")
        exitCode, payload = self._lumectl(
            "clusters", "podhealth", "tunnel-test", "--provider", "kubeconfig"
        )
        self.assertEqual(exitCode, 0, payload)
        self.assertFalse(
            any(argument.startswith("--token") for argument in json.loads(self._log.read_text()))
        )

    def test_aRecordWithNoUrlIsForwardedToo(self) -> None:
        self._recordCluster(clusterApiUrl=None)
        exitCode, payload = self._lumectl("clusters", "podhealth", "tunnel-test", "--provider", "gke")
        self.assertEqual(exitCode, 0, payload)
        self.assertTrue(self._log.exists())

    def test_anExplicitUrlIsUsedAndNothingIsForwarded(self) -> None:
        self._recordCluster()
        unreachable = f"unix://{self._dir}/no-gateway.sock"

        exitCode, payload = self._lumectl(
            "--cluster-api-url", unreachable, "clusters", "podhealth", "tunnel-test", "--provider", "gke"
        )

        self.assertEqual(exitCode, ExitCode.dependencyError, payload)
        self.assertEqual(payload["error"]["details"]["clusterApiUrl"], unreachable)
        self.assertFalse(self._log.exists(), "kubectl ran beside an explicit URL")

    def test_aRecordedUrlOtherThanTheGuidancesIsUsedAsRecorded(self) -> None:
        recorded = f"unix://{self._dir}/recorded.sock"
        self._recordCluster(clusterApiUrl=recorded)

        runtimeConfig = resolveRuntimeConfig(
            buildParser().parse_args(["clusters", "podhealth", "tunnel-test", "--provider", "gke"])
        )

        self.assertIsNone(runtimeConfig.profile.gatewayTunnel)
        self.assertEqual(runtimeConfig.profile.clusterApiUrl, recorded)

    def test_aForwardKubectlRefusesIsADependencyErrorNamingWhy(self) -> None:
        self._recordCluster()
        self._setEnv("FAKE_KUBECTL_MODE", "fail")

        exitCode, payload = self._lumectl("clusters", "podhealth", "tunnel-test", "--provider", "gke")

        self.assertEqual(exitCode, ExitCode.dependencyError, payload)
        message = payload["error"]["message"]
        self.assertIn("gke:tunnel-test", message)
        self.assertIn(_KUBE_CONTEXT, message)
        self.assertIn("exited before forwarding", message)
        self.assertIn('context "nope" does not exist', message)

    def test_aForwardKubectlThatExitsAfterClosingItsOutputIsReportedAsExited(self) -> None:
        # kubectl closes its output as it exits; the reap can lag the end of
        # file. That must still read as an exit, not as a forward that never
        # started.
        self._setEnv("FAKE_KUBECTL_MODE", "fail-slow-exit")
        target = GatewayTunnelTarget(kubeContext="ctx", namespace="ns", clusterLabel="local:x")

        with self.assertRaises(LumeCliError) as caught:
            with GatewayTunnel(target, readyTimeoutSeconds=30.0):
                self.fail("a forward that exited was yielded")

        self.assertEqual(caught.exception.exitCode, ExitCode.dependencyError)
        self.assertIn("exited before forwarding", caught.exception.message)
        self.assertNotIn("did not start", caught.exception.message)

    def test_aForwardThatNeverStartsIsStoppedAndRefused(self) -> None:
        self._setEnv("FAKE_KUBECTL_MODE", "hang")
        target = GatewayTunnelTarget(kubeContext="ctx", namespace="ns", clusterLabel="local:x")

        with self.assertRaises(LumeCliError) as caught:
            with GatewayTunnel(target, readyTimeoutSeconds=1.0):
                self.fail("a forward that never started was yielded")

        self.assertEqual(caught.exception.exitCode, ExitCode.dependencyError)
        self.assertIn("did not start within 1s", caught.exception.message)
        self.assertTrue(self._waitForStopped(), "the hung forward was left running")

    def test_aMissingKubectlNamesTheVariable(self) -> None:
        self._setEnv(KUBECTL_BIN_ENV_VAR, str(self._dir / "no-such-kubectl"))
        target = GatewayTunnelTarget(kubeContext="ctx", namespace="ns")

        with self.assertRaises(LumeCliError) as caught:
            with GatewayTunnel(target):
                self.fail("yielded without kubectl")

        self.assertEqual(caught.exception.exitCode, ExitCode.dependencyError)
        self.assertIn(KUBECTL_BIN_ENV_VAR, caught.exception.message)


if __name__ == "__main__":
    runTests()
