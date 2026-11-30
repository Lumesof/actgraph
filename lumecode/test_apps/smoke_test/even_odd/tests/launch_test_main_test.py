"""The even-odd launcher's command line: one cluster API URL, and nothing that names Flow Server."""

import contextlib
import io
import unittest

from lumecode.test_apps.smoke_test.even_odd.launch_test_main import buildLaunchRequest
from lumecode.test_apps.smoke_test.even_odd.launch_test_main import buildParser
from lumecode.test_apps.smoke_test.even_odd.launch_test_main import main

_IMAGES = [
    # Every launcher needs the cluster's UUID: there is no default cluster.
    "--cluster-id=5a0c1000-0000-4000-8000-0000000000c1",
    "--sorter-image=registry/sorter@sha256:abc",
    "--verifier-image=registry/verifier@sha256:def",
]


class LaunchTestMainTests(unittest.TestCase):
    def _request(self, *argv: str):
        return buildLaunchRequest(buildParser().parse_args([*_IMAGES, *argv]))

    def test_theClusterApiUrlAndEveryFlagReachTheRequest(self) -> None:
        request = self._request(
            "--cluster-api-url=http://127.0.0.1:8080",
            "--cluster-id=11111111-1111-1111-1111-111111111111",
            "--app-id=test-app",
            "--capability-token-file=/tmp/token",
        )

        self.assertEqual(request.clusterApiUrl, "http://127.0.0.1:8080")
        self.assertEqual(request.appId, "test-app")
        self.assertEqual(request.capabilityTokenFile, "/tmp/token")
        self.assertEqual(request.sorterImage, "registry/sorter@sha256:abc")
        self.assertEqual(request.verifierImage, "registry/verifier@sha256:def")

    def test_aManagedUrlAndAUnixSocketAreAccepted(self) -> None:
        for url in (
            "https://cluster-0f1e2d3c-4b5a-4978-8695-a4b3c2d1e0f9.0.origins.lumesof.dev",
            "unix:///tmp/cluster-api.sock",
        ):
            with self.subTest(url=url):
                self.assertEqual(self._request(f"--cluster-api-url={url}").clusterApiUrl, url)

    def test_aNodePoolIsRefused(self) -> None:
        # A job names no node pool (cluster shapes design §9).
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                self._request("--cluster-api-url=http://127.0.0.1:8080", "--node-pool=team-a")

    def test_everyRetiredDirectTargetFlagIsRefusedNamingTheClusterApiUrl(self) -> None:
        for flag in (
            "--public-host=127.0.0.1",
            "--flow-server=tcp://127.0.0.1:30070",
            "--config-service=tcp://127.0.0.1:30074",
            "--tls-ca-cert-path=/tmp/lumesof_roots.pem",
            "--tls",
            "--no-tls",
        ):
            with self.subTest(flag=flag):
                with self.assertRaises(ValueError) as raised:
                    self._request("--cluster-api-url=http://127.0.0.1:8080", flag)
                message = str(raised.exception)
                self.assertIn(f"{flag.split('=')[0]} no longer selects a cluster", message)
                self.assertIn("--cluster-api-url", message)
                self.assertIn("port-forward svc/cluster-api 8080:80", message)

    def test_noClusterApiUrlIsRefused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            self._request()
        self.assertIn("No cluster API URL: pass --cluster-api-url", str(raised.exception))

    def test_aFlowServerTargetIsNotAClusterApiUrl(self) -> None:
        for url in ("tcp://127.0.0.1:30070", "tls://10.0.0.1:50070", "127.0.0.1:30070"):
            with self.subTest(url=url):
                with self.assertRaises(ValueError) as raised:
                    self._request(f"--cluster-api-url={url}")
                self.assertIn("not cluster API URLs", str(raised.exception))

    def test_enableDebugReachesTheRequestAndIsOffByDefault(self) -> None:
        self.assertTrue(
            self._request("--cluster-api-url=http://127.0.0.1:8080", "--enable-debug").enableDebug
        )
        self.assertFalse(self._request("--cluster-api-url=http://127.0.0.1:8080").enableDebug)

    def test_enableDebugIsListedInTheHelp(self) -> None:
        self.assertIn("--enable-debug", buildParser().format_help())

    def test_mainRefusesARetiredFlagBeforeReachingAnyCluster(self) -> None:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            exitCode = main(["--public-host=127.0.0.1", *_IMAGES])
        self.assertEqual(exitCode, 2)
        self.assertIn("--public-host no longer selects a cluster", stderr.getvalue())


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
