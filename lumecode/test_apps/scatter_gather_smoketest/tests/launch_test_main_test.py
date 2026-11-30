from __future__ import annotations

import os
import tempfile
import unittest
from contextlib import redirect_stderr
from io import StringIO

from lumecode.test_apps.scatter_gather_smoketest.launch_test_main import _formatProgressStatus
from lumecode.test_apps.scatter_gather_smoketest.launch_test_main import _percentileMs
from lumecode.test_apps.scatter_gather_smoketest.launch_test_main import _printLaunchError
from lumecode.test_apps.scatter_gather_smoketest.launch_test_main import buildParser
from lumecode.test_apps.scatter_gather_smoketest.launch_test_main import buildSubmission
from lumecode.test_apps.scatter_gather_smoketest.launch_test_main import main
from lumecode.test_apps.scatter_gather_smoketest.launch_test_main import validateArgs
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag
from lumecode.actgraph.local_state import local_state
from lumesof.actgraph import ClusterApiError

_IMAGES = [
    # Every launcher needs the cluster's UUID: there is no default cluster.
    "--cluster-id=5a0c1000-0000-4000-8000-0000000000c1",
    "--entrypoint-image=registry/entrypoint@sha256:abc",
    "--lcm-image=registry/lcm@sha256:def",
    "--gcd-image=registry/gcd@sha256:ghi",
    "--product-image=registry/product@sha256:jkl",
]


def _recordFakeCluster(clusterId: str, token: str) -> None:
    """What a `fake`-mode `lumectl` deploy records in the config directory the
    test points `LUMESOF_CONFIG_DIR` at: the cluster's row, then its fixed token."""
    with local_state.LocalStateStore.open() as store:
        store.upsertClusterForDeploy(
            clusterUuid=clusterId,
            clusterName="smoke-test-cluster",
            provider="local",
            kubeContext=None,
            namespace=None,
            clusterApiUrl=None,
            serviceIdentityAuthority="fake",
            provisionInputs={},
            deployInputs={},
            now=0,
        )
        store.writeFixedCapabilityToken(clusterId, token)


class LaunchTestMainTests(unittest.TestCase):
    def test_buildParserParsesTheClusterApiUrlAndTheRun(self) -> None:
        args = buildParser().parse_args(
            [
                *_IMAGES,
                "--cluster-api-url=http://127.0.0.1:8080",
                "--cluster-id=11111111-1111-1111-1111-111111111111",
                "--app-id=test-app",
                "--owner=test-owner@example.com",
                "--request-count=250",
                "--max-concurrency=4",
            ]
        )

        self.assertEqual(validateArgs(args), "http://127.0.0.1:8080")
        self.assertEqual(args.app_id, "test-app")
        self.assertEqual(args.owner, "test-owner@example.com")
        self.assertEqual(args.request_count, 250)
        self.assertEqual(args.max_concurrency, 4)
        self.assertEqual(args.entrypoint_image, "registry/entrypoint@sha256:abc")
        self.assertEqual(args.product_image, "registry/product@sha256:jkl")

    def test_buildParserUsesDefaultRequestCount(self) -> None:
        args = buildParser().parse_args(["--cluster-api-url=http://127.0.0.1:8080", *_IMAGES])

        self.assertEqual(args.request_count, 100)
        self.assertEqual(args.max_concurrency, 1)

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
                args = buildParser().parse_args(
                    ["--cluster-api-url=http://127.0.0.1:8080", flag, *_IMAGES]
                )
                with self.assertRaises(ValueError) as raised:
                    validateArgs(args)
                self.assertIn(f"{flag.split('=')[0]} no longer selects a cluster", str(raised.exception))
                self.assertIn("--cluster-api-url", str(raised.exception))

    def test_noClusterApiUrlIsRefused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            validateArgs(buildParser().parse_args(_IMAGES))
        self.assertIn("No cluster API URL", str(raised.exception))

    def test_enableDebugIsAcceptedAndListedInTheHelp(self) -> None:
        args = buildParser().parse_args(
            ["--cluster-api-url=http://127.0.0.1:8080", "--enable-debug", *_IMAGES]
        )
        self.assertEqual(validateArgs(args), "http://127.0.0.1:8080")
        self.assertTrue(args.enable_debug)
        self.assertIn("--enable-debug", buildParser().format_help())

    def test_mainRefusesARetiredFlagBeforeReachingAnyCluster(self) -> None:
        stderr = StringIO()
        with redirect_stderr(stderr):
            exitCode = main(["--flow-server=tcp://127.0.0.1:30070", *_IMAGES])
        self.assertEqual(exitCode, 1)
        self.assertIn("--flow-server no longer selects a cluster", stderr.getvalue())

    def test_buildSubmissionCarriesTheClusterFixedCapabilityToken(self) -> None:
        # A `fake`-mode submit reads the cluster's fixed token from this
        # machine's lumectl state, so point that state at a directory holding
        # one, the way a deploy would have left it.
        clusterId = "11111111-1111-1111-1111-111111111111"
        configDir = tempfile.TemporaryDirectory()
        self.addCleanup(configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir.name
        if previous is None:
            self.addCleanup(os.environ.pop, local_state.CONFIG_DIR_ENV_VAR, None)
        else:
            self.addCleanup(os.environ.__setitem__, local_state.CONFIG_DIR_ENV_VAR, previous)
        _recordFakeCluster(clusterId, "fixed-token")
        argv = [
            *_IMAGES,
            "--cluster-api-url=http://127.0.0.1:8080",
            f"--cluster-id={clusterId}",
            "--app-id=test-app",
            "--owner=test-owner@example.com",
        ]
        args = buildParser().parse_args(argv)
        dag = buildSyncDag(
            entrypointImage="registry/entrypoint@sha256:abc",
            lcmImage="registry/lcm@sha256:def",
            gcdImage="registry/gcd@sha256:ghi",
            productImage="registry/product@sha256:jkl",
        )

        submission = buildSubmission(args, dag)

        self.assertEqual(submission.capabilityToken, "fixed-token")
        self.assertEqual(submission.appId, "test-app")
        self.assertEqual(submission.owner, "test-owner@example.com")
        self.assertEqual(submission.serializedDag, dag.SerializeToString())
        self.assertFalse(submission.enableDebug)
        self.assertTrue(
            buildSubmission(buildParser().parse_args([*argv, "--enable-debug"]), dag).enableDebug
        )

    def test_percentileMsComputesExpectedValues(self) -> None:
        values = [1.0, 2.0, 3.0, 4.0, 5.0]

        self.assertEqual(_percentileMs(values, 0), 1.0)
        self.assertEqual(_percentileMs(values, 100), 5.0)
        self.assertEqual(_percentileMs(values, 50), 3.0)
        self.assertEqual(_percentileMs(values, 90), 4.6)
        self.assertEqual(_percentileMs(values, 99), 4.96)

    def test_printLaunchErrorFormatsAClusterApiRefusal(self) -> None:
        stderr = StringIO()
        with redirect_stderr(stderr):
            _printLaunchError(
                ClusterApiError(
                    code="FAILED_PRECONDITION",
                    message="app_id conflict: app_id='smoke-test-scatter-gather' is already used",
                    request_id="req-1",
                    retryable=False,
                    status=409,
                )
            )

        self.assertEqual(
            stderr.getvalue().strip(),
            "ERROR: the cluster API refused the request: FAILED_PRECONDITION (HTTP 409, "
            "request req-1): app_id conflict: app_id='smoke-test-scatter-gather' is already used",
        )

    def test_formatProgressStatusReportsWholePercentIncrements(self) -> None:
        self.assertEqual(
            _formatProgressStatus(10, 1000),
            "Progress: 1% (10/1000 requests complete)",
        )
        self.assertEqual(
            _formatProgressStatus(1, 50),
            "Progress: 2% (1/50 requests complete)",
        )

    def test_printLaunchErrorCallsOnlyTheSdksOwnNotReachableUnreachable(self) -> None:
        def printed(status: int) -> str:
            stderr = StringIO()
            with redirect_stderr(stderr):
                _printLaunchError(
                    ClusterApiError(
                        code="CLUSTER_NOT_REACHABLE",
                        message="no cluster at this address",
                        request_id="",
                        retryable=False,
                        status=status,
                    )
                )
            return stderr.getvalue().strip()

        # The SDK's own (status 0): nothing was sent.
        self.assertEqual(printed(0), "ERROR: the cluster API is unreachable: no cluster at this address")
        # An HTTP answer with the same code reached something: a refusal.
        self.assertEqual(
            printed(404),
            "ERROR: the cluster API refused the request: CLUSTER_NOT_REACHABLE (HTTP 404, "
            "request <none>): no cluster at this address",
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
