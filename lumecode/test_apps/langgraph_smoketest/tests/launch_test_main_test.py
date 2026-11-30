from __future__ import annotations

import inspect
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from io import StringIO

from lumecode.test_apps.langgraph_smoketest.launch_test_main import _printLaunchError
from lumecode.test_apps.langgraph_smoketest.launch_test_main import buildParser
from lumecode.test_apps.langgraph_smoketest.launch_test_main import buildSubmission
from lumecode.test_apps.langgraph_smoketest.launch_test_main import main
from lumecode.test_apps.langgraph_smoketest.launch_test_main import validateArgs
from lumecode.test_apps.langgraph_smoketest.smoke_flow import buildSyncDag
from lumecode.actgraph.local_state import local_state
from lumesof.actgraph import ClusterApiError, SyncJobClient, opnet_types_pb2

_CLUSTER_API_URL = "--cluster-api-url=http://127.0.0.1:8080"
_IMAGE_ARGS = [
    # Every launcher needs the cluster's UUID: there is no default cluster.
    "--cluster-id=5a0c1000-0000-4000-8000-0000000000c1",
    "--entrypoint-image=registry/entrypoint@sha256:abc",
    "--langgraph-image=registry/langgraph@sha256:def",
    "--sink-image=registry/sink@sha256:ghi",
]
_PROTO = int(opnet_types_pb2.OpNetPayloadType.PROTO)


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


class LaunchTestMainTests(unittest.IsolatedAsyncioTestCase):
    def test_buildParserTakesTheClusterApiUrl(self) -> None:
        args = buildParser().parse_args([_CLUSTER_API_URL, "--app-id=test-app", *_IMAGE_ARGS])

        self.assertEqual(validateArgs(args), "http://127.0.0.1:8080")
        self.assertEqual(args.app_id, "test-app")
        self.assertEqual(args.langgraph_image, "registry/langgraph@sha256:def")
        self.assertEqual(args.sink_image, "registry/sink@sha256:ghi")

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
                args = buildParser().parse_args([_CLUSTER_API_URL, flag, *_IMAGE_ARGS])
                with self.assertRaises(ValueError) as raised:
                    validateArgs(args)
                self.assertIn(f"{flag.split('=')[0]} no longer selects a cluster", str(raised.exception))
                self.assertIn("--cluster-api-url", str(raised.exception))

    def test_noClusterApiUrlAndEnableDebugAreRefused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            validateArgs(buildParser().parse_args(_IMAGE_ARGS))
        self.assertIn("No cluster API URL", str(raised.exception))

        with self.assertRaises(ValueError) as raised:
            validateArgs(buildParser().parse_args([_CLUSTER_API_URL, "--enable-debug", *_IMAGE_ARGS]))
        self.assertIn("--enable-debug is no longer supported", str(raised.exception))

    def test_mainRefusesARetiredFlagBeforeReachingAnyCluster(self) -> None:
        stderr = StringIO()
        with redirect_stderr(stderr):
            exitCode = main(["--public-host=127.0.0.1", *_IMAGE_ARGS])
        self.assertEqual(exitCode, 1)
        self.assertIn("--public-host no longer selects a cluster", stderr.getvalue())

    def test_buildSubmissionCarriesTheClusterFixedCapabilityToken(self) -> None:
        clusterId = "11111111-1111-1111-1111-111111111111"
        configDir = tempfile.TemporaryDirectory()
        self.addCleanup(configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir.name
        try:
            _recordFakeCluster(clusterId, "fixed-token")
            args = buildParser().parse_args(
                [*_IMAGE_ARGS, _CLUSTER_API_URL, f"--cluster-id={clusterId}", "--app-id=test-app"]
            )
            dag = buildSyncDag(
                entrypointImage="registry/entrypoint@sha256:abc",
                langgraphImage="registry/langgraph@sha256:def",
                sinkImage="registry/sink@sha256:ghi",
            )
            submission = buildSubmission(args, dag)
        finally:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.assertEqual(submission.capabilityToken, "fixed-token")
        self.assertEqual(submission.appId, "test-app")
        self.assertEqual(submission.serializedDag, dag.SerializeToString())

    def test_theScenarioCallsTheSdkClientWithItsOwnSignature(self) -> None:
        """`smoke_flow.async_call`, shared with the standalone driver, calls the
        SDK's `SyncJobClient.async_call` directly: every keyword it passes is one
        the SDK's call takes."""
        inspect.signature(SyncJobClient.async_call).bind(
            object(),
            payload=b"x",
            payloadTypeUrl="type.googleapis.com/x.Request",
            payloadSerializationFormat=_PROTO,
            timeoutMs=60_000,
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
