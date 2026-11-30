import os
import tempfile
import unittest

from lumecode.test_apps.smoke_test.even_odd.smoke_flow import _SMOKE_DROPPED_VERDICT
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import _SMOKE_INIT_ARGS_THRESHOLD
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import SmokeCaseResult
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import SmokeLaunchRequest
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import buildEvenOddDag
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import buildSmokeCases
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import buildSmokeSubmission
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import CapabilityTokenError

_CLUSTER_ID = "11111111-1111-1111-1111-111111111111"
_FIXED_TOKEN = "fixed-token-for-the-smoke-cluster"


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


class SmokeFlowTests(unittest.TestCase):
    def setUp(self) -> None:
        # A `fake`-mode submit reads the cluster's fixed token from this
        # machine's lumectl state, so the tests point that state at a fresh
        # directory holding one token, the way a deploy would have left it.
        configDir = tempfile.TemporaryDirectory()
        self.addCleanup(configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir.name
        if previous is None:
            self.addCleanup(os.environ.pop, local_state.CONFIG_DIR_ENV_VAR, None)
        else:
            self.addCleanup(os.environ.__setitem__, local_state.CONFIG_DIR_ENV_VAR, previous)
        _recordFakeCluster(_CLUSTER_ID, _FIXED_TOKEN)

    def test_buildEvenOddDagSetsSyncIngressAndEgress(self) -> None:
        dag = self._dag()

        self.assertEqual(dag.graph_type, dag_pb2.SYNC)
        self.assertEqual(dag.dag_ingress.operator, "even-odd-sorter")
        self.assertEqual(dag.dag_ingress.port, "input")
        self.assertEqual(dag.dag_egress.operator, "even-odd-verifier")
        self.assertEqual(dag.dag_egress.port, "output")
        self.assertEqual([operator.name for operator in dag.operators], ["even-odd-sorter", "even-odd-verifier"])

    def test_buildEvenOddDagAuthorsSorterInitArgs(self) -> None:
        dag = self._dag()

        sorter = next(operator for operator in dag.operators if operator.name == "even-odd-sorter")
        # The DAG authors the no-op default; the submission overrides it.
        self.assertEqual(dict(sorter.init_args), {"threshold": "0"})
        verifier = next(
            operator for operator in dag.operators if operator.name == "even-odd-verifier"
        )
        self.assertEqual(dict(verifier.init_args), {})

    def test_buildSmokeCasesExpectsDropBelowThreshold(self) -> None:
        cases = buildSmokeCases()

        self.assertEqual(len(cases), 100)
        for number, expectedVerdict in cases:
            if number >= _SMOKE_INIT_ARGS_THRESHOLD:
                self.assertEqual(expectedVerdict, "pass")
            else:
                self.assertEqual(expectedVerdict, _SMOKE_DROPPED_VERDICT)

    def _launchRequest(self, *, clusterId: str = _CLUSTER_ID) -> SmokeLaunchRequest:
        return SmokeLaunchRequest(
            clusterApiUrl="http://127.0.0.1:8080",
            clusterId=clusterId,
            owner="smoke",
            appId="smoke-test-even-odd",
            sorterImage="registry/sorter@sha256:1111",
            verifierImage="registry/verifier@sha256:2222",
        )

    def _dag(self) -> dag_pb2.Dag:
        return buildEvenOddDag(
            sorterImage="registry/sorter@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            verifierImage="registry/verifier@sha256:2222222222222222222222222222222222222222222222222222222222222222",
        )

    def test_theSubmissionCarriesTheAppIdAndOwner(self) -> None:
        submission = buildSmokeSubmission(request=self._launchRequest(), dag=self._dag())

        self.assertEqual(submission.appId, "smoke-test-even-odd")
        self.assertEqual(submission.owner, "smoke")

    def test_theSubmissionCarriesTheClusterFixedCapabilityTokenAndTheOverride(self) -> None:
        dag = self._dag()
        submission = buildSmokeSubmission(request=self._launchRequest(), dag=dag)

        self.assertEqual(submission.capabilityToken, _FIXED_TOKEN)
        self.assertEqual(submission.serializedDag, dag.SerializeToString())
        self.assertEqual(
            submission.operatorInitArgsOverrides,
            {"even-odd-sorter": {"threshold": str(_SMOKE_INIT_ARGS_THRESHOLD)}},
        )

    def test_theSubmissionIsRefusedWhenNoTokenIsStoredForTheCluster(self) -> None:
        otherCluster = "22222222-2222-2222-2222-222222222222"

        with self.assertRaises(CapabilityTokenError) as raised:
            buildSmokeSubmission(request=self._launchRequest(clusterId=otherCluster), dag=self._dag())

        self.assertIn(otherCluster, str(raised.exception))

    def test_aCaseResultSaysWhyItFailed(self) -> None:
        self.assertIsNone(SmokeCaseResult(4, "pass", "pass").failure())
        self.assertEqual(
            SmokeCaseResult(4, "pass", "fail").failure(), "number=4: expected 'pass', got 'fail'"
        )
        self.assertEqual(
            SmokeCaseResult(4, "pass", "<error>", "ConnectionError: x").failure(),
            "number=4: expected 'pass', got '<error>' (ConnectionError: x)",
        )
        self.assertIsNotNone(SmokeCaseResult(4, _SMOKE_DROPPED_VERDICT, "pass").failure())


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
