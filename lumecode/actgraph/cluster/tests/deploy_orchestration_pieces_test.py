"""The deploy's kubectl sequence, pinned, and the re-entrant pieces Cluster
Manager's deploy steps run (Cluster Manager design section 11.3).

Every test runs the real `DeployOrchestrator` against a recording command
runner that answers as a GKE cluster; only Google CA Service, the one
dependency TLS issuance has outside the cluster, is stubbed. Nothing here needs
a cluster or minikube, so this target is not `manual` and CI runs it.
"""

import base64
from collections.abc import Callable
import contextlib
import dataclasses
import datetime
import hashlib
import io
import json
import logging
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest
from urllib import error as urllib_error
from urllib import request as urllib_request

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
import yaml

from lumecode.iam.common.testing.token_env_fixture import testTokenEnv
from lumecode.actgraph.cluster.components import (
    CLUSTER_API_REACHABILITY_CONFIG_KEY,
    FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
    FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE,
    OPERATOR_IMAGE_PULL_SECRET_NAME,
    SECURITY_CONTROLLER_COMPONENT_ID,
    SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY,
    SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
    SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH,
    SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
)
from lumecode.actgraph.cluster.cluster_command_library import buildDeployRequest
from lumecode.actgraph.cluster.materialize_cluster_manifests import buildCluster
from lumecode.actgraph.cluster.deploy_orchestration import (
    CAS_REQUEST_TIMEOUT_SECS,
    DEPLOY_INPUT_EXCLUDED_FIELDS,
    TLS_ISSUANCE_CAUSE_MAX_CHARS,
    RETIRED_EXPOSURE_SERVICE_NAMES,
    SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
    SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY,
    SECURITY_CONTROLLER_CLUSTER_SECRET_KEY,
    SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY,
    CommandRunner,
    DeployOrchestrator,
    PreparedTargets,
    _ExistingSecret,
    _TlsIssueResult,
    deployInputsFromRequest,
)
from lumecode.actgraph.cluster.models import (
    ApplyDeploymentPlanRequest,
    DeployRequest,
    SecurityControllerTrust,
    TlsServerRequirement,
)
from lumecode.actgraph.cluster.local_state_recorder import LocalStateDeployRecorder
from lumecode.actgraph.cluster.models import CLUSTER_API_LOCAL_PORT
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")

_log = logging.getLogger(__name__)

# The cluster the requests below deploy, a UUID as the fake authority requires.
_TEST_FAKE_MODE_CLUSTER_ID = "44444444-4444-4444-4444-444444444444"
# A principal in the cluster-infrastructure form `parseServicePrincipal` accepts.
_TEST_DEFAULT_IDENTITY = (
    "service:lumeflow-default@"
    "11111111-1111-1111-1111-111111111111-cluster.lumesof.dev"
)


# What `kubectl get endpoints kubernetes -n default -o json` prints on a
# minikube cluster: the API server on the node's address and port. The deploy
# reads it before every render (the gateway's API-server egress, boundary
# design section 13), so the recording runner answers it as a cluster does.
_KUBE_API_ENDPOINTS_JSON = (
    '{"kind": "Endpoints", "apiVersion": "v1", "metadata": {"name": "kubernetes", '
    '"namespace": "default"}, "subsets": [{"addresses": [{"ip": "192.168.49.2"}], '
    '"ports": [{"name": "https", "port": 8443, "protocol": "TCP"}]}]}'
)


def _isKubeApiEndpointsRead(command: list[str]) -> bool:
    return "get" in command and "endpoints" in command and "kubernetes" in command


class _RecordingCommandRunner(CommandRunner):
    """A `CommandRunner` that records every argv and stdin payload it is handed
    and answers every capture with empty output: for `kubectl get secret
    --ignore-not-found`, exactly what a cluster without that Secret prints."""

    def __init__(self) -> None:
        self.commands: list[list[str]] = []
        self.inputs: list[str] = []

    def runCommand(self, *, command: list[str], cwd=None) -> None:
        _ = cwd
        self.commands.append(list(command))

    def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
        _ = cwd
        self.commands.append(list(command))
        self.inputs.append(input_text)

    def captureCommand(self, *, command: list[str], cwd=None) -> str:
        _ = cwd
        self.commands.append(list(command))
        if _isKubeApiEndpointsRead(command):
            return _KUBE_API_ENDPOINTS_JSON
        return ""


# --- The deploy's kubectl sequence, pinned (Cluster Manager design section 11.3) ---

# The origin address the recording runner answers with on a public cluster: the
# only load balancer a deploy reads (boundary design sections 6.3 and 13).
_ARGV_TEST_PUBLIC_VIPS = {"cluster-api-origin": "34.1.1.9"}


class _ClusterAnsweringRunner(_RecordingCommandRunner):
    """The recording runner, answering as a GKE cluster whose origin load
    balancer is up: each `get service/<name> -o jsonpath` with that Service's
    address (or nothing for a Service named in `absent_vips`). Every `gcloud
    compute` command fails the test: a deploy reserves no address and creates
    no subnet (boundary design section 13). Every other command is recorded
    and answered as the base runner answers it."""

    def __init__(self, *, absent_vips: frozenset[str] = frozenset(), **kwargs) -> None:
        super().__init__(**kwargs)
        self.absentVips = set(absent_vips)

    def _refuseComputeCommand(self, command: list[str]) -> None:
        if command[:2] == ["gcloud", "compute"]:
            raise AssertionError(f"a deploy must reserve no address or subnet: {command}")

    def runCommand(self, *, command: list[str], cwd=None) -> None:
        self._refuseComputeCommand(command)
        super().runCommand(command=command, cwd=cwd)

    def captureCommand(self, *, command: list[str], cwd=None) -> str:
        self._refuseComputeCommand(command)
        for argument in command:
            if argument.startswith("service/") and "get" in command:
                self.commands.append(list(command))
                name = argument.removeprefix("service/")
                if name in self.absentVips:
                    return ""
                return _ARGV_TEST_PUBLIC_VIPS[name]
        return super().captureCommand(command=command, cwd=cwd)


class _CaServiceStubOrchestrator(DeployOrchestrator):
    """The real orchestrator with Google CA Service, the one external
    dependency TLS issuance has, answering every requirement with a fixed
    chain; the key generation it would run (openssl) is skipped with it."""

    def _issueTlsRequirement(
        self,
        *,
        request: DeployRequest,
        requirement: TlsServerRequirement,
        accessToken: str,
        public_vip_by_service: dict[str, str] | None = None,
    ) -> _TlsIssueResult:
        return _TlsIssueResult(
            requirement=requirement,
            key_pem="KEY\n",
            full_chain_pem="CERT\nISSUER\nROOT\n",
            root_ca_pem="ROOT",
            issuing_chain_pem="ISSUER\nROOT",
        )


def _clusterManagerShapedRequest(*, reachability: str = "private", **overrides) -> DeployRequest:
    """A GKE deploy as Cluster Manager's `_buildDeployRequest` builds one: the
    `fake` authority by default with no Security Controller material, the
    Kubernetes executor, the Lumesof registry and TLS, and Cluster Manager's
    own CA Service token, which its every issuing call carries. Private unless
    `reachability` says otherwise."""
    fields = dict(
        shape=_TEST_SHAPE,
        provider_id="gke",
        kube_context="gke_p_us-central1_c1",
        namespace="lumeflow-demo",
        public_host="34.118.0.9",
        gcloud_access_token="token-123",
        cas_access_token="cm-cas-token",
        cluster_id="44444444-4444-4444-4444-444444444444",
        cluster_name="c1",
        topology_region="us-central1",
        executor_type="kubernetes",
        oci_registry_type="gcr",
        registry_base="registry.example/lumeflow",
        image_tag="test-tag",
        require_tls=True,
        cluster_default_workload_identity=_TEST_DEFAULT_IDENTITY,
        config={
            "project_id": "p",
            "region": "us-central1",
            # The public export has no default CA Service project.
            "privateca.project_id": "example-ca-project",
            CLUSTER_API_REACHABILITY_CONFIG_KEY: reachability,
        },
    )
    fields.update(overrides)
    return DeployRequest(**fields)


def _normalizedArgv(commands: list[list[str]]) -> list[list[str]]:
    """Each argv with the per-run temporary manifest path replaced."""
    temporaryRoot = tempfile.gettempdir()
    return [
        ["<tmpfile>" if str(argument).startswith(temporaryRoot) else str(argument) for argument in command]
        for command in commands
    ]


def _stdinManifestNames(inputs: list[str]) -> list[str]:
    """`kind/name` of each manifest piped through stdin, in order."""
    names = []
    for payload in inputs:
        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError:
            names.append("Namespace(yaml)")
            continue
        names.append(f"{parsed.get('kind')}/{parsed.get('metadata', {}).get('name')}")
    return names


class DeployKubectlSequenceTest(unittest.TestCase):
    """`lumectl`'s `deploy()`, end to end against a recording runner, issues
    exactly the commands it issued before the Cluster Manager prepare and
    finish steps were cut out of it (captured at #7887's head)."""

    def setUp(self) -> None:
        self._configDir = tempfile.TemporaryDirectory(prefix="deploy_kubectl_sequence_test_")
        self.addCleanup(self._configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = self._configDir.name

        def _restore() -> None:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.addCleanup(_restore)

    def test_deployComposesPrepareObserveTlsPlanAndFinishInOrder(self) -> None:
        runner = _ClusterAnsweringRunner()
        applied: list[ApplyDeploymentPlanRequest] = []
        commandsBeforeApply: list[int] = []

        def _applyPlan(*, request: ApplyDeploymentPlanRequest) -> None:
            commandsBeforeApply.append(len(runner.commands))
            applied.append(request)

        _CaServiceStubOrchestrator(
            command_runner=runner,
            sleep_fn=lambda seconds: None,
            apply_deployment_plan_fn=_applyPlan,
        ).deploy(request=_clusterManagerShapedRequest(reachability="public"))

        argv = _normalizedArgv(runner.commands)
        logging.getLogger(__name__).info("deploy argv:\n%s", json.dumps(argv, indent=1))
        logging.getLogger(__name__).info("deploy stdin:\n%s", json.dumps(_stdinManifestNames(runner.inputs), indent=1))
        self.assertEqual(argv, _EXPECTED_DEPLOY_ARGV)
        self.assertEqual(_stdinManifestNames(runner.inputs), _EXPECTED_DEPLOY_STDIN)
        self.assertEqual(len(applied), 1)
        # The gateway's retired Deployment is deleted, and waited for, before
        # the plan applies the StatefulSet that replaces it (boundary design
        # section 11.1): two gateways would poll one return-consumer handle.
        deleteGateway = argv.index(
            [*_K, "-n", "lumeflow-demo", "delete", "deployment", "cluster-api", "--ignore-not-found=true", "--cascade=foreground", "--wait=true", "--timeout=300s"]
        )
        self.assertLess(deleteGateway, commandsBeforeApply[0])

    def test_deployFailsBeforeThePlanWhenTheRetiredGatewayDeleteTimesOut(self) -> None:
        # kubectl's `delete --timeout` exits 1 when the Deployment's pod never
        # leaves the API (a pod on a NotReady node): `lumectl deploy` fails
        # there, naming the Deployment, and applies no plan (boundary design
        # section 11.1).
        class _StuckGatewayPodRunner(_ClusterAnsweringRunner):
            def runCommand(self, *, command: list[str], cwd=None) -> None:
                super().runCommand(command=command, cwd=cwd)
                verb = command.index("delete") if "delete" in command else len(command)
                if command[verb:verb + 3] == ["delete", "deployment", "cluster-api"]:
                    raise subprocess.CalledProcessError(
                        1,
                        command,
                        stderr='error: timed out waiting for the condition on deployments/cluster-api',
                    )

        runner = _StuckGatewayPodRunner()
        applied: list[ApplyDeploymentPlanRequest] = []

        def _applyPlan(*, request: ApplyDeploymentPlanRequest) -> None:
            applied.append(request)

        with self.assertRaises(RuntimeError) as raised:
            _CaServiceStubOrchestrator(
                command_runner=runner,
                sleep_fn=lambda seconds: None,
                apply_deployment_plan_fn=_applyPlan,
            ).deploy(request=_clusterManagerShapedRequest(reachability="public"))

        message = str(raised.exception)
        _log.info("deploy failed as expected: %s", message)
        self.assertIn("retired Deployment cluster-api", message)
        self.assertIn("its pod has not exited", message)
        self.assertIn("timed out waiting for the condition", message)
        # The access token is in the argv; the message carries none of it.
        self.assertNotIn("token-123", message)
        self.assertEqual(applied, [])
        # The delete was the last command: nothing after it ran.
        self.assertEqual(
            _normalizedArgv(runner.commands)[-1],
            [*_K, "-n", "lumeflow-demo", "delete", "deployment", "cluster-api", "--ignore-not-found=true", "--cascade=foreground", "--wait=true", "--timeout=300s"],
        )


# `deploy()`'s every command, in order, for a public cluster. Captured at #7887's
# head (6321638e9) and pinned by PR 7b; changed by #8011 only where
# the load balancers were: no address is reserved, the retired Services are
# deleted, and the origin is the one load balancer applied, waited for and read.
# The render reads the `default/kubernetes` Endpoints first (the gateway's
# API-server egress, boundary design section 13).
_K = ["kubectl", "--context", "gke_p_us-central1_c1", "--request-timeout=60s", "--token", "token-123"]
_EXPECTED_DEPLOY_ARGV: list[list[str]] = [
    ["kubectl", "config", "use-context", "gke_p_us-central1_c1"],
    [*_K, "get", "--raw=/readyz"],
    [*_K, "get", "nodes"],
    [*_K, "wait", "--for=condition=Ready", "nodes", "--all", "--timeout=10s"],
    [*_K, "-n", "lumeflow-demo", "get", "secret", "fake-identity-authority-keys", "-o", "json", "--ignore-not-found"],
    [*_K, "-n", "lumeflow-demo", "get", "secret", "fake-capability-token", "-o", "json", "--ignore-not-found"],
    [*_K, "-n", "lumeflow-demo", "get", "secret", "security-controller-bootstrap", "-o", "json", "--ignore-not-found"],
    [*_K, "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "get", "serviceaccount", "default"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "patch", "serviceaccount", "default", "-p", "{\"imagePullSecrets\": [{\"name\": \"gar-pull\"}]}"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "delete", "service", *RETIRED_EXPOSURE_SERVICE_NAMES, "--ignore-not-found=true", "--wait=false"],
    [*_K, "-n", "lumeflow-demo", "delete", "deployment", "cluster-api", "--ignore-not-found=true", "--cascade=foreground", "--wait=true", "--timeout=300s"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "<tmpfile>"],
    [*_K, "-n", "lumeflow-demo", "wait", "service/cluster-api-origin", "--for=jsonpath={.status.loadBalancer.ingress[0].ip}", "--timeout=600s"],
    [*_K, "-n", "lumeflow-demo", "get", "service/cluster-api-origin", "-o", "jsonpath={.status.loadBalancer.ingress[0].ip}"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "apply", "-f", "-"],
    [*_K, "-n", "default", "get", "endpoints", "kubernetes", "-o", "json"],
    [*_K, "-n", "lumeflow-demo-operators", "apply", "-f", "-"],
    [*_K, "-n", "lumeflow-demo", "get", "pods"],
    [*_K, "-n", "lumeflow-demo", "get", "job", "flow-db-bootstrap-cluster"],
]
_EXPECTED_DEPLOY_STDIN: list[str] = [
    "Namespace(yaml)",
    "Secret/gar-pull",
    "Secret/fake-identity-authority-keys",
    "Secret/fake-capability-token",
    "Secret/security-controller-bootstrap",
    "Secret/opnet-substrate-tls",
    "Secret/config-query-server-tls",
    "Secret/opnet-server-tls",
    "Secret/executor-control-tls",
    "Secret/flow-server-tls",
    "Secret/lumeflow-tls-trust",
    "Secret/gar-pull",
]


class _SecretStoreRunner(_ClusterAnsweringRunner):
    """`_ClusterAnsweringRunner` with a namespace's Secrets kept: every Secret
    piped to `kubectl apply -f -` is stored (its data and annotations), one
    piped to `kubectl create -f -` is stored only when no Secret of that name
    exists and otherwise fails as kubectl does (`AlreadyExists`, exit 1), and
    `kubectl get secret <name>... -o json --ignore-not-found` answers from the
    store as kubectl does: one Secret for one name, a `List` for several,
    nothing for a name not there."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.store: dict[str, dict] = {}
        self.appliedSecretNames: list[str] = []

    def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
        super().runCommandWithInput(command=command, input_text=input_text, cwd=cwd)
        try:
            manifest = json.loads(input_text)
        except json.JSONDecodeError:
            return
        if isinstance(manifest, dict) and manifest.get("kind") == "Secret":
            name = manifest["metadata"]["name"]
            if "create" in command and name in self.store:
                raise subprocess.CalledProcessError(
                    1, command, stderr=f'Error from server (AlreadyExists): secrets "{name}" already exists'
                )
            self.store[name] = manifest
            self.appliedSecretNames.append(name)

    def captureCommand(self, *, command: list[str], cwd=None) -> str:
        for index in range(len(command) - 2):
            if command[index : index + 2] != ["get", "secret"]:
                continue
            self.commands.append(list(command))
            names = []
            for argument in command[index + 2 :]:
                if argument.startswith("-"):
                    break
                names.append(argument)
            found = [self.store[name] for name in names if name in self.store]
            if not found:
                return ""
            if len(names) == 1:
                return json.dumps(found[0])
            return json.dumps({"apiVersion": "v1", "kind": "List", "items": found})
        return super().captureCommand(command=command, cwd=cwd)

    def secretValue(self, name: str, key: str) -> bytes:
        return base64.b64decode(self.store[name]["data"][key])


class _Clock:
    def __init__(self) -> None:
        self.now = datetime.datetime(2026, 11, 5, 12, 0, tzinfo=datetime.timezone.utc)

    def __call__(self) -> datetime.datetime:
        return self.now


class ClusterManagerDeployPiecesTest(unittest.TestCase):
    """The re-entrant pieces Cluster Manager's deploy steps run (design section
    11.3), each the real orchestrator against a recording runner that answers
    as a GKE cluster and keeps the Secrets applied to it."""

    # A throwaway config directory, so "no local state" is asserted against an
    # empty one.
    setUp = DeployKubectlSequenceTest.setUp

    def _orchestrator(self, runner: CommandRunner, clock: _Clock | None = None) -> DeployOrchestrator:
        return _CaServiceStubOrchestrator(
            command_runner=runner, sleep_fn=lambda seconds: None, now_fn=clock or _Clock(),
        )

    def test_kubectlNamesTheKubeconfigOnlyWhenTheRequestCarriesOne(self) -> None:
        orchestrator = DeployOrchestrator()
        self.assertEqual(orchestrator._kubectlCommand(request=_clusterManagerShapedRequest())[-1], "token-123")
        self.assertEqual(
            orchestrator._kubectlCommand(request=_clusterManagerShapedRequest(kubeconfig_path="/run/k.yaml"))[-1],
            "--kubeconfig=/run/k.yaml",
        )

    def test_observeClusterReadyIsOneLookWithoutRetrying(self) -> None:
        class _NodesRunner(_RecordingCommandRunner):
            def __init__(self, *, nodes: str, refuse: bool) -> None:
                super().__init__()
                self.nodes = nodes
                self.refuse = refuse

            def captureCommand(self, *, command: list[str], cwd=None) -> str:
                self.commands.append(list(command))
                if self.refuse:
                    raise subprocess.CalledProcessError(1, command, stderr="connection refused")
                return self.nodes if "nodes" in command else "ok"

        for nodes, refuse, ready in (("True\nFalse\n", False, True), ("False\n", False, False), ("", True, False)):
            with self.subTest(nodes=nodes, refuse=refuse):
                runner = _NodesRunner(nodes=nodes, refuse=refuse)
                self.assertEqual(
                    self._orchestrator(runner).observeClusterReady(request=_clusterManagerShapedRequest()), ready,
                )
                self.assertLessEqual(len(runner.commands), 2)

    def test_prepareClusterStartGeneratesAuthoritySecretsOnceAndMintsEachRun(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)

        orchestrator.prepareClusterStart(request=_clusterManagerShapedRequest())

        self.assertEqual(
            runner.appliedSecretNames,
            [
                OPERATOR_IMAGE_PULL_SECRET_NAME,
                FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
                SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
                SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
            ],
        )
        bootstrap = runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]
        self.assertEqual(
            bootstrap["metadata"]["annotations"],
            {"lumesof.dev/bootstrap-token-issued-at": clock.now.isoformat()},
        )
        firstToken = runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY)
        root = runner.secretValue(FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME, FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE)
        clusterSecret = runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_CLUSTER_SECRET_KEY)
        fixedToken = runner.secretValue(SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME, SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY)
        # No load balancer on a private cluster, and nothing waited for.
        self.assertEqual(sum(1 for command in runner.commands if "<tmpfile>" in _normalizedArgv([command])[0]), 0)
        self.assertFalse(any("wait" in command for command in runner.commands))
        # Never `lumectl`'s local state.
        self.assertFalse((local_state.configDir() / local_state.DATABASE_FILE_NAME).exists())

        runner.appliedSecretNames.clear()
        clock.now += datetime.timedelta(minutes=10)
        orchestrator.prepareClusterStart(request=_clusterManagerShapedRequest())

        # The authority's Secrets are not generated again; the token is minted again.
        self.assertEqual(
            runner.appliedSecretNames, [OPERATOR_IMAGE_PULL_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME],
        )
        self.assertEqual(runner.secretValue(FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME, FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE), root)
        self.assertEqual(
            runner.secretValue(SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME, SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY),
            fixedToken,
        )
        self.assertEqual(
            runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_CLUSTER_SECRET_KEY),
            clusterSecret,
        )
        self.assertNotEqual(
            runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY),
            firstToken,
        )
        self.assertEqual(
            runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"],
            {"lumesof.dev/bootstrap-token-issued-at": clock.now.isoformat()},
        )

    def test_aStaleBootstrapTokenIsReMintedBeforeTheSecurityControllerWave(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_clusterManagerShapedRequest())
        firstToken = runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY)
        clusterSecret = runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_CLUSTER_SECRET_KEY)
        runner.appliedSecretNames.clear()

        # Half the two-hour lifetime gone, not more: kept.
        clock.now += datetime.timedelta(hours=1)
        self.assertFalse(orchestrator.refreshBootstrapTokenIfStale(request=_clusterManagerShapedRequest()))
        self.assertEqual(runner.appliedSecretNames, [])

        # Past half: re-minted under the same root, the cluster secret kept.
        clock.now += datetime.timedelta(seconds=1)
        self.assertTrue(orchestrator.refreshBootstrapTokenIfStale(request=_clusterManagerShapedRequest()))
        self.assertEqual(runner.appliedSecretNames, [SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME])
        self.assertNotEqual(
            runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY),
            firstToken,
        )
        self.assertEqual(
            runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_CLUSTER_SECRET_KEY),
            clusterSecret,
        )
        self.assertEqual(
            runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"],
            {"lumesof.dev/bootstrap-token-issued-at": clock.now.isoformat()},
        )

        # A bootstrap Secret `lumectl` wrote carries no issue time: re-minted.
        del runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"]
        self.assertTrue(orchestrator.refreshBootstrapTokenIfStale(request=_clusterManagerShapedRequest()))

    def test_anUnreadableIssueTimeIsStaleAndReMinted(self) -> None:
        """An issue-time annotation that does not parse, or parses to a naive
        timestamp no aware clock can be compared with, means the same as a
        missing one: the token is re-minted, not the deploy failed."""
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_clusterManagerShapedRequest())

        for issuedAt in ("not-a-timestamp", "2026-11-05T12:00:00"):
            with self.subTest(issuedAt=issuedAt):
                runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"] = {
                    "lumesof.dev/bootstrap-token-issued-at": issuedAt,
                }
                staleToken = runner.secretValue(
                    SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY
                )
                runner.appliedSecretNames.clear()

                self.assertTrue(orchestrator.refreshBootstrapTokenIfStale(request=_clusterManagerShapedRequest()))

                self.assertEqual(runner.appliedSecretNames, [SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME])
                self.assertNotEqual(
                    runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY),
                    staleToken,
                )
                self.assertEqual(
                    runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"],
                    {"lumesof.dev/bootstrap-token-issued-at": clock.now.isoformat()},
                )

    def test_aFailedSecretReadNamesTheSecretAndStderrButNeverTheArgv(self) -> None:
        """A Secret read that keeps failing stops the prepare with the Secret
        named and kubectl's stderr, and without the argv: a subprocess error's
        text is its argv, and the argv carries `--token`."""

        class _RefusingSecretsRunner(_ClusterAnsweringRunner):
            def __init__(self, *, error) -> None:
                super().__init__()
                self.error = error

            def captureCommand(self, *, command: list[str], cwd=None) -> str:
                if "secret" in command and "get" in command:
                    self.commands.append(list(command))
                    raise self.error(command)
                return super().captureCommand(command=command, cwd=cwd)

        errors = {
            "failed": lambda command: subprocess.CalledProcessError(
                1, command, "", "Error from server (Forbidden): secrets is forbidden",
            ),
            "timed out": lambda command: subprocess.TimeoutExpired(
                command, 60, output="", stderr="Unable to connect to the server: i/o timeout",
            ),
        }
        for label, error in errors.items():
            with self.subTest(label):
                runner = _RefusingSecretsRunner(error=error)
                with self.assertRaises(ValueError) as raised:
                    self._orchestrator(runner).prepareClusterStart(request=_clusterManagerShapedRequest())

                message = str(raised.exception)
                _log.info(f"refused ({label}): {message}")
                self.assertTrue(any("--token" in command for command in runner.commands))
                self.assertNotIn("token-123", message)
                self.assertNotIn("--token", message)
                self.assertNotIn("--context", message)
                self.assertIn(repr(FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME), message)
                self.assertIn("Forbidden" if label == "failed" else "i/o timeout", message)
                self.assertIsInstance(raised.exception.__cause__, subprocess.SubprocessError)
                # Nothing applied after a read that could not tell "absent" from "failed".
                self.assertEqual(runner.inputs, [])

    def test_observePreparedClusterIsNoneUntilThePublicOriginHasAnAddress(self) -> None:
        public = _clusterManagerShapedRequest(reachability="public")
        runner = _ClusterAnsweringRunner(absent_vips=frozenset({"cluster-api-origin"}))
        self.assertIsNone(self._orchestrator(runner).observePreparedCluster(request=public))
        # Read only: no create, no apply, no wait.
        self.assertFalse(any("create" in c or "apply" in c or "wait" in c for c in runner.commands))

        runner = _ClusterAnsweringRunner()
        prepared = self._orchestrator(runner).observePreparedCluster(request=public)

        self.assertEqual(
            prepared,
            PreparedTargets(
                public_vip_by_service={"cluster-api-origin": "34.1.1.9"},
                external_hosts=(),
                internal_hosts=(),
            ),
        )
        # The origin's address is the one read: no other Service has one.
        self.assertEqual(
            [command[command.index("get"):][:2] for command in runner.commands],
            [["get", "service/cluster-api-origin"]],
        )

    def test_aPrivateClusterIsPreparedWithoutReadingAnyAddress(self) -> None:
        # Every cluster Service but the public origin is internal (boundary
        # design section 13), so a private cluster has nothing to wait for.
        runner = _ClusterAnsweringRunner()
        prepared = self._orchestrator(runner).observePreparedCluster(request=_clusterManagerShapedRequest())
        self.assertEqual(
            prepared, PreparedTargets(public_vip_by_service={}, external_hosts=(), internal_hosts=())
        )
        self.assertEqual(runner.commands, [])

    def test_prepareReservesNoAddressAndAppliesOnlyTheOriginLoadBalancer(self) -> None:
        # `_ClusterAnsweringRunner` fails on any `gcloud compute` command, so a
        # reservation or subnet creation fails this test before an assertion.
        for reachability, expectedLoadBalancers in (("private", []), ("public", ["cluster-api-origin"])):
            with self.subTest(reachability=reachability):
                runner = _SecretStoreRunner()
                applied: list[dict] = []

                class _ApplyRecordingOrchestrator(_CaServiceStubOrchestrator):
                    def _applyYaml(self, *, request, namespace, content):
                        applied.extend(json.loads(content)["items"])
                        super()._applyYaml(request=request, namespace=namespace, content=content)

                orchestrator = _ApplyRecordingOrchestrator(
                    command_runner=runner, sleep_fn=lambda seconds: None, now_fn=_Clock()
                )
                orchestrator.prepareClusterStart(
                    request=_clusterManagerShapedRequest(reachability=reachability)
                )

                self.assertFalse(any(command[:1] == ["gcloud"] for command in runner.commands))
                self.assertEqual(
                    [
                        item["metadata"]["name"]
                        for item in applied
                        if item.get("kind") == "Service"
                        and item["spec"].get("type") in ("LoadBalancer", "NodePort")
                    ],
                    expectedLoadBalancers,
                )
                # The Services earlier deploys rendered for outside clients are
                # deleted, since `kubectl apply` prunes nothing.
                deletes = [command for command in runner.commands if "delete" in command]
                self.assertEqual(len(deletes), 2)
                for name in (
                    "opnet-server-internal",
                    "opnet-substrate-replica0-internal",
                    "opnet-substrate-replica4-internal",
                    "opnet-substrate-replica0-node-external",
                ):
                    self.assertIn(name, deletes[0])
                self.assertEqual(
                    deletes[0][deletes[0].index("delete"):],
                    ["delete", "service", *RETIRED_EXPOSURE_SERVICE_NAMES, "--ignore-not-found=true", "--wait=false"],
                )
                # And the gateway's retired Deployment, waited for until its
                # pod is gone: Cluster Manager's deploy applies the StatefulSet
                # after this step (boundary design section 11.1).
                self.assertEqual(
                    deletes[1][deletes[1].index("delete"):],
                    ["delete", "deployment", "cluster-api", "--ignore-not-found=true", "--cascade=foreground", "--wait=true", "--timeout=300s"],
                )

    def test_preparedTargetsRoundTripJson(self) -> None:
        prepared = self._orchestrator(_ClusterAnsweringRunner()).observePreparedCluster(
            request=_clusterManagerShapedRequest(reachability="public")
        )
        carried = json.loads(json.dumps(prepared.toJson()))
        self.assertEqual(PreparedTargets.fromJson(carried), prepared)

    def test_aCheckpointWrittenBeforeTheInternalServicesStillParses(self) -> None:
        # A deploy step checkpointed by a Cluster Manager from before boundary
        # design section 13 carries the retired keys; they are ignored.
        carried = {
            "internal_opnet_server_target": "tls://10.1.0.100:50052",
            "internal_replica_targets": ["tls://10.1.0.101:50062"],
            "flow_server_public_target": "tls://34.1.1.1:50070",
            "config_service_public_target": "tls://34.1.1.2:50074",
            "internal_vip_by_service": {"opnet-server-internal": "10.1.0.100"},
            "public_vip_by_service": {"cluster-api-origin": "34.1.1.9"},
            "external_hosts": ["34.118.0.9"],
            "internal_hosts": [],
        }
        self.assertEqual(
            PreparedTargets.fromJson(carried),
            PreparedTargets(
                public_vip_by_service={"cluster-api-origin": "34.1.1.9"},
                external_hosts=("34.118.0.9",),
                internal_hosts=(),
            ),
        )

    def test_issueClusterTlsCertifiesThePreparedHostsAndVips(self) -> None:
        issued: list[tuple[DeployRequest, dict, dict]] = []

        class _RecordingCaOrchestrator(_CaServiceStubOrchestrator):
            def _issueTlsRequirement(self, *, request, requirement, accessToken, public_vip_by_service=None):
                issued.append((request, dict(public_vip_by_service or {})))
                return super()._issueTlsRequirement(
                    request=request, requirement=requirement, accessToken=accessToken,
                )

        runner = _SecretStoreRunner()
        orchestrator = _RecordingCaOrchestrator(command_runner=runner, sleep_fn=lambda seconds: None, now_fn=_Clock())
        public = _clusterManagerShapedRequest(reachability="public", external_hosts=("34.118.0.9",))
        orchestrator.prepareClusterStart(request=public)
        prepared = orchestrator.observePreparedCluster(request=public)
        runner.appliedSecretNames.clear()

        orchestrator.issueClusterTls(request=public, prepared=prepared)

        self.assertTrue(issued)
        for request, publicVips in issued:
            # The request's own hosts: no load balancer adds one any more.
            self.assertEqual(request.external_hosts, ("34.118.0.9",))
            self.assertEqual(request.internal_hosts, ())
            self.assertEqual(publicVips, _ARGV_TEST_PUBLIC_VIPS)
        self.assertIn("flow-server-tls", runner.appliedSecretNames)
        self.assertIn("lumeflow-tls-trust", runner.appliedSecretNames)

    def test_prepareDeploymentPlanRendersFromPreparedTargets(self) -> None:
        """A wave's render: the request carries no authority material and no
        targets, as Cluster Manager builds it; the targets come from the
        checkpoint and the authority material is read back from the cluster."""
        runner = _SecretStoreRunner()
        orchestrator = self._orchestrator(runner)
        orchestrator.prepareClusterStart(request=_clusterManagerShapedRequest())
        prepared = orchestrator.observePreparedCluster(request=_clusterManagerShapedRequest())
        token = runner.secretValue(
            SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY
        ).decode("utf-8")
        root = runner.secretValue(FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME, FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE)
        rootPublicPem = (
            serialization.load_pem_private_key(root, password=None)
            .public_key()
            .public_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            .decode("ascii")
        )
        readsBefore = len(runner.commands)

        with tempfile.TemporaryDirectory() as outputDir:
            plan = orchestrator.prepareDeploymentPlan(
                request=_clusterManagerShapedRequest(), output_dir=outputDir, prepared=prepared,
            )
            rendered = "\n".join(
                path.read_text(encoding="utf-8") for path in Path(outputDir).rglob("*") if path.is_file()
            )

        self.assertIn(SECURITY_CONTROLLER_COMPONENT_ID, {step.component_id for step in plan.steps})
        for expected in (
            # Every published OpNet and Config Query address is the in-cluster
            # Service (boundary design section 13).
            "tls://config-query-server.lumeflow-demo:50074",
            "tls://opnet-server.lumeflow-demo:50052",
            "tls://opnet-substrate-node.lumeflow-demo:50062",
            hashlib.sha256(token.encode("utf-8")).hexdigest(),
            rootPublicPem.strip().splitlines()[1],
        ):
            self.assertIn(expected, rendered)
        self.assertNotIn(token, rendered)
        # The gateway may reach exactly the API server the Endpoints name.
        self.assertIn("192.168.49.2/32", rendered)
        self.assertNotIn("6443", rendered)
        # One bounded read of the two Secrets and one of the Endpoints, nothing applied.
        self.assertEqual(
            [command[command.index("get"):] for command in runner.commands[readsBefore:]],
            [
                [
                    "get", "secret", FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
                    SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, "-o", "json", "--ignore-not-found",
                ],
                ["get", "endpoints", "kubernetes", "-o", "json"],
            ],
        )

    def test_aRenderWithNoKubernetesEndpointsFailsAndAppliesNothing(self) -> None:
        """Endpoints that are missing (kubectl exits 1 with NotFound, as a real
        cluster answers) or hold no address fail the render with one clear
        `RuntimeError` naming the command; no any-address egress is rendered
        and no plan is applied (boundary design section 13)."""
        notFound = subprocess.CalledProcessError(
            returncode=1,
            cmd=["kubectl", "get", "endpoints", "kubernetes"],
            output="",
            stderr='Error from server (NotFound): endpoints "kubernetes" not found\n',
        )
        for label, answer in (
            ("absent", notFound),
            (
                "no address",
                '{"kind": "Endpoints", "metadata": {"name": "kubernetes"}, "subsets": []}',
            ),
            (
                "not ready",
                '{"kind": "Endpoints", "subsets": [{"notReadyAddresses": [{"ip": "10.0.0.11"}], '
                '"ports": [{"name": "https", "port": 6443, "protocol": "TCP"}]}]}',
            ),
        ):
            with self.subTest(endpoints=label):

                class _NoEndpointsRunner(_SecretStoreRunner):
                    def captureCommand(self, *, command: list[str], cwd=None) -> str:
                        if _isKubeApiEndpointsRead(command):
                            self.commands.append(list(command))
                            if isinstance(answer, BaseException):
                                raise answer
                            return answer
                        return super().captureCommand(command=command, cwd=cwd)

                runner = _NoEndpointsRunner()
                orchestrator = self._orchestrator(runner)
                orchestrator.prepareClusterStart(request=_clusterManagerShapedRequest())
                prepared = orchestrator.observePreparedCluster(request=_clusterManagerShapedRequest())
                with tempfile.TemporaryDirectory() as outputDir:
                    with self.assertRaises(RuntimeError) as raised:
                        orchestrator.prepareDeploymentPlan(
                            request=_clusterManagerShapedRequest(), output_dir=outputDir, prepared=prepared,
                        )
                    written = [path for path in Path(outputDir).rglob("*") if path.is_file()]
                message = str(raised.exception)
                _log.info("render refused as expected: %s", message)
                self.assertIn("kubectl get endpoints kubernetes -n default -o json", message)
                self.assertIn("GET /v1/podhealth", message)
                if label == "absent":
                    self.assertIn("NotFound", message)
                    self.assertIsInstance(raised.exception.__cause__, subprocess.CalledProcessError)
                self.assertEqual(written, [])


# --- A `lumesof`-mode re-deploy without a fresh bootstrap token (#7988) ---

_ISSUED_AT_ANNOTATION = "lumesof.dev/bootstrap-token-issued-at"


def _simAnchorsPem() -> str:
    """A real Ed25519 public key in PEM, which the deploy's trust check loads."""
    return (
        ed25519.Ed25519PrivateKey.generate()
        .public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("ascii")
    )


_TEST_SIM_ANCHORS_PEM = _simAnchorsPem()


def _lumesofRequest(*, token: str = "", cluster_secret: str = "", **overrides) -> DeployRequest:
    """`_clusterManagerShapedRequest` in `lumesof` mode, carrying what Cluster
    Manager supplies there: the SIM and CTS endpoints, the token environment, the trust
    anchors, and -- only when it has them -- the token and cluster secret."""
    return _clusterManagerShapedRequest(
        service_identity_authority="lumesof",
        organization_id="33333333-3333-3333-3333-333333333333",
        sim_api_base_url="https://sim.example.dev",
        token_env=testTokenEnv(
            simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
        ),
        cts_base_url="https://cts.example.dev",
        security_controller_trust=SecurityControllerTrust(sim_anchors_pem=_TEST_SIM_ANCHORS_PEM),
        security_controller_bootstrap_token=token,
        security_controller_cluster_secret=cluster_secret,
        **overrides,
    )


class LumesofModeRedeployTest(unittest.TestCase):
    """Cluster Manager's prepare, refresh and render of a `lumesof`-mode
    cluster, each the real orchestrator against the Secret-keeping runner: an
    enrolled cluster re-deploys with no token and keeps its cluster secret, and
    a stale token is re-minted only through the caller's callback."""

    setUp = DeployKubectlSequenceTest.setUp

    def _orchestrator(self, runner: CommandRunner, clock: _Clock | None = None) -> DeployOrchestrator:
        return _CaServiceStubOrchestrator(
            command_runner=runner, sleep_fn=lambda seconds: None, now_fn=clock or _Clock(),
        )

    def _bootstrap(self, runner: _SecretStoreRunner) -> dict[str, bytes]:
        stored = runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]
        return {key: base64.b64decode(value) for key, value in stored["data"].items()}

    def test_aFreshClusterGetsAGeneratedClusterSecretBesideTheCallersToken(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()

        self._orchestrator(runner, clock).prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))

        bootstrap = self._bootstrap(runner)
        self.assertEqual(bootstrap[SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY], b"minted-token-1")
        self.assertGreaterEqual(len(bootstrap[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY]), 32)
        self.assertEqual(
            runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"],
            {_ISSUED_AT_ANNOTATION: clock.now.isoformat()},
        )
        # `lumesof` mode applies no fake-authority Secret.
        self.assertEqual(
            runner.appliedSecretNames, [OPERATOR_IMAGE_PULL_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME],
        )

    def test_anEnrolledReDeployWithNoTokenKeepsTheClusterSecretAndTheToken(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        first = self._bootstrap(runner)
        runner.appliedSecretNames.clear()

        clock.now += datetime.timedelta(days=3)
        orchestrator.prepareClusterStart(request=_lumesofRequest())

        self.assertEqual(runner.appliedSecretNames[-1], SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME)
        again = self._bootstrap(runner)
        self.assertEqual(
            again[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY], first[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY],
        )
        self.assertEqual(again[SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY], b"minted-token-1")
        # The kept token keeps the issue time the Secret carried, not the
        # re-deploy's: the refresh still sees the token's real age.
        self.assertEqual(
            runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"],
            {_ISSUED_AT_ANNOTATION: (clock.now - datetime.timedelta(days=3)).isoformat()},
        )

    def test_aKeptTokenKeepsItsIssueTimeSoAFreshOneIsNotReMinted(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        # An annotation in a form `isoformat` never writes, so only a verbatim
        # copy keeps it byte-identical (a parse and re-format would not).
        issuedAtText = clock.now.strftime("%Y-%m-%dT%H:%M:%SZ")
        runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"] = {
            _ISSUED_AT_ANNOTATION: issuedAtText
        }
        clock.now += datetime.timedelta(minutes=10)
        commandsBefore = len(runner.commands)

        orchestrator.prepareClusterStart(request=_lumesofRequest())

        # One bounded read of the bootstrap Secret: data and annotation together.
        reads = [command for command in runner.commands[commandsBefore:] if "get" in command and "secret" in command]
        self.assertEqual(len(reads), 1)
        self.assertEqual(
            runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"],
            {_ISSUED_AT_ANNOTATION: issuedAtText},
        )
        calls: list[str] = []

        def mint() -> str | None:
            calls.append("mint")
            return "minted-token-2"

        self.assertFalse(orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=mint))
        self.assertEqual(calls, [])
        self.assertEqual(self._bootstrap(runner)[SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY], b"minted-token-1")

    def test_aTokenWithNoClusterSecretReusesTheOneTheClusterHolds(self) -> None:
        runner = _SecretStoreRunner()
        orchestrator = self._orchestrator(runner)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        clusterSecret = self._bootstrap(runner)[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY]

        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-2"))

        bootstrap = self._bootstrap(runner)
        self.assertEqual(bootstrap[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY], clusterSecret)
        self.assertEqual(bootstrap[SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY], b"minted-token-2")

    def test_aCallerSuppliedClusterSecretIsAppliedAsGiven(self) -> None:
        runner = _SecretStoreRunner()
        supplied = base64.b64encode(os.urandom(32)).decode("ascii")

        self._orchestrator(runner).prepareClusterStart(
            request=_lumesofRequest(token="minted-token-1", cluster_secret=supplied)
        )

        bootstrap = self._bootstrap(runner)
        self.assertEqual(bootstrap[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY], base64.b64decode(supplied))
        self.assertEqual(bootstrap[SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY], b"minted-token-1")

    def _assertOnlySecretReads(self, runner: _SecretStoreRunner) -> None:
        """Nothing applied, patched or generated: every command a Secret read."""
        self.assertEqual(runner.inputs, [])
        self.assertEqual(runner.appliedSecretNames, [])
        self.assertTrue(runner.commands)
        for command in runner.commands:
            self.assertIn("get", command)
            self.assertIn("secret", command)

    def test_aFreshClusterWithNoTokenAnywhereIsRefusedBeforeAnyApply(self) -> None:
        runner = _SecretStoreRunner()
        supplied = base64.b64encode(os.urandom(32)).decode("ascii")

        for request in (_lumesofRequest(), _lumesofRequest(cluster_secret=supplied)):
            with self.subTest(cluster_secret=bool(request.security_controller_cluster_secret)):
                with self.assertRaisesRegex(ValueError, "a lumesof cluster with no bootstrap token"):
                    self._orchestrator(runner).prepareClusterStart(request=request)
                self._assertOnlySecretReads(runner)
        self.assertNotIn(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, runner.store)

    def test_aSecretWithAClusterSecretButNoTokenIsRefused(self) -> None:
        runner = _SecretStoreRunner()
        clusterSecret = base64.b64encode(os.urandom(32)).decode("ascii")
        runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME] = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME},
            "data": {SECURITY_CONTROLLER_CLUSTER_SECRET_KEY: clusterSecret},
        }

        with self.assertRaisesRegex(ValueError, "SIM issues no second token after enrollment"):
            self._orchestrator(runner).prepareClusterStart(request=_lumesofRequest())

        self._assertOnlySecretReads(runner)

    def test_aSecretWithNoClusterSecretIsRefusedNotGeneratedOver(self) -> None:
        runner = _SecretStoreRunner()
        runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME] = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME},
            "data": {SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY: base64.b64encode(b"t").decode("ascii")},
        }

        with self.assertRaisesRegex(ValueError, "carries no usable 'cluster-secret'"):
            self._orchestrator(runner).prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))

        self.assertEqual(runner.inputs, [])

    def test_aClusterSecretAndTokenAreRefusedUnpairedInEitherMode(self) -> None:
        """The validator accepts no half pair in `fake` or `lumesof` mode: a
        `lumesof` re-deploy reaches it with the token kept from the Secret."""
        clusterSecret = base64.b64encode(os.urandom(32)).decode("ascii")
        fakeRequest = _clusterManagerShapedRequest(security_controller_cluster_secret=clusterSecret)
        with self.assertRaisesRegex(ValueError, "must be set together"):
            DeployOrchestrator._validateSecurityControllerBootstrapInputs(request=fakeRequest)
        with self.assertRaisesRegex(ValueError, "must be set together"):
            DeployOrchestrator._validateSecurityControllerBootstrapInputs(
                request=_lumesofRequest(cluster_secret=clusterSecret)
            )
        with self.assertRaisesRegex(ValueError, "must be set together"):
            DeployOrchestrator._validateSecurityControllerBootstrapInputs(
                request=_lumesofRequest(token="minted-token-1")
            )

    def test_aStaleTokenIsReMintedThroughTheCallerOnlyWhenTheClusterIsNotEnrolled(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        clusterSecret = self._bootstrap(runner)[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY]
        calls: list[str] = []

        def _mint(answer: str | None) -> Callable[[], str | None]:
            def mint() -> str | None:
                calls.append(str(answer))
                return answer

            return mint

        # Fresh: kept, and the caller is not asked.
        runner.appliedSecretNames.clear()
        clock.now += datetime.timedelta(hours=1)
        self.assertFalse(orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=_mint("unused")))
        self.assertEqual(calls, [])
        self.assertEqual(runner.appliedSecretNames, [])

        # Stale, and the caller says the cluster is enrolled: nothing applied.
        clock.now += datetime.timedelta(seconds=1)
        self.assertFalse(orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=_mint(None)))
        self.assertEqual(calls, ["None"])
        self.assertEqual(runner.appliedSecretNames, [])
        self.assertEqual(self._bootstrap(runner)[SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY], b"minted-token-1")

        # Stale, no callback (lumectl's path): nothing read, nothing applied.
        commandsBefore = len(runner.commands)
        self.assertFalse(orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest()))
        self.assertEqual(len(runner.commands), commandsBefore)

        # Stale, and the caller mints: applied beside the same cluster secret.
        self.assertTrue(orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=_mint("minted-token-2")))
        self.assertEqual(calls, ["None", "minted-token-2"])
        self.assertEqual(runner.appliedSecretNames, [SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME])
        bootstrap = self._bootstrap(runner)
        self.assertEqual(bootstrap[SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY], b"minted-token-2")
        self.assertEqual(bootstrap[SECURITY_CONTROLLER_CLUSTER_SECRET_KEY], clusterSecret)
        self.assertEqual(
            runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["metadata"]["annotations"],
            {_ISSUED_AT_ANNOTATION: clock.now.isoformat()},
        )

    def test_aMintFailurePropagates(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        clock.now += datetime.timedelta(hours=2)

        def mint() -> str | None:
            raise ConnectionError("sim unreachable")

        with self.assertRaisesRegex(ConnectionError, "sim unreachable"):
            orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=mint)

    def test_anEmptyMintedTokenIsRefusedBeforeAnyApply(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        stored = json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True)
        runner.appliedSecretNames.clear()
        clock.now += datetime.timedelta(hours=2)

        for answer in ("", "  \n"):
            with self.subTest(answer=answer):
                with self.assertRaisesRegex(ValueError, "^mint returned an empty token$"):
                    orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=lambda: answer)
                self.assertEqual(runner.appliedSecretNames, [])
                self.assertEqual(
                    json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True), stored
                )

    def test_aStaleTokenBesideNoClusterSecretIsRefusedWithoutMinting(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME] = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
                "annotations": {_ISSUED_AT_ANNOTATION: clock.now.isoformat()},
            },
            "data": {SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY: base64.b64encode(b"minted-token-1").decode("ascii")},
        }
        clock.now += datetime.timedelta(hours=2)
        calls: list[str] = []

        def mint() -> str | None:
            calls.append("mint")
            return "minted-token-2"

        with self.assertRaisesRegex(ValueError, "refusing to re-mint"):
            self._orchestrator(runner, clock).refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=mint)

        self.assertEqual(calls, [])
        self.assertEqual(runner.appliedSecretNames, [])

    def test_anEnrolledReDeployRendersTheHashOfTheTokenTheClusterHolds(self) -> None:
        """The whole Cluster Manager sequence for an enrolled re-deploy:
        prepare with no token, refresh answered "enrolled", render. The
        Security Controller's rollout hash is of the token kept in the Secret,
        so the re-deploy does not restart it."""
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        clock.now += datetime.timedelta(days=3)

        orchestrator.prepareClusterStart(request=_lumesofRequest())
        self.assertFalse(orchestrator.refreshBootstrapTokenIfStale(request=_lumesofRequest(), mint=lambda: None))
        prepared = orchestrator.observePreparedCluster(request=_lumesofRequest())
        self.assertEqual(
            orchestrator.readAuthorityMaterial(request=_lumesofRequest()).bootstrap_hash,
            hashlib.sha256(b"minted-token-1").hexdigest(),
        )
        with tempfile.TemporaryDirectory() as outputDir:
            orchestrator.prepareDeploymentPlan(request=_lumesofRequest(), output_dir=outputDir, prepared=prepared)
            rendered = "\n".join(
                path.read_text(encoding="utf-8") for path in Path(outputDir).rglob("*") if path.is_file()
            )

        self.assertIn(hashlib.sha256(b"minted-token-1").hexdigest(), rendered)
        self.assertNotIn("minted-token-1", rendered)

    def test_readAuthorityMaterialWithNoTokenAnywhereRaises(self) -> None:
        runner = _SecretStoreRunner()
        orchestrator = self._orchestrator(runner)
        with self.assertRaisesRegex(RuntimeError, "is not in namespace"):
            orchestrator.readAuthorityMaterial(request=_lumesofRequest())
        # A token-less Secret the prepare no longer writes, but a cluster can hold.
        runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME] = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME},
            "data": {SECURITY_CONTROLLER_CLUSTER_SECRET_KEY: base64.b64encode(os.urandom(32)).decode("ascii")},
        }
        with self.assertRaisesRegex(RuntimeError, "holds no bootstrap token"):
            orchestrator.readAuthorityMaterial(request=_lumesofRequest())
        # A request that carries a token is hashed as before, with no read.
        commandsBefore = len(runner.commands)
        self.assertEqual(
            orchestrator.readAuthorityMaterial(request=_lumesofRequest(token="minted-token-9")).bootstrap_hash,
            hashlib.sha256(b"minted-token-9").hexdigest(),
        )
        self.assertEqual(len(runner.commands), commandsBefore)


# --- The immutable wrapping-key Secret (Security Controller design section 5.1) ---


class _LogCapture(logging.Handler):
    """Every record logged anywhere while installed, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


def _renderedWorkloads(outputDir: str) -> dict[str, dict]:
    """Every pod-owning object the render wrote under `manifests/components`,
    by `kind/name`."""
    workloads: dict[str, dict] = {}
    for path in sorted((Path(outputDir) / "manifests" / "components").rglob("*.yaml")):
        for doc in yaml.safe_load_all(path.read_text(encoding="utf-8")):
            if isinstance(doc, dict) and doc.get("kind") in ("Deployment", "StatefulSet", "DaemonSet", "Job", "Pod"):
                workloads[f"{doc['kind']}/{doc['metadata']['name']}"] = doc
    return workloads


def _podSpec(workload: dict) -> dict:
    return workload["spec"] if workload["kind"] == "Pod" else workload["spec"]["template"]["spec"]


def _wrappingKey() -> tuple[bytes, str]:
    """32 random bytes and their base64, the form `DeployRequest` carries."""
    raw = os.urandom(32)
    return raw, base64.b64encode(raw).decode("ascii")


def _dedicatedRequest(*, wrapping_key: str | None, token: str = "minted-token-1", **overrides) -> DeployRequest:
    """`_lumesofRequest` as Cluster Manager builds it for a pinned cluster:
    `dedicated`, the wrapping key, and no cluster secret."""
    return _lumesofRequest(
        token=token,
        security_controller_wrapping_key_source="dedicated",
        security_controller_wrapping_key=wrapping_key,
        **overrides,
    )


class WrappingKeySecretTest(unittest.TestCase):
    """The `dedicated` source's immutable Secret, through the real
    orchestrator and the Secret-keeping runner: created once before the
    bootstrap Secret and every manifest, left alone when it holds the same
    bytes, and never replaced otherwise; `bootstrap` never touches it."""

    setUp = DeployKubectlSequenceTest.setUp

    def _orchestrator(self, runner: CommandRunner, clock: _Clock | None = None) -> DeployOrchestrator:
        return _CaServiceStubOrchestrator(
            command_runner=runner, sleep_fn=lambda seconds: None, now_fn=clock or _Clock(),
        )

    def _captureOutput(self) -> tuple[io.StringIO, _LogCapture]:
        stdout = io.StringIO()
        self.enterContext(contextlib.redirect_stdout(stdout))
        logs = _LogCapture()
        root = logging.getLogger()
        root.addHandler(logs)
        self.addCleanup(root.removeHandler, logs)
        return stdout, logs

    def _assertKeyNowhere(self, runner: _SecretStoreRunner, raw: bytes, encoded: str, *texts: str) -> None:
        """The key's bytes in no argv and no captured line; only the one
        Secret manifest piped through stdin carries them."""
        for command in runner.commands:
            for argument in command:
                self.assertNotIn(encoded, argument)
        for text in texts:
            self.assertNotIn(encoded, text)
            self.assertNotIn(raw.hex(), text)
        carrying = [payload for payload in runner.inputs if encoded in payload]
        for payload in carrying:
            self.assertEqual(json.loads(payload)["metadata"]["name"], SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME)

    def test_aDedicatedPrepareCreatesTheImmutableSecretBeforeTheBootstrapSecret(self) -> None:
        stdout, logs = self._captureOutput()
        runner = _SecretStoreRunner()
        raw, encoded = _wrappingKey()

        self._orchestrator(runner).prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))

        self.assertEqual(
            runner.appliedSecretNames,
            [OPERATOR_IMAGE_PULL_SECRET_NAME, SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME],
        )
        stored = runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME]
        self.assertIs(stored["immutable"], True)
        self.assertEqual(stored["type"], "Opaque")
        self.assertEqual(stored["metadata"]["namespace"], "lumeflow-demo")
        self.assertEqual(set(stored["data"]), {SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY})
        self.assertEqual(runner.secretValue(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY), raw)
        # The bootstrap Secret carries the token only: no cluster secret was
        # generated beside it.
        bootstrap = runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]
        self.assertEqual(set(bootstrap["data"]), {SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY})
        # Created, never upserted: the one command that carried the key is a
        # `kubectl create -f -`.
        carrying = [index for index, payload in enumerate(runner.inputs) if encoded in payload]
        self.assertEqual(len(carrying), 1)
        createCommand = [command for command in runner.commands if command[-3:] in (["create", "-f", "-"], ["apply", "-f", "-"])][carrying[0]]
        self.assertEqual(createCommand[-3:], ["create", "-f", "-"])
        self._assertKeyNowhere(runner, raw, encoded, stdout.getvalue(), "\n".join(logs.lines))

    def test_aDedicatedDeployCreatesTheSecretBeforeTheBootstrapSecretAndAnyManifest(self) -> None:
        stdout, logs = self._captureOutput()
        runner = _SecretStoreRunner()
        raw, encoded = _wrappingKey()
        appliedAtPlan: list[list[str]] = []
        appliedAtRender: list[list[str]] = []

        class _OrderRecordingOrchestrator(_CaServiceStubOrchestrator):
            def _materializeGeneratedManifests(self, *, request, output_dir, bootstrap_hash=None) -> None:
                appliedAtRender.append(list(runner.appliedSecretNames))
                super()._materializeGeneratedManifests(
                    request=request, output_dir=output_dir, bootstrap_hash=bootstrap_hash
                )

        _OrderRecordingOrchestrator(
            command_runner=runner,
            sleep_fn=lambda seconds: None,
            apply_deployment_plan_fn=lambda *, request: appliedAtPlan.append(list(runner.appliedSecretNames)),
        ).deploy(request=_dedicatedRequest(wrapping_key=encoded))

        self.assertEqual(len(appliedAtPlan), 1)
        names = appliedAtPlan[0]
        self.assertEqual(names.count(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME), 1)
        self.assertLess(
            names.index(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME),
            names.index(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME),
        )
        # Already applied when the manifests are rendered, so before any of
        # them is applied.
        self.assertEqual(len(appliedAtRender), 1)
        self.assertIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, appliedAtRender[0])
        self.assertIs(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME]["immutable"], True)
        self._assertKeyNowhere(runner, raw, encoded, stdout.getvalue(), "\n".join(logs.lines))

    def test_aSecondPrepareWithTheSameBytesLeavesTheSecretUntouched(self) -> None:
        stdout, logs = self._captureOutput()
        runner = _SecretStoreRunner()
        raw, encoded = _wrappingKey()
        orchestrator = self._orchestrator(runner)
        orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))
        before = json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True)
        runner.appliedSecretNames.clear()
        inputsBefore = len(runner.inputs)

        orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded, token="minted-token-2"))

        self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, runner.appliedSecretNames)
        self.assertEqual(runner.appliedSecretNames[-1], SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME)
        self.assertFalse([payload for payload in runner.inputs[inputsBefore:] if encoded in payload])
        self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True), before)
        self.assertIn("wrapping-key secret already holds this key", stdout.getvalue())
        self._assertKeyNowhere(runner, raw, encoded, stdout.getvalue(), "\n".join(logs.lines))

    def test_differentBytesAreRefusedAndNothingIsReplaced(self) -> None:
        stdout, logs = self._captureOutput()
        runner = _SecretStoreRunner()
        rawFirst, encodedFirst = _wrappingKey()
        rawOther, encodedOther = _wrappingKey()
        orchestrator = self._orchestrator(runner)
        orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encodedFirst))
        wrappingBefore = json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True)
        bootstrapBefore = json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True)
        runner.appliedSecretNames.clear()

        with self.assertRaisesRegex(ValueError, f"{SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME}.*different wrapping key") as raised:
            orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encodedOther, token="minted-token-2"))

        # Neither Secret was applied again: the refusal comes before the
        # bootstrap Secret too, and nothing deletes anything.
        self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, runner.appliedSecretNames)
        self.assertNotIn(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, runner.appliedSecretNames)
        self.assertFalse([command for command in runner.commands if "delete" in command and "secret" in command])
        self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True), wrappingBefore)
        self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True), bootstrapBefore)
        for text in (str(raised.exception), stdout.getvalue(), "\n".join(logs.lines)):
            for encoded in (encodedFirst, encodedOther):
                self.assertNotIn(encoded, text)

    def test_aSecretThatIsNotImmutableOrHasNoKeyIsRefused(self) -> None:
        raw, encoded = _wrappingKey()
        for label, existing, message in (
            (
                "not immutable",
                {"data": {SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY: encoded}},
                "is not immutable",
            ),
            (
                "immutable: false",
                {"immutable": False, "data": {SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY: encoded}},
                "is not immutable",
            ),
            (
                "no wrapping-key",
                {"immutable": True, "data": {"other": encoded}},
                "carries no 'wrapping-key' value",
            ),
        ):
            with self.subTest(label):
                runner = _SecretStoreRunner()
                runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME] = {
                    "apiVersion": "v1",
                    "kind": "Secret",
                    "metadata": {"name": SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME},
                    "type": "Opaque",
                    **existing,
                }
                before = json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True)

                with self.assertRaisesRegex(ValueError, f"{SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME}.*{message}"):
                    self._orchestrator(runner).prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))

                self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, runner.appliedSecretNames)
                self.assertNotIn(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, runner.appliedSecretNames)
                self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True), before)

    def test_bootstrapModeNeverTouchesTheSecret(self) -> None:
        runner = _SecretStoreRunner()
        orchestrator = self._orchestrator(runner)

        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        orchestrator.prepareClusterStart(request=_lumesofRequest())

        self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, runner.store)
        self.assertFalse([command for command in runner.commands if SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME in command])
        self.assertIn(SECURITY_CONTROLLER_CLUSTER_SECRET_KEY, runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]["data"])

    def test_validationRefusesEachBadCombinationBeforeAnyApply(self) -> None:
        raw, encoded = _wrappingKey()
        clusterSecret = base64.b64encode(os.urandom(32)).decode("ascii")
        for label, request, message in (
            (
                "an unknown source",
                _lumesofRequest(token="t", cluster_secret=clusterSecret, security_controller_wrapping_key_source="Dedicated"),
                "must be 'dedicated' or 'bootstrap'",
            ),
            ("dedicated with no key", _dedicatedRequest(wrapping_key=None), "wrapping_key is required"),
            ("dedicated with an empty key", _dedicatedRequest(wrapping_key=""), "wrapping_key is required"),
            ("dedicated with a key that is not base64", _dedicatedRequest(wrapping_key="not base64!!"), "must be base64"),
            (
                "dedicated with 31 bytes",
                _dedicatedRequest(wrapping_key=base64.b64encode(os.urandom(31)).decode("ascii")),
                "exactly 32 bytes",
            ),
            (
                "dedicated with 33 bytes",
                _dedicatedRequest(wrapping_key=base64.b64encode(os.urandom(33)).decode("ascii")),
                "exactly 32 bytes",
            ),
            (
                "dedicated beside a cluster secret",
                _dedicatedRequest(wrapping_key=encoded, cluster_secret=clusterSecret),
                "cluster_secret must be absent",
            ),
            (
                "bootstrap with a key",
                _lumesofRequest(token="t", cluster_secret=clusterSecret, security_controller_wrapping_key=encoded),
                "wrapping_key must be absent",
            ),
        ):
            with self.subTest(label):
                runner = _SecretStoreRunner()
                with self.assertRaisesRegex(ValueError, message) as raised:
                    self._orchestrator(runner).prepareClusterStart(request=request)
                self.assertEqual(runner.inputs, [])
                self.assertEqual(runner.appliedSecretNames, [])
                self.assertNotIn(encoded, str(raised.exception))

    def test_aDedicatedReDeployWithNoTokenKeepsTheTokenAndGeneratesNoClusterSecret(self) -> None:
        runner = _SecretStoreRunner()
        raw, encoded = _wrappingKey()
        orchestrator = self._orchestrator(runner)
        orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))

        orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded, token=""))

        bootstrap = runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]
        self.assertEqual(set(bootstrap["data"]), {SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY})
        self.assertEqual(runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY), b"minted-token-1")
        self.assertEqual(runner.secretValue(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY), raw)

    def test_aStaleTokenIsReMintedAloneInDedicatedMode(self) -> None:
        runner = _SecretStoreRunner()
        clock = _Clock()
        raw, encoded = _wrappingKey()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))
        wrappingBefore = json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True)
        runner.appliedSecretNames.clear()
        clock.now += datetime.timedelta(hours=2)

        self.assertTrue(
            orchestrator.refreshBootstrapTokenIfStale(
                request=_dedicatedRequest(wrapping_key=encoded, token=""), mint=lambda: "minted-token-2"
            )
        )

        self.assertEqual(runner.appliedSecretNames, [SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME])
        bootstrap = runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME]
        self.assertEqual(set(bootstrap["data"]), {SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY})
        self.assertEqual(runner.secretValue(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY), b"minted-token-2")
        self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME], sort_keys=True), wrappingBefore)

    def test_aDedicatedRenderMountsTheSecretAndNamesTheSource(self) -> None:
        """Cluster Manager's whole sequence for a pinned cluster: prepare, then
        a wave's render from the prepared targets, through the real
        materializer. The Security Controller is told `dedicated` and mounts
        the Secret; the key appears in no rendered file."""
        runner = _SecretStoreRunner()
        raw, encoded = _wrappingKey()
        orchestrator = self._orchestrator(runner)
        orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))
        # The shape Cluster Manager's wave passes: no token, and the wrapping
        # key, which every request for a pinned cluster carries (design 5.1).
        renderRequest = _dedicatedRequest(wrapping_key=encoded, token="")
        prepared = orchestrator.observePreparedCluster(request=renderRequest)

        with tempfile.TemporaryDirectory() as outputDir:
            orchestrator.prepareDeploymentPlan(request=renderRequest, output_dir=outputDir, prepared=prepared)
            rendered = "\n".join(
                path.read_text(encoding="utf-8") for path in Path(outputDir).rglob("*") if path.is_file()
            )
            workloads = _renderedWorkloads(outputDir)

        self.assertNotIn(encoded, rendered)
        podSpec = _podSpec(workloads[f"Deployment/{SECURITY_CONTROLLER_COMPONENT_ID}"])
        container = podSpec["containers"][0]
        self.assertEqual(
            [arg for arg in container["args"] if arg.startswith("--wrapping-key")],
            ["--wrapping-key-source=dedicated", f"--wrapping-key-secret-dir={SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH}"],
        )
        volumes = [volume for volume in podSpec["volumes"] if volume.get("secret", {}).get("secretName") == SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME]
        self.assertEqual(len(volumes), 1)
        self.assertEqual(
            [mount for mount in container["volumeMounts"] if mount["name"] == volumes[0]["name"]],
            [{"name": volumes[0]["name"], "mountPath": SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH, "readOnly": True}],
        )
        # No other workload in the cluster mounts it.
        mounting = sorted(
            key
            for key, workload in workloads.items()
            if SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME in json.dumps(_podSpec(workload).get("volumes", []))
        )
        self.assertEqual(mounting, [f"Deployment/{SECURITY_CONTROLLER_COMPONENT_ID}"])

    def test_aSecretThatAppearsBetweenTheReadAndTheCreateIsJudgedNotReplaced(self) -> None:
        """The create races a writer: the Secret is absent at the read and
        present at the create (`AlreadyExists`). Equal bytes are left alone;
        different bytes are refused and keep the writer's bytes."""
        raw, encoded = _wrappingKey()
        rawOther, encodedOther = _wrappingKey()

        class _RacingRunner(_SecretStoreRunner):
            def __init__(self, *, racer: str) -> None:
                super().__init__()
                self._racer = racer

            def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
                if "create" in command and SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME in input_text:
                    self.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME] = {
                        "apiVersion": "v1",
                        "kind": "Secret",
                        "metadata": {"name": SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, "namespace": "lumeflow-demo"},
                        "type": "Opaque",
                        "immutable": True,
                        "data": {SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY: self._racer},
                    }
                super().runCommandWithInput(command=command, input_text=input_text, cwd=cwd)

        runner = _RacingRunner(racer=encoded)
        self._orchestrator(runner).prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))
        self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, runner.appliedSecretNames)
        self.assertEqual(runner.secretValue(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY), raw)
        self.assertEqual(runner.appliedSecretNames[-1], SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME)

        runner = _RacingRunner(racer=encodedOther)
        with self.assertRaisesRegex(ValueError, f"{SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME}.*different wrapping key"):
            self._orchestrator(runner).prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))
        self.assertEqual(
            runner.secretValue(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY), rawOther
        )
        self.assertNotIn(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, runner.appliedSecretNames)

    def test_aFailedCreateWithTheSecretStillAbsentRaisesTheCreateFailure(self) -> None:
        raw, encoded = _wrappingKey()

        class _RefusingCreateRunner(_SecretStoreRunner):
            def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
                if "create" in command:
                    self.commands.append(list(command))
                    raise subprocess.CalledProcessError(1, command, stderr="Error from server (Forbidden)")
                super().runCommandWithInput(command=command, input_text=input_text, cwd=cwd)

        runner = _RefusingCreateRunner()
        with self.assertRaises(subprocess.CalledProcessError):
            self._orchestrator(runner).prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))
        self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, runner.store)
        self.assertNotIn(SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, runner.appliedSecretNames)

    def test_aWrappingKeySecretWithNoDataGetsTheWrappingKeyRefusal(self) -> None:
        raw, encoded = _wrappingKey()
        runner = _SecretStoreRunner()
        # `kubectl get secret -o json` omits `data` for a Secret holding nothing.
        runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME] = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME},
            "type": "Opaque",
            "immutable": True,
        }

        with self.assertRaises(ValueError) as raised:
            self._orchestrator(runner).prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))

        message = str(raised.exception)
        self.assertIn("carries no 'wrapping-key' value", message)
        self.assertIn("never replaced or deleted", message)
        self.assertIn("section 5.1", message)
        self.assertNotIn("Delete the Secret", message)
        self.assertNotIn("data", runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME])

    def test_aDedicatedDeployOntoABootstrapClusterIsRefusedBeforeAnythingIsApplied(self) -> None:
        """A cluster whose bootstrap Secret holds a cluster secret wraps its
        keys under it; it is never moved to `dedicated` (design 5.1), by the
        prepare, by `deploy`, or by the re-mint."""
        raw, encoded = _wrappingKey()
        runner = _SecretStoreRunner()
        clock = _Clock()
        orchestrator = self._orchestrator(runner, clock)
        orchestrator.prepareClusterStart(request=_lumesofRequest(token="minted-token-1"))
        bootstrapBefore = json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True)

        for label, call in (
            ("prepare", lambda: orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))),
            ("prepare, no token", lambda: orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded, token=""))),
            ("deploy", lambda: orchestrator.deploy(request=_dedicatedRequest(wrapping_key=encoded))),
        ):
            with self.subTest(label):
                inputsBefore = len(runner.inputs)
                commandsBefore = len(runner.commands)
                with self.assertRaisesRegex(ValueError, "never moved between wrapping-key sources.*section 5.1"):
                    call()
                self.assertEqual(runner.inputs[inputsBefore:], [])
                mutating = [
                    command
                    for command in runner.commands[commandsBefore:]
                    if any(verb in command for verb in ("apply", "create", "delete", "patch"))
                ]
                self.assertEqual(mutating, [])
                self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, runner.store)
                self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True), bootstrapBefore)

        calls: list[str] = []
        clock.now += datetime.timedelta(hours=2)
        with self.assertRaisesRegex(ValueError, "never moved between wrapping-key sources"):
            orchestrator.refreshBootstrapTokenIfStale(
                request=_dedicatedRequest(wrapping_key=encoded, token=""), mint=lambda: calls.append("mint") or "t2"
            )
        self.assertEqual(calls, [])
        self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True), bootstrapBefore)

    def test_aDedicatedReMintRefusesWithoutMintingWhenTheKeyOrTheSecretIsWrong(self) -> None:
        raw, encoded = _wrappingKey()
        rawOther, encodedOther = _wrappingKey()
        for label, request, prepareSecret, message in (
            ("no key", _dedicatedRequest(wrapping_key=None, token=""), None, "wrapping_key is required"),
            ("a mismatching Secret", _dedicatedRequest(wrapping_key=encodedOther, token=""), None, "different wrapping key"),
            ("no Secret", _dedicatedRequest(wrapping_key=encoded, token=""), "delete", "is not in namespace"),
        ):
            with self.subTest(label):
                runner = _SecretStoreRunner()
                clock = _Clock()
                orchestrator = self._orchestrator(runner, clock)
                orchestrator.prepareClusterStart(request=_dedicatedRequest(wrapping_key=encoded))
                if prepareSecret == "delete":
                    del runner.store[SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME]
                bootstrapBefore = json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True)
                runner.appliedSecretNames.clear()
                clock.now += datetime.timedelta(hours=2)
                calls: list[str] = []

                def mint() -> str | None:
                    calls.append("mint")
                    return "minted-token-2"

                with self.assertRaisesRegex(ValueError, message):
                    orchestrator.refreshBootstrapTokenIfStale(request=request, mint=mint)

                self.assertEqual(calls, [])
                self.assertEqual(runner.appliedSecretNames, [])
                self.assertEqual(json.dumps(runner.store[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME], sort_keys=True), bootstrapBefore)

    def test_dedicatedIsRefusedInFakeModeBeforeAnyCommand(self) -> None:
        raw, encoded = _wrappingKey()
        fakeRequest = _clusterManagerShapedRequest(
            security_controller_wrapping_key_source="dedicated", security_controller_wrapping_key=encoded,
        )
        self.assertEqual(fakeRequest.service_identity_authority, "fake")
        for label, call in (
            ("deploy", lambda orchestrator: orchestrator.deploy(request=fakeRequest)),
            ("prepare", lambda orchestrator: orchestrator.prepareClusterStart(request=fakeRequest)),
            ("refresh", lambda orchestrator: orchestrator.refreshBootstrapTokenIfStale(request=fakeRequest)),
        ):
            with self.subTest(label):
                runner = _SecretStoreRunner()
                with self.assertRaisesRegex(ValueError, "'dedicated' is refused in 'fake' mode"):
                    call(self._orchestrator(runner))
                self.assertEqual(runner.commands, [])

    def test_theExistingSecretReprCarriesNeitherDataNorAnnotations(self) -> None:
        found = _ExistingSecret(
            data={"wrapping-key": b"raw-key-bytes"},
            annotations={"kubectl.kubernetes.io/last-applied-configuration": "carries-the-data"},
            immutable=True,
        )
        self.assertNotIn("raw-key-bytes", repr(found))
        self.assertNotIn("carries-the-data", repr(found))
        self.assertIn("immutable=True", repr(found))

    def test_theWrappingKeyIsNeverADeployInputButItsSourceIs(self) -> None:
        raw, encoded = _wrappingKey()
        inputs = deployInputsFromRequest(_dedicatedRequest(wrapping_key=encoded))

        self.assertNotIn("security_controller_wrapping_key", inputs)
        self.assertEqual(inputs["security_controller_wrapping_key_source"], "dedicated")
        self.assertNotIn(encoded, json.dumps(inputs))
        self.assertNotIn(encoded, repr(_dedicatedRequest(wrapping_key=encoded)))

    def test_lumectlAndFakeModeRenderTheBootstrapSource(self) -> None:
        """`lumectl`'s request, as `buildDeployRequest` builds it, in `fake`
        mode: `bootstrap`, which renders no `--wrapping-key-*` flag (the
        binary's default) and mounts no wrapping-key Secret anywhere."""
        request = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-demo",
            public_host="127.0.0.1",
            organization_id="33333333-3333-3333-3333-333333333333",
            cluster_default_workload_identity=_TEST_DEFAULT_IDENTITY,
        )
        self.assertEqual(request.service_identity_authority, "fake")
        self.assertEqual(request.security_controller_wrapping_key_source, "bootstrap")
        self.assertIsNone(request.security_controller_wrapping_key)

        with tempfile.TemporaryDirectory() as outputDir:
            buildCluster(
                request=DeployOrchestrator()._buildMaterializeRequest(request=request, output_dir=outputDir)
            ).materialize(output_dir=outputDir)
            rendered = "\n".join(
                path.read_text(encoding="utf-8") for path in Path(outputDir).rglob("*") if path.is_file()
            )
            workloads = _renderedWorkloads(outputDir)

        args = _podSpec(workloads[f"Deployment/{SECURITY_CONTROLLER_COMPONENT_ID}"])["containers"][0]["args"]
        self.assertEqual([arg for arg in args if arg.startswith("--wrapping-key")], [])
        self.assertNotIn("--wrapping-key", rendered)
        self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, rendered)


# --- The CA Service call, bounded (Cluster Manager design section 11.3) ---

_CAS_TEST_ACCESS_TOKEN = "cas-access-token-secret"


class _CaServiceAnsweringOrchestrator(DeployOrchestrator):
    """The real orchestrator with its CA Service HTTP call, the one external
    dependency of certificate issuance, answered by `answer`: each call's
    request and `timeout` are recorded, then `answer` returns the response or
    raises what the network would."""

    def __init__(self, *, answer: Callable[[], io.BytesIO], **kwargs) -> None:
        super().__init__(**kwargs)
        self.calls: list[tuple[urllib_request.Request, object]] = []
        self._answer = answer

    def _urlopen(self, httpRequest, timeout=None):
        self.calls.append((httpRequest, timeout))
        return self._answer()


def _casRequirement() -> TlsServerRequirement:
    return TlsServerRequirement(
        component_id="flow-server",
        requirement_id="grpc",
        secret_name="flow-server-tls",
        service_names=("flow-server",),
    )


def _raising(exc: BaseException) -> Callable[[], io.BytesIO]:
    def answer() -> io.BytesIO:
        raise exc

    return answer


class CaServiceCallTest(unittest.TestCase):
    def _issue(self, orchestrator: DeployOrchestrator) -> dict[str, object]:
        return orchestrator._issueCertificateFromCaPool(
            request=_clusterManagerShapedRequest(),
            requirement=_casRequirement(),
            pemCsr="CSR",
            accessToken=_CAS_TEST_ACCESS_TOKEN,
        )

    def test_certificateIssuancePassesTheTimeout(self) -> None:
        orchestrator = _CaServiceAnsweringOrchestrator(
            answer=lambda: io.BytesIO(b'{"pemCertificate": "x", "pemCertificateChain": []}'),
            command_runner=_RecordingCommandRunner(),
        )
        self.assertEqual(self._issue(orchestrator), {"pemCertificate": "x", "pemCertificateChain": []})
        self.assertEqual(CAS_REQUEST_TIMEOUT_SECS, 30)
        self.assertEqual(len(orchestrator.calls), 1)
        httpRequest, timeout = orchestrator.calls[0]
        self.assertEqual(timeout, 30)
        self.assertEqual(httpRequest.get_method(), "POST")
        self.assertTrue(
            httpRequest.full_url.startswith(
                "https://privateca.googleapis.com/v1/projects/example-ca-project/locations/us-central1/"
                "caPools/lumesof-lumeflow-service-tls-issuing-ca-pool/certificates?"
            ),
            httpRequest.full_url,
        )
        self.assertEqual(httpRequest.get_header("Authorization"), f"Bearer {_CAS_TEST_ACCESS_TOKEN}")
        self.assertEqual(json.loads(httpRequest.data)["pemCsr"], "CSR")

    def test_certificateIssuanceTimeoutIsAnError(self) -> None:
        for raised in (socket.timeout(), urllib_error.URLError("timed out"), urllib_error.URLError(TimeoutError())):
            with self.subTest(raised=repr(raised)):
                orchestrator = _CaServiceAnsweringOrchestrator(
                    answer=_raising(raised), command_runner=_RecordingCommandRunner(),
                )
                with self.assertRaises(RuntimeError) as caught:
                    self._issue(orchestrator)
                message = str(caught.exception)
                _log.info("CA Service %r surfaced as: %s", raised, message)
                self.assertEqual(message, "Certificate issuance for flow-server/grpc timed out after 30 s")
                self.assertNotIn(_CAS_TEST_ACCESS_TOKEN, message)
                self.assertIs(caught.exception.__cause__, raised)

    def test_certificateIssuanceOtherFailuresNameTheirCause(self) -> None:
        """A non-timeout `URLError` names its reason; an `HTTPError` keeps its own
        handler, naming the status and the body, and a status whose body read
        stalls still names the status."""
        refused = urllib_error.URLError(ConnectionRefusedError("refused"))
        unavailable = urllib_error.HTTPError(
            "https://privateca.googleapis.com/v1/x", 503, "Service Unavailable", {}, io.BytesIO(b"try later"),
        )
        stalled = urllib_error.HTTPError(
            "https://privateca.googleapis.com/v1/x", 503, "Service Unavailable", {}, _StalledBody(),
        )
        for raised, expected in (
            (refused, "Certificate issuance for flow-server/grpc failed: refused"),
            (unavailable, "Certificate issuance failed for flow-server/grpc: 503 try later"),
            (stalled, "Certificate issuance failed for flow-server/grpc: 503 (error body unread: TimeoutError('stalled'))"),
        ):
            with self.subTest(raised=repr(raised)):
                orchestrator = _CaServiceAnsweringOrchestrator(
                    answer=_raising(raised), command_runner=_RecordingCommandRunner(),
                )
                with self.assertRaises(RuntimeError) as caught:
                    self._issue(orchestrator)
                message = str(caught.exception)
                _log.info("CA Service %r surfaced as: %s", raised, message)
                self.assertEqual(message, expected)
                self.assertNotIn(_CAS_TEST_ACCESS_TOKEN, message)
                self.assertIs(caught.exception.__cause__, raised)


class _OpensslRunner(_SecretStoreRunner):
    """`_SecretStoreRunner` that runs the TLS key and CSR generation's
    `openssl` commands for real, so the CSR sent to CA Service is a real one."""

    def runCommand(self, *, command: list[str], cwd=None) -> None:
        if command and command[0] == "openssl":
            self.commands.append(list(command))
            subprocess.run(command, cwd=cwd, check=True, capture_output=True, text=True, timeout=60)
            return
        super().runCommand(command=command, cwd=cwd)


class _FailingCsrRunner(_OpensslRunner):
    """`_OpensslRunner` whose `openssl req` is given a flag openssl does not
    know, so the real command fails with `CalledProcessError`, whose text is
    its argv (the key's tmpfs path among it)."""

    def runCommand(self, *, command: list[str], cwd=None) -> None:
        if command[:2] == ["openssl", "req"]:
            command = [*command, "-no-such-flag"]
        super().runCommand(command=command, cwd=cwd)


def _issuedCertificate() -> io.BytesIO:
    return io.BytesIO(b'{"pemCertificate": "CERT", "pemCertificateChain": ["ISSUER", "ROOT"]}')


class ClusterTlsIssuanceIdentityTest(unittest.TestCase):
    """`issueClusterTls`, the real orchestrator against a cluster-answering
    runner and real `openssl`, with only Google CA Service's HTTP call answered
    (`_urlopen`): the certificates are requested with `cas_access_token` when
    the request carries one (Cluster Manager's own identity), never with the
    customer's `gcloud_access_token`, which still authenticates kubectl."""

    setUp = DeployKubectlSequenceTest.setUp

    def _issue(
        self, *, answer: Callable[[], io.BytesIO], runner: _OpensslRunner | None = None, **overrides,
    ) -> tuple[_CaServiceAnsweringOrchestrator, _OpensslRunner]:
        runner = runner or _OpensslRunner()
        self.orchestrator = orchestrator = _CaServiceAnsweringOrchestrator(
            answer=answer, command_runner=runner, sleep_fn=lambda seconds: None, now_fn=_Clock(),
        )
        request = _clusterManagerShapedRequest(gcloud_access_token="cust-tok", **overrides)
        orchestrator.prepareClusterStart(request=request)
        orchestrator.issueClusterTls(
            request=request,
            prepared=PreparedTargets(public_vip_by_service={}, external_hosts=(), internal_hosts=()),
        )
        return orchestrator, runner

    def test_certificatesAreRequestedWithTheCasTokenAndKubectlWithTheCustomerToken(self) -> None:
        orchestrator, runner = self._issue(answer=_issuedCertificate, cas_access_token="cas-tok")

        authorizations = [httpRequest.get_header("Authorization") for httpRequest, _ in orchestrator.calls]
        _log.info("CA Service calls: %d, Authorization headers: %s", len(authorizations), sorted(set(authorizations)))
        self.assertGreater(len(authorizations), 0)
        self.assertEqual(set(authorizations), {"Bearer cas-tok"})
        # Real CSRs reached CA Service.
        for httpRequest, _ in orchestrator.calls:
            self.assertIn("BEGIN CERTIFICATE REQUEST", json.loads(httpRequest.data)["pemCsr"])
        # Every issued certificate was applied as a Secret, by kubectl with the
        # customer's token, and the CAS token reached no command.
        self.assertIn("flow-server-tls", runner.appliedSecretNames)
        kubectlApplies = [command for command in runner.commands if command[:1] == ["kubectl"] and "apply" in command]
        self.assertGreater(len(kubectlApplies), 0)
        for command in kubectlApplies:
            self.assertIn("cust-tok", command)
        for command in runner.commands:
            self.assertFalse(any("cas-tok" in argument for argument in command), command)
        # A secret, kept out of the request's repr.
        self.assertNotIn("cas-tok", repr(_clusterManagerShapedRequest(cas_access_token="cas-tok")))

    def test_withoutACasTokenTheGcloudTokenIssuesOnlyWhenTheRequestOptsIn(self) -> None:
        # `lumectl`'s request opts in (`cluster_command_library.buildDeployRequest`).
        orchestrator, _ = self._issue(answer=_issuedCertificate, cas_access_token="", cas_token_from_gcloud=True)

        authorizations = {httpRequest.get_header("Authorization") for httpRequest, _ in orchestrator.calls}
        _log.info("CA Service Authorization headers without a CAS token: %s", sorted(authorizations))
        self.assertEqual(authorizations, {"Bearer cust-tok"})

    def test_aRefusedIssuanceNamesItsCause(self) -> None:
        def _refused() -> io.BytesIO:
            raise urllib_error.HTTPError(
                "https://privateca.googleapis.com/v1/x", 403, "Forbidden", {},
                io.BytesIO(b"caller lacks privateca.certificates.create"),
            )

        with self.assertRaises(RuntimeError) as caught:
            self._issue(answer=_refused, cas_access_token="cas-tok")
        message = str(caught.exception)
        _log.info("refused issuance surfaced as: %s", message)
        self.assertRegex(
            message,
            r"^TLS issuance failed for [\w-]+/[\w-]+: Certificate issuance failed for [\w-]+/[\w-]+: "
            r"403 caller lacks privateca\.certificates\.create$",
        )
        self.assertNotIn("cas-tok", message)
        self.assertNotIn("cust-tok", message)

    def test_aClusterManagerRequestWithNoCasTokenIsRefusedNeverIssuedAsTheCustomer(self) -> None:
        # Cluster Manager's request shape never opts into the gcloud identity.
        with self.assertRaises(RuntimeError) as caught:
            self._issue(answer=_issuedCertificate, cas_access_token="")
        _log.info("no CA Service identity surfaced as: %s", caught.exception)
        self.assertEqual(str(caught.exception), "no CA Service identity for TLS issuance")
        self.assertEqual(self.orchestrator.calls, [])

    def test_anOpensslFailureIsNamedByItsTypeNeverItsArgv(self) -> None:
        with self.assertRaises(RuntimeError) as caught:
            self._issue(answer=_issuedCertificate, runner=_FailingCsrRunner(), cas_access_token="cas-tok")
        message = str(caught.exception)
        _log.info("openssl failure surfaced as: %s", message)
        self.assertIsInstance(caught.exception.__cause__, subprocess.CalledProcessError)
        self.assertRegex(message, r"^TLS issuance failed for [\w-]+/[\w-]+: CalledProcessError$")
        self.assertNotIn("openssl", message)
        self.assertNotIn("tls.key", message)
        self.assertEqual(self.orchestrator.calls, [])

    def test_aLongCaServiceErrorBodyIsCut(self) -> None:
        body = "x" * 5000

        def _refused() -> io.BytesIO:
            raise urllib_error.HTTPError(
                "https://privateca.googleapis.com/v1/x", 502, "Bad Gateway", {}, io.BytesIO(body.encode("ascii")),
            )

        with self.assertRaises(RuntimeError) as caught:
            self._issue(answer=_refused, cas_access_token="cas-tok")
        message = str(caught.exception)
        prefix, _, cause = message.partition(": ")
        _log.info("long error body: message of %d characters, cause of %d", len(message), len(cause))
        self.assertRegex(prefix, r"^TLS issuance failed for [\w-]+/[\w-]+$")
        self.assertEqual(len(cause), TLS_ISSUANCE_CAUSE_MAX_CHARS)
        self.assertRegex(cause, r"^Certificate issuance failed for [\w-]+/[\w-]+: 502 x+$")

    def test_theCasTokenIsNeverRecordedAsADeployInput(self) -> None:
        inputs = deployInputsFromRequest(
            _clusterManagerShapedRequest(cas_access_token="cas-tok", cas_token_from_gcloud=True),
        )
        _log.info("recorded deploy input keys: %s", sorted(inputs))
        self.assertNotIn("cas_access_token", inputs)
        self.assertNotIn("cas_token_from_gcloud", inputs)
        self.assertNotIn("cas-tok", json.dumps(inputs))
        # The neighbouring fields still are.
        self.assertEqual(inputs["cluster_name"], "c1")


class _StalledBody(io.RawIOBase):
    """An error body whose read times out, as a stalled socket's would."""

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        raise TimeoutError("stalled")

    def readall(self) -> bytes:
        raise TimeoutError("stalled")


class _SpyRecorder:
    """The real `LocalStateDeployRecorder`, noting each call and how many
    commands and stdin payloads the runner had been handed, and plans applied,
    when it came."""

    def __init__(self, *, real: LocalStateDeployRecorder, runner: _RecordingCommandRunner, applied: list) -> None:
        self._real = real
        self._runner = runner
        self._applied = applied
        self.calls: list[tuple[str, int, int, int]] = []

    def _note(self, name: str) -> None:
        self.calls.append((name, len(self._runner.commands), len(self._runner.inputs), len(self._applied)))

    def recordDeployStart(self, **kwargs) -> None:
        self._note("recordDeployStart")
        self._real.recordDeployStart(**kwargs)

    def writeFixedCapabilityToken(self, **kwargs) -> None:
        self._note("writeFixedCapabilityToken")
        self._real.writeFixedCapabilityToken(**kwargs)

    def markDeployed(self, **kwargs) -> None:
        self._note("markDeployed")
        self._real.markDeployed(**kwargs)


class _FailingApplyRunner(_SecretStoreRunner):
    """`_SecretStoreRunner` whose `kubectl apply -f -` of the payload `fails`
    picks raises, as kubectl does when the API server refuses an object."""

    def __init__(self, *, fails: Callable[[str], bool], **kwargs) -> None:
        super().__init__(**kwargs)
        self._fails = fails

    def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
        if self._fails(input_text):
            self.commands.append(list(command))
            raise subprocess.CalledProcessError(1, command, stderr="the server refused the object")
        super().runCommandWithInput(command=command, input_text=input_text, cwd=cwd)


class DeployLocalStateRecordTest(unittest.TestCase):
    """`lumectl`'s deploy recording its cluster in the real local state
    database (lumectl design, *Local state*, "Row before token"): the real
    orchestrator, the real `LocalStateDeployRecorder` and the real store in a
    throwaway directory, against the recording runner."""

    def setUp(self) -> None:
        DeployKubectlSequenceTest.setUp(self)
        self._directory = Path(self._configDir.name)
        self._recorder = LocalStateDeployRecorder(self._directory, clock=lambda: 1_900_000_000)

    def _store(self) -> local_state.LocalStateStore:
        store = local_state.LocalStateStore.open(self._directory)
        self.addCleanup(store.close)
        return store

    def _deploy(self, *, runner: _RecordingCommandRunner, recorder, applyPlan=None, request=None) -> None:
        _CaServiceStubOrchestrator(
            command_runner=runner,
            sleep_fn=lambda seconds: None,
            apply_deployment_plan_fn=applyPlan or (lambda *, request: None),
            recorder=recorder,
        ).deploy(request=request or _clusterManagerShapedRequest(reachability="public"))

    def test_aDeployRecordsTheRowFirstTheTokenAfterItsSecretAndDeployedAtLast(self) -> None:
        runner = _SecretStoreRunner()
        applied: list[ApplyDeploymentPlanRequest] = []
        spy = _SpyRecorder(real=self._recorder, runner=runner, applied=applied)

        self._deploy(runner=runner, recorder=spy, applyPlan=lambda *, request: applied.append(request))

        names = [call[0] for call in spy.calls]
        self.assertEqual(names, ["recordDeployStart", "writeFixedCapabilityToken", "markDeployed"])
        # The row before the first kubectl call.
        self.assertEqual(spy.calls[0][1:], (0, 0, 0))
        # The token once its Secret is applied, and before the plan.
        _name, _commands, inputsAtToken, plansAtToken = spy.calls[1]
        self.assertEqual(
            _stdinManifestNames(runner.inputs[:inputsAtToken])[-1],
            f"Secret/{SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME}",
        )
        self.assertEqual(plansAtToken, 0)
        # `deployed_at` after the plan.
        self.assertEqual(spy.calls[2][3], 1)

        store = self._store()
        row = store.getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID)
        self.assertEqual(
            dataclasses.replace(row, deployInputs={}),
            local_state.ClusterRow(
                clusterUuid=_TEST_FAKE_MODE_CLUSTER_ID,
                clusterName="c1",
                provider="gke",
                kubeContext="gke_p_us-central1_c1",
                namespace="lumeflow-demo",
                clusterApiUrl=f"http://127.0.0.1:{CLUSTER_API_LOCAL_PORT}",
                serviceIdentityAuthority="fake",
                provisionInputs={},
                deployInputs={},
                shapeName=None,
                shapeHash=None,
                createdAt=1_900_000_000,
                deployedAt=1_900_000_000,
            ),
        )
        # The deploy inputs are the request's, without a credential.
        self.assertEqual(row.deployInputs["cluster_id"], _TEST_FAKE_MODE_CLUSTER_ID)
        self.assertEqual(row.deployInputs["public_host"], "34.118.0.9")
        for credential in DEPLOY_INPUT_EXCLUDED_FIELDS:
            self.assertNotIn(credential, row.deployInputs)
        storedText = Path(store.path).read_bytes()
        self.assertNotIn(b"token-123", storedText)
        # The stored token is the one the cluster's Secret holds, and the file
        # holding it is the user's alone.
        self.assertEqual(
            store.readFixedCapabilityToken(_TEST_FAKE_MODE_CLUSTER_ID),
            runner.secretValue(SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME, SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY).decode("ascii"),
        )
        self.assertEqual(os.stat(store.path).st_mode & 0o777, 0o600)

    def test_aDeployFailingBeforeTheTokenLeavesTheRowWithNoTokenAndNoDeployedAt(self) -> None:
        # The namespace apply (YAML, the first stdin payload) is refused.
        runner = _FailingApplyRunner(fails=lambda text: not text.lstrip().startswith("{"))

        with self.assertRaises(subprocess.CalledProcessError):
            self._deploy(runner=runner, recorder=self._recorder)

        store = self._store()
        row = store.getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID)
        self.assertIsNotNone(row)
        self.assertEqual(row.clusterName, "c1")
        self.assertIsNone(row.deployedAt)
        self.assertIsNone(store.readFixedCapabilityToken(_TEST_FAKE_MODE_CLUSTER_ID))
        self.assertEqual(runner.appliedSecretNames, [])

    def test_aDeployFailingAfterTheTokenKeepsTheTokenAndNoDeployedAt(self) -> None:
        runner = _SecretStoreRunner()

        def _refusePlan(*, request: ApplyDeploymentPlanRequest) -> None:
            raise RuntimeError("the plan apply failed")

        with self.assertRaisesRegex(RuntimeError, "the plan apply failed"):
            self._deploy(runner=runner, recorder=self._recorder, applyPlan=_refusePlan)

        store = self._store()
        self.assertIsNone(store.getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID).deployedAt)
        self.assertEqual(
            store.readFixedCapabilityToken(_TEST_FAKE_MODE_CLUSTER_ID),
            runner.secretValue(SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME, SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY).decode("ascii"),
        )

    def test_aRedeployKeepsCreatedAtAndStampsANewDeployedAt(self) -> None:
        self._deploy(runner=_SecretStoreRunner(), recorder=LocalStateDeployRecorder(self._directory, clock=lambda: 100))
        self._deploy(runner=_SecretStoreRunner(), recorder=LocalStateDeployRecorder(self._directory, clock=lambda: 200))

        row = self._store().getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID)
        self.assertEqual((row.createdAt, row.deployedAt), (100, 200))

    def test_aNameRecordedForAnotherClusterIsRefusedBeforeAnyKubectlCall(self) -> None:
        otherId = "77777777-7777-4777-8777-777777777777"
        self._recorder.recordDeployStart(
            clusterUuid=otherId,
            name="c1",
            providerId="gke",
            kubeContext="gke_p_us-central1_c1",
            namespace="lumeflow-demo",
            clusterApiUrl="",
            serviceIdentityAuthority="fake",
            deployInputs={},
        )
        runner = _SecretStoreRunner()

        with self.assertRaises(local_state.ClusterNameConflictError) as raised:
            self._deploy(runner=runner, recorder=self._recorder)

        self.assertEqual(raised.exception.existingClusterUuid, otherId)
        self.assertEqual(raised.exception.requestedClusterUuid, _TEST_FAKE_MODE_CLUSTER_ID)
        self.assertEqual(runner.commands, [])
        self.assertIsNone(self._store().getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID))

    def _recordCreatedRow(self, *, name: str, provider: str) -> local_state.ClusterRow:
        """The row `clusters create` inserts before its deploy starts."""
        store = self._store()
        return store.upsertClusterForDeploy(
            clusterUuid=_TEST_FAKE_MODE_CLUSTER_ID,
            clusterName=name,
            provider=provider,
            kubeContext="created-context",
            namespace="lumeflow-demo",
            clusterApiUrl=None,
            serviceIdentityAuthority="fake",
            provisionInputs={"provider_id": provider, "cluster_name": name},
            deployInputs={"image_tag": "recorded"},
            now=100,
        )

    def test_aDeployOntoARecordedRowKeepsItsNameAndInputsUntilItSucceeds(self) -> None:
        self._recordCreatedRow(name="dev", provider="gke")

        def _refusePlan(*, request: ApplyDeploymentPlanRequest) -> None:
            raise RuntimeError("the plan apply failed")

        with self.assertRaisesRegex(RuntimeError, "the plan apply failed"):
            self._deploy(runner=_SecretStoreRunner(), recorder=self._recorder, applyPlan=_refusePlan)

        failed = self._store().getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID)
        # Named as create recorded it, not as the request names it ("c1"), and
        # the recorded inputs stand: the deploy did not succeed.
        self.assertEqual((failed.clusterName, failed.provider), ("dev", "gke"))
        self.assertEqual(failed.deployInputs, {"image_tag": "recorded"})
        self.assertEqual(failed.provisionInputs, {"provider_id": "gke", "cluster_name": "dev"})
        self.assertEqual(failed.kubeContext, "gke_p_us-central1_c1")
        self.assertIsNone(failed.deployedAt)

        self._deploy(runner=_SecretStoreRunner(), recorder=self._recorder)

        deployed = self._store().getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID)
        self.assertEqual((deployed.clusterName, deployed.createdAt), ("dev", 100))
        self.assertEqual(deployed.provisionInputs, {"provider_id": "gke", "cluster_name": "dev"})
        self.assertEqual(deployed.deployInputs["cluster_id"], _TEST_FAKE_MODE_CLUSTER_ID)
        self.assertEqual(deployed.deployInputs["public_host"], "34.118.0.9")
        self.assertEqual(deployed.deployedAt, 1_900_000_000)

    def test_aRowRecordedForAnotherProviderIsRefusedBeforeAnyKubectlCall(self) -> None:
        before = self._recordCreatedRow(name="alpha", provider="local")
        runner = _SecretStoreRunner()

        with self.assertRaisesRegex(local_state.LocalStateError, "recorded for provider 'local'"):
            self._deploy(runner=runner, recorder=self._recorder)

        self.assertEqual(runner.commands, [])
        self.assertEqual(self._store().getClusterByUuid(_TEST_FAKE_MODE_CLUSTER_ID), before)

    def test_aRecordedDeployWithNoClusterIdIsRefusedBeforeAnyKubectlCall(self) -> None:
        runner = _SecretStoreRunner()

        with self.assertRaisesRegex(ValueError, "needs the cluster's UUID"):
            self._deploy(
                runner=runner,
                recorder=self._recorder,
                request=dataclasses.replace(
                    _clusterManagerShapedRequest(reachability="public"), cluster_id=""
                ),
            )

        self.assertEqual(runner.commands, [])
        self.assertEqual(self._store().listClusters(), [])

    def test_withNoRecorderNoDatabaseIsCreated(self) -> None:
        runner = _SecretStoreRunner()

        self._deploy(runner=runner, recorder=None)

        self.assertIn(SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME, runner.appliedSecretNames)
        self.assertEqual(os.listdir(self._directory), [])


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)
    unittest.main()
