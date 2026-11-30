"""The identity-authority knob's CTS URL rule, checked in the default sweep.

`deploy_orchestration_test` is tagged manual, so a regression that let a bad
`cts_base_url` through to kubectl -- `resolveCtsBaseUrl` moved below the
readiness wait or the `fake`-mode pre-step -- would pass every test the default
`bazel test //lumecode/actgraph/cluster/...` runs. These fail instead.

`deploy()` runs for real against a recording command runner, the real
materializer and real Ed25519 trust material. Only plan application, the step
that talks to a cluster, is captured instead of executed.
"""

import base64
import dataclasses
import logging
import os
import tempfile
import unittest
from collections.abc import Callable

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from lumecode.iam.common.token_env import readTokenEnv
from lumecode.actgraph.cluster.components import (
    SECURITY_CONTROLLER_SIM_ANCHORS_KEY,
    SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.cluster.deploy_orchestration import (
    CommandRunner,
    DeployOrchestrator,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    materializeClusterManifests,
)
from lumecode.actgraph.cluster.models import (
    DeployRequest,
    MaterializeClusterManifestsRequest,
    MaterializedCluster,
    SecurityControllerTrust,
)
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")


logging.basicConfig(level=logging.INFO)

# A workload principal, the form the deploy's default-identity check requires.
_DEFAULT_IDENTITY = (
    "service:lumeflow-default@"
    "11111111-1111-1111-1111-111111111111-workloads.lumesof.dev"
)
_ORGANIZATION_ID = "33333333-3333-3333-3333-333333333333"
# A UUID: `fake` mode derives the organization and the token's file from it.
_FAKE_MODE_CLUSTER_ID = "44444444-4444-4444-4444-444444444444"
# The deploying Cluster Manager's token environment, staging's, as it reads it
# (unified design §4.5); the user issuer is its own and is not rendered.
_CLUSTER_MANAGER_ENVIRONMENT = {
    "LUMESOF_USER_ISSUER": "https://auth.api.lumesof-staging.dev",
    "LUMESOF_SIM_ISSUER": "https://sim.api.lumesof-staging.dev",
    "LUMESOF_CTS_ISSUER": "https://cts.api.lumesof-staging.dev",
    "LUMESOF_ORDINARY_AUDIENCE": "lumesof-staging.dev",
    "LUMESOF_IDENTITY_AUDIENCE": "identity.lumesof-staging.dev",
    "LUMESOF_SERVICES_AUDIENCE": "services.lumesof-staging.dev",
}
_TOKEN_ENV = readTokenEnv(
    _CLUSTER_MANAGER_ENVIRONMENT,
    userIssuer=True,
    simIssuer=True,
    ctsIssuer=True,
    ordinary=True,
    identity=True,
    services=True,
)
logger = logging.getLogger(__name__)
_CTS_BASE_URL = "https://cts.example.dev"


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
    """Records every argv and stdin payload; answers every read with nothing.

    The empty answer is what `kubectl get ... --ignore-not-found` prints for an
    object that is not there, so a `fake`-mode deploy sees a fresh cluster.
    """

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


def _lumesofModeRequest(*, cts_base_url: str = _CTS_BASE_URL) -> DeployRequest:
    """A `lumesof`-mode cluster whose caller supplies all Security Controller material."""
    return DeployRequest(
        shape=_TEST_SHAPE,
        service_identity_authority="lumesof",
        organization_id=_ORGANIZATION_ID,
        provider_id="local",
        kube_context="minikube",
        namespace="lumeflow-demo",
        public_host="127.0.0.1",
        executor_type="kubernetes",
        oci_registry_type="none",
        image_tag="test-tag",
        require_tls=False,
        gcloud_access_token="token-123",
        security_controller_bootstrap_token=(
            base64.urlsafe_b64encode(os.urandom(32)).decode("ascii").rstrip("=")
        ),
        security_controller_cluster_secret=base64.b64encode(os.urandom(32)).decode("ascii"),
        sim_api_base_url="https://sim.example.dev",
        token_env=_TOKEN_ENV,
        cts_base_url=cts_base_url,
        cluster_default_workload_identity=_DEFAULT_IDENTITY,
        security_controller_trust=SecurityControllerTrust(
            sim_anchors_pem=_simAnchorsPem(),
        ),
    )


def _fakeModeRequest(*, cts_base_url: str = "") -> DeployRequest:
    """A `fake`-mode deploy carrying nothing `lumectl` is meant to supply."""
    return dataclasses.replace(
        _lumesofModeRequest(),
        service_identity_authority="fake",
        sim_api_base_url="",
        token_env=None,
        cts_base_url=cts_base_url,
        organization_id="",
        security_controller_bootstrap_token="",
        security_controller_cluster_secret="",
        security_controller_trust=SecurityControllerTrust(),
        cluster_id=_FAKE_MODE_CLUSTER_ID,
    )


def _resourceByKindAndName(resources, *, kind: str, name: str) -> dict:
    for resource in resources:
        if resource.get("kind") != kind:
            continue
        metadata = resource.get("metadata", {})
        if isinstance(metadata, dict) and metadata.get("name") == name:
            return resource
    raise AssertionError(f"Missing {kind}/{name} in the materialized cluster.")


class DeployAuthorityKnobTest(unittest.TestCase):
    def setUp(self) -> None:
        # A `fake`-mode deploy stores the cluster's fixed capability token in
        # the developer's config directory; point it at a throwaway one.
        configDir = tempfile.TemporaryDirectory(prefix="deploy_authority_knob_test_")
        self.addCleanup(configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir.name

        def _restore() -> None:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.addCleanup(_restore)

    def test_lumesofModeWithNoCtsBaseUrlIsRefusedBeforeAnyCommand(self) -> None:
        """A `lumesof`-mode render without the URL is a pod that exits at startup.

        Refused through `resolveCtsBaseUrl` before any kubectl call, so not even
        the context switch or the readiness probe has run.
        """
        runner = _RecordingCommandRunner()

        with self.assertRaises(ValueError) as raised:
            DeployOrchestrator(
                command_runner=runner, sleep_fn=lambda seconds: None
            ).deploy(request=_lumesofModeRequest(cts_base_url=""))

        self.assertEqual(
            str(raised.exception),
            "cts_base_url is required when service_identity_authority is "
            "'lumesof': the Security Controller discovers the capability "
            "verification keys from it.",
        )
        self.assertEqual(runner.commands, [])

    def test_fakeModeWithACtsBaseUrlIsRefusedBeforeAnyCommand(self) -> None:
        """`fake` mode has no Capability Token Service to point at.

        Refused before the `fake`-mode pre-step reads the cluster's Secrets
        back, and before the readiness wait that precedes it.
        """
        runner = _RecordingCommandRunner()

        with self.assertRaises(ValueError) as raised:
            DeployOrchestrator(
                command_runner=runner, sleep_fn=lambda seconds: None
            ).deploy(request=_fakeModeRequest(cts_base_url=_CTS_BASE_URL))

        self.assertEqual(
            str(raised.exception),
            f"cts_base_url {_CTS_BASE_URL!r} cannot be combined with "
            "service_identity_authority='fake', which has no Capability Token "
            "Service; the cluster admits with its fixed token.",
        )
        self.assertEqual(runner.commands, [])
        self.assertEqual(runner.inputs, [])

    def test_lumesofModeWithAnEmptyTrustIsRefusedBeforeAnyApply(self) -> None:
        """No anchors is a Security Controller that crash-loops on its trust file."""
        self._assertTrustRefusedBeforeAnyApply(trust=SecurityControllerTrust())

    def test_lumesofModeWithWhitespaceOnlyAnchorsIsRefusedBeforeAnyApply(self) -> None:
        """Whitespace is no anchors: the same refusal as an empty trust."""
        self._assertTrustRefusedBeforeAnyApply(
            trust=SecurityControllerTrust(sim_anchors_pem=" \n\t \n")
        )

    def test_lumesofModeRendersTheCtsUrlIntoTheSecurityControllerArgvBesideAnAnchorsOnlyTrust(
        self,
    ) -> None:
        """End to end: deploy request -> materialize request -> manifests."""
        request = _lumesofModeRequest()

        materializeRequest, rendered = self._deploy(request=request)

        self.assertEqual(materializeRequest.cts_base_url, _CTS_BASE_URL)
        trustConfigMap = _resourceByKindAndName(
            rendered.resources,
            kind="ConfigMap",
            name=SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME,
        )
        self.assertEqual(
            trustConfigMap["data"],
            {
                SECURITY_CONTROLLER_SIM_ANCHORS_KEY: (
                    request.security_controller_trust.sim_anchors_pem
                )
            },
        )
        securityControllerArgs = _resourceByKindAndName(
            rendered.resources, kind="Deployment", name="security-controller"
        )["spec"]["template"]["spec"]["containers"][0]["args"]
        self.assertIn(f"--cts-base-url={_CTS_BASE_URL}", securityControllerArgs)
        # Nothing names the fixed token beside it: that is `fake` mode's way in.
        self.assertFalse(
            [
                arg
                for arg in securityControllerArgs
                if arg.startswith("--fake-capability-token-path")
            ]
        )

    def test_fakeModeHandsMaterializationNoCtsUrlAndAnAnchorsOnlyTrust(self) -> None:
        """The `fake`-mode pre-step fills in the trust; no CTS URL comes with it."""
        materializeRequest, _ = self._deploy(request=_fakeModeRequest())

        self.assertEqual(materializeRequest.cts_base_url, "")
        trust = materializeRequest.security_controller_trust
        self.assertEqual(
            [field.name for field in dataclasses.fields(trust)], ["sim_anchors_pem"]
        )
        # The pre-step generated the anchors: the trust is not merely empty.
        self.assertIn("BEGIN PUBLIC KEY", trust.sim_anchors_pem)

    def test_aDeployRequestsRegistryValuesBecomeTheSecurityControllerFlags(
        self,
    ) -> None:
        """End to end: `DeployRequest` -> materialize request -> argv (design §8.3, §8.7).

        Cluster Manager supplies its own API base URL and the LORe host on the
        deploy request in `lumesof` mode. Both have to survive the copy into
        the materialize request and the render; empty values render neither
        flag. No `--scp-api-base-url` is rendered: registry entries come from
        Cluster Manager.
        """
        for loreHost, clusterManagerApiBaseUrl, expectFlags in (
            (
                "lore.example.test",
                "https://cmgr.api.example.dev",
                [
                    "--cluster-manager-api-base-url=https://cmgr.api.example.dev",
                    "--lore-registry-host=lore.example.test",
                ],
            ),
            ("", "", []),
        ):
            with self.subTest(
                loreHost=loreHost, clusterManagerApiBaseUrl=clusterManagerApiBaseUrl
            ):
                materializeRequest, rendered = self._deploy(
                    request=dataclasses.replace(
                        _lumesofModeRequest(),
                        oci_registry_lore_host=loreHost,
                        cluster_manager_api_base_url=clusterManagerApiBaseUrl,
                    )
                )

                self.assertEqual(
                    materializeRequest.cluster_manager_api_base_url,
                    clusterManagerApiBaseUrl,
                )
                self.assertFalse(hasattr(materializeRequest, "scp_api_base_url"))
                self.assertEqual(materializeRequest.oci_registry_lore_host, loreHost)
                securityControllerArgs = _resourceByKindAndName(
                    rendered.resources, kind="Deployment", name="security-controller"
                )["spec"]["template"]["spec"]["containers"][0]["args"]
                self.assertEqual(
                    [
                        arg
                        for arg in securityControllerArgs
                        if arg.startswith(
                            (
                                "--lore-registry-host",
                                "--scp-api-base-url",
                                "--cluster-manager-api-base-url",
                            )
                        )
                    ],
                    expectFlags,
                )

    def test_aBadOciRegistryLoreHostIsRefusedAtRenderBeforeAnyApply(self) -> None:
        """The binary's own host rule runs before the first change, not in the Pod."""
        for refused in (
            "https://lore.example.test",
            "lore.example.test:0",
            "u@lore.example.test",
            "lore.example.test/v2",
        ):
            for clean in (False, True):
                with self.subTest(value=refused, clean=clean):
                    message = self._assertRefusedBeforeAnyChange(
                        request=dataclasses.replace(
                            _lumesofModeRequest(),
                            oci_registry_lore_host=refused,
                            clean=clean,
                        )
                    )
                    self.assertIn("--oci-registry-lore-host", message)
                    self.assertIn("bare registry host[:port]", message)

    def test_prepareClusterStartRefusesABadRegistryValueBeforeAnyChange(self) -> None:
        """Cluster Manager's entry point applies the same rules as `deploy`.

        `prepareClusterStart` applies the namespace and the credentials
        directly, so a bad value it let through would change the cluster before
        the materializer's own check ever ran.
        """
        for field, refused, flag in (
            ("oci_registry_lore_host", "https://lore.example.test", "--oci-registry-lore-host"),
        ):
            with self.subTest(field=field, value=refused):
                message = self._assertRefusedBeforeAnyChange(
                    request=dataclasses.replace(
                        _lumesofModeRequest(), **{field: refused}
                    ),
                    call=lambda orchestrator, request: orchestrator.prepareClusterStart(
                        request=request
                    ),
                )
                self.assertIn(flag, message)

    def _assertRefusedBeforeAnyChange(
        self,
        *,
        request: DeployRequest,
        call: Callable[[DeployOrchestrator, DeployRequest], object] = (
            lambda orchestrator, request: orchestrator.deploy(request=request)
        ),
    ) -> str:
        """Run `call` (by default `deploy`), expect a `ValueError`, and check
        nothing was changed.

        Like `_assertTrustRefusedBeforeAnyApply`: the read-only context switch
        and readiness probes may be recorded, but no `apply` or `delete`, no
        stdin payload and no plan application. Returns the refusal's message.
        """
        runner = _RecordingCommandRunner()
        applied: list[object] = []

        with self.assertRaises(ValueError) as raised:
            call(
                DeployOrchestrator(
                    command_runner=runner,
                    sleep_fn=lambda seconds: None,
                    apply_deployment_plan_fn=lambda *, request: applied.append(request),
                ),
                request,
            )

        self.assertEqual(
            [
                command
                for command in runner.commands
                if "apply" in command or "delete" in command
            ],
            [],
        )
        self.assertEqual(runner.inputs, [])
        self.assertEqual(applied, [])
        return str(raised.exception)

    def _assertTrustRefusedBeforeAnyApply(self, *, trust: SecurityControllerTrust) -> None:
        runner = _RecordingCommandRunner()
        applied: list[object] = []

        with self.assertRaises(ValueError) as raised:
            DeployOrchestrator(
                command_runner=runner,
                sleep_fn=lambda seconds: None,
                apply_deployment_plan_fn=lambda *, request: applied.append(request),
            ).deploy(
                request=dataclasses.replace(
                    _lumesofModeRequest(), security_controller_trust=trust
                )
            )

        self.assertEqual(
            str(raised.exception),
            "security_controller_trust must carry sim_anchors_pem when a "
            "Security Controller is deployed, which is every cluster since "
            "the service-identity-authority knob.",
        )
        # The trust check runs after `_ensureKubeApiReachable`, so the context
        # switch and the readiness probes -- all read-only -- have been
        # recorded by then. What must not have happened is any apply.
        self.assertFalse([command for command in runner.commands if "apply" in command])
        self.assertEqual(runner.inputs, [])
        self.assertEqual(applied, [])

    def test_clusterManagerApiBaseUrlRendersOntoTheSecurityControllerArgvOnlyWhenSet(self) -> None:
        """End to end: deploy request -> materialize request -> manifests. Set, the
        Security Controller gets `--cluster-manager-api-base-url`; unset, no such
        flag at all (the binary learns it in #7977)."""
        url = "https://clusters.api.lumesof-staging.dev"
        for supplied, expected in ((url, [f"--cluster-manager-api-base-url={url}"]), ("", [])):
            with self.subTest(supplied=supplied):
                request = dataclasses.replace(_lumesofModeRequest(), cluster_manager_api_base_url=supplied)
                materializeRequest, rendered = self._deploy(request=request)
                self.assertEqual(materializeRequest.cluster_manager_api_base_url, supplied)
                securityControllerArgs = _resourceByKindAndName(
                    rendered.resources, kind="Deployment", name="security-controller"
                )["spec"]["template"]["spec"]["containers"][0]["args"]
                logger.info(f"security-controller args with {supplied!r}: {securityControllerArgs}")
                self.assertEqual(
                    [arg for arg in securityControllerArgs if arg.startswith("--cluster-manager-api-base-url")],
                    expected,
                )

    def test_theTokenEnvironmentRendersAsTheSecurityControllersContainerEnvironment(self) -> None:
        """End to end, deploy request -> materialize request -> manifests
        (unified design §4.5; SC design §8.6, §8.7): `lumesof` mode renders the
        deploying Cluster Manager's SIM and CTS issuers and three audiences --
        not its user issuer -- and `fake` mode the consistent fake set; no
        audience is on the argv."""
        for name, request, expected in (
            (
                "lumesof",
                _lumesofModeRequest(),
                {k: v for k, v in _CLUSTER_MANAGER_ENVIRONMENT.items() if k != "LUMESOF_USER_ISSUER"},
            ),
            ("fake", _fakeModeRequest(), FAKE_TOKEN_ENV.asEnvironment()),
        ):
            with self.subTest(mode=name):
                _, rendered = self._deploy(request=request)
                container = _resourceByKindAndName(
                    rendered.resources, kind="Deployment", name="security-controller"
                )["spec"]["template"]["spec"]["containers"][0]
                environment = {
                    entry["name"]: entry["value"]
                    for entry in container["env"]
                    if entry["name"] != "LUMESOF_LOG_LEVEL"
                }
                logger.info(f"security-controller environment in {name} mode: {environment}")
                self.assertEqual(environment, expected)
                self.assertFalse([arg for arg in container["args"] if "audience" in arg])
        self.assertEqual(
            FAKE_TOKEN_ENV.asEnvironment(),
            {
                "LUMESOF_SIM_ISSUER": "https://sim.api.fake.lumesof.dev",
                "LUMESOF_CTS_ISSUER": "https://cts.api.fake.lumesof.dev",
                "LUMESOF_ORDINARY_AUDIENCE": "fake.lumesof.dev",
                "LUMESOF_IDENTITY_AUDIENCE": "identity.fake.lumesof.dev",
                "LUMESOF_SERVICES_AUDIENCE": "services.fake.lumesof.dev",
            },
        )

    def test_originEnvironmentDomainRendersOntoTheSecurityControllerOnlyWhenSet(self) -> None:
        """End to end, as the base URL above: `origin_environment_domain` set
        gives the Security Controller `--origin-environment-domain`; unset, no
        such flag (boundary design sections 6.4 and 7)."""
        for field, flag, value in (
            ("origin_environment_domain", "--origin-environment-domain", "lumesof-staging.dev"),
        ):
            for supplied, expected in ((value, [f"{flag}={value}"]), ("", [])):
                with self.subTest(field=field, supplied=supplied):
                    request = dataclasses.replace(_lumesofModeRequest(), **{field: supplied})
                    materializeRequest, rendered = self._deploy(request=request)
                    self.assertEqual(getattr(materializeRequest, field), supplied)
                    securityControllerArgs = _resourceByKindAndName(
                        rendered.resources, kind="Deployment", name="security-controller"
                    )["spec"]["template"]["spec"]["containers"][0]["args"]
                    logger.info(f"security-controller args with {field}={supplied!r}: {securityControllerArgs}")
                    self.assertEqual([arg for arg in securityControllerArgs if arg.startswith(flag)], expected)

    def test_clusterApiReachabilityInTheDeployConfigReachesTheGateway(self) -> None:
        """`config["cluster_api.reachability"]`, where Cluster Manager sets it,
        through the materialize request into the render: `public` renders the
        `cluster-api-origin` LoadBalancer Service, `private` and unset do not."""
        for config, expected in (
            ({"cluster_api.reachability": "public"}, True),
            ({"cluster_api.reachability": "private"}, False),
            ({}, False),
        ):
            with self.subTest(config=config):
                base = _lumesofModeRequest()
                request = dataclasses.replace(base, config={**base.config, **config})
                materializeRequest, rendered = self._deploy(request=request)
                self.assertEqual(materializeRequest.cluster_api_reachability, config.get("cluster_api.reachability", ""))
                services = [
                    resource["metadata"]["name"] for resource in rendered.resources if resource.get("kind") == "Service"
                ]
                logger.info(f"config {config}: cluster-api-origin rendered: {'cluster-api-origin' in services}")
                self.assertEqual("cluster-api-origin" in services, expected)

    def _deploy(
        self, *, request: DeployRequest
    ) -> tuple[MaterializeClusterManifestsRequest, MaterializedCluster]:
        """Run one real deploy; hand back what materialization got and made."""
        captured: list[tuple[MaterializeClusterManifestsRequest, MaterializedCluster]] = []
        applied: list[object] = []

        def _materialize(
            *, request: MaterializeClusterManifestsRequest
        ) -> MaterializedCluster:
            result = materializeClusterManifests(request=request)
            captured.append((request, result))
            return result

        DeployOrchestrator(
            command_runner=_RecordingCommandRunner(),
            sleep_fn=lambda seconds: None,
            materialize_cluster_fn=_materialize,
            apply_deployment_plan_fn=lambda *, request: applied.append(request),
        ).deploy(request=request)

        self.assertEqual(len(applied), 1)
        # The last render is the one applied; an earlier pass may compute TLS
        # requirements from the same request.
        self.assertTrue(captured)
        return captured[-1]


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
