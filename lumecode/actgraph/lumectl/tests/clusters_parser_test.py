from __future__ import annotations

import argparse
import base64
import contextlib
import io
import os
import shutil
import tempfile
import unittest
import unittest.mock

from lumecode.actgraph.cluster.deploy_orchestration import DeployOrchestrator
from lumecode.actgraph.cluster.local_provisioner import LocalProvisioner
from lumecode.actgraph.cluster.materialize_cluster_manifests import materializeClusterManifests
from lumecode.actgraph.cluster.models import SecurityControllerTrust
from lumecode.iam.common.token_env import TokenEnvError, readTokenEnv
from lumecode.actgraph.lumectl.clusters.commands import (
    deployRequestFromArgs,
    provisionRequestFromArgs,
    securityControllerTokenEnv,
)
from lumecode.actgraph.lumectl.core.cli_root import buildParser
from lumecode.actgraph.lumectl.core.errors import LumeCliError
from lumecode.actgraph.lumectl.core.profiles import resolveRuntimeConfig
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

# A managed environment's token environment, as a `lumesof`-mode `lumectl`
# deploy reads it from its process environment (unified design §4.5).
_STAGING_ENVIRONMENT = {
    "LUMESOF_SIM_ISSUER": "https://sim.api.lumesof-staging.dev",
    "LUMESOF_CTS_ISSUER": "https://cts.api.lumesof-staging.dev",
    "LUMESOF_ORDINARY_AUDIENCE": "lumesof-staging.dev",
    "LUMESOF_IDENTITY_AUDIENCE": "identity.lumesof-staging.dev",
    "LUMESOF_SERVICES_AUDIENCE": "services.lumesof-staging.dev",
}


def _withTokenEnv(args: argparse.Namespace) -> argparse.Namespace:
    """`args` as `runClustersCreate` hands them on: with the token environment
    it read, staging's here, before anything is provisioned."""
    return argparse.Namespace(
        **{**vars(args), "token_env": securityControllerTokenEnv(args, environ=_STAGING_ENVIRONMENT)}
    )


class ClustersParserTest(unittest.TestCase):
    def setUp(self) -> None:
        self._parser = buildParser()

    def test_parseClustersCreateLocal(self) -> None:
        parsed = self._parser.parse_args(["clusters", "create", "--provider", "local"])

        self.assertEqual(parsed.top_level_command, "clusters")
        self.assertEqual(parsed.clusters_command, "create")
        self.assertEqual(parsed.provider, "local")
        self.assertTrue(hasattr(parsed, "runCommand"))

    def test_parseClustersCreateTakesTheDeployFlags(self) -> None:
        parsed = self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "gke",
                "--context",
                "gke_test",
                "--public-host",
                "34.10.20.30",
                "--internal-host",
                "10.128.0.12",
            ]
        )

        self.assertEqual(parsed.top_level_command, "clusters")
        self.assertEqual(parsed.clusters_command, "create")
        self.assertEqual(parsed.provider, "gke")
        self.assertEqual(parsed.public_host, "34.10.20.30")
        self.assertEqual(parsed.internal_hosts, ["10.128.0.12"])

    def test_parseClustersCreateTlsFlags(self) -> None:
        parsed = self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "gke",
                "--context",
                "gke_test",
                "--public-host",
                "34.10.20.30",
                "--require-tls",
                "--gcloud-access-token",
                "token-123",
            ]
        )

        self.assertTrue(parsed.require_tls)
        self.assertEqual(parsed.gcloud_access_token, "token-123")

    def test_parseClustersCreateGcloudAccessToken(self) -> None:
        parsed = self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "gke",
                "--gcloud-access-token",
                "token-123",
            ]
        )

        self.assertEqual(parsed.gcloud_access_token, "token-123")

    def test_parseClustersCreateNoRequireTls(self) -> None:
        parsed = self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "local",
                "--context",
                "minikube",
                "--public-host",
                "127.0.0.1",
                "--no-require-tls",
            ]
        )

        self.assertFalse(parsed.require_tls)

    def test_parseClustersPrintLaunchCommand(self) -> None:
        parsed = self._parser.parse_args(["clusters", "print-launch-command", "--provider", "local"])

        self.assertEqual(parsed.clusters_command, "print-launch-command")
        self.assertEqual(parsed.commandPath, "clusters print-launch-command")

    def test_theTopologyRegionStillParses(self) -> None:
        parsed = self._parser.parse_args(
            ["clusters", "create", "--provider", "gke", "--topology-region", "us-central1"]
        )

        self.assertEqual(parsed.topology_region, "us-central1")

    def test_parseClustersCreateHasNoExecutorTypeAttribute(self) -> None:
        parsed = self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "local",
                "--context",
                "minikube",
                "--public-host",
                "192.168.49.2",
            ]
        )

        self.assertFalse(hasattr(parsed, "executor_type"))

    def test_createCarriesNoRetiredOperatorAttribute(self) -> None:
        parsed = self._parser.parse_args(["clusters", "create", "--provider", "local"])

        self.assertFalse(hasattr(parsed, "executor_type"))
        for retired in (
            "executor_operator_node_pool",
            "executor_operator_pod_range_name",
            "executor_operator_pod_range_cidr",
            "executor_operator_machine_type",
            "executor_operator_cpu_request",
            "substrate_quorum",
            "flow_db_ha_profile",
            "topology_zone_spread_policy",
        ):
            self.assertFalse(hasattr(parsed, retired), retired)

    def test_parseClustersRejectsTheRemovedExecutorTypeFlag(self) -> None:
        """`--executor-type` is gone: argparse refuses it as an unknown argument.

        Kubernetes is the only executor a cluster can run, so the flag had one
        accepted value and was pure noise. Asserted on every subcommand that
        used to take it, because they build their parsers separately and one
        of them could keep the old argument.
        """
        requiredArgsByCommand = {
            "create": ["--provider", "local"],
            "redeploy": ["dev"],
        }
        for command, requiredArgs in requiredArgsByCommand.items():
            with self.subTest(command=command):
                argv = ["clusters", command, *requiredArgs]
                # The positive control. Without it the negative below would
                # still pass on a parser that exits over a missing required
                # flag instead of over the argument under test.
                self._parser.parse_args(argv)

                stream = io.StringIO()
                with contextlib.redirect_stderr(stream):
                    with self.assertRaises(SystemExit):
                        self._parser.parse_args([*argv, "--executor-type", "kubernetes"])

                message = stream.getvalue()
                self.assertIn("unrecognized arguments", message)
                self.assertIn("--executor-type", message)

    def test_parseClustersLocalStatus(self) -> None:
        parsed = self._parser.parse_args(["clusters", "local", "status"])

        self.assertEqual(parsed.top_level_command, "clusters")
        self.assertEqual(parsed.clusters_command, "local")
        self.assertEqual(parsed.local_command, "status")
        self.assertFalse(parsed.verbose)
        self.assertTrue(hasattr(parsed, "runCommand"))
        self.assertEqual(parsed.commandPath, "clusters local status")

    def test_parseClustersLocalStatusVerbose(self) -> None:
        parsed = self._parser.parse_args(["clusters", "local", "status", "--verbose"])

        self.assertTrue(parsed.verbose)

    def test_parseClustersLocalLogs(self) -> None:
        parsed = self._parser.parse_args(["clusters", "local", "logs", "--component", "flow-server"])

        self.assertEqual(parsed.local_command, "logs")
        self.assertEqual(parsed.component, "flow-server")
        self.assertFalse(parsed.follow)
        self.assertTrue(hasattr(parsed, "runCommand"))

    def test_parseClustersLocalLogsFollow(self) -> None:
        parsed = self._parser.parse_args(
            ["clusters", "local", "logs", "--component", "opnet-server", "--follow", "--tail", "50"]
        )

        self.assertEqual(parsed.component, "opnet-server")
        self.assertTrue(parsed.follow)
        self.assertEqual(parsed.tail, 50)


    def test_nodePoolsIsNotAClustersCommand(self) -> None:
        # Retired with named operator pools (cluster shapes design section 9):
        # NAP creates the operator pools on GKE.
        clustersParser = next(
            action
            for action in self._parser._subparsers._group_actions[0].choices["clusters"]._actions
            if isinstance(action, argparse._SubParsersAction)
        )
        self.assertNotIn("node-pools", clustersParser.choices)
        for argv in (
            ["clusters", "node-pools", "list", "--provider", "local"],
            ["clusters", "node-pools", "create", "--provider", "local", "--name", "team-a"],
        ):
            with self.subTest(argv=argv):
                stderr = io.StringIO()
                with self.assertRaises(SystemExit):
                    with contextlib.redirect_stderr(stderr):
                        self._parser.parse_args(argv)
                self.assertIn("invalid choice: 'node-pools'", stderr.getvalue())


class ClustersDeploySecurityControllerBootstrapFlagsTest(unittest.TestCase):
    """The deploy flags carry file paths, and the request builder reads them."""

    def setUp(self) -> None:
        self._parser = buildParser()

    def _writeSecretFile(self, *, name: str, contents: str) -> str:
        directory = tempfile.mkdtemp()
        path = os.path.join(directory, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(contents)
        self.addCleanup(shutil.rmtree, directory, True)
        return path

    def _parseDeploy(self, *extraArgs: str) -> argparse.Namespace:
        return self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "local",
                "--context",
                "minikube",
                "--public-host",
                "127.0.0.1",
                "--namespace",
                "lumeflow-demo",
                *extraArgs,
            ]
        )

    def test_substrateMaxDeliveryAttemptsReachesTheSubstrateManifest(self) -> None:
        self.assertEqual(
            deployRequestFromArgs(args=self._parseDeploy()).substrate_max_delivery_attempts, 10
        )
        request = deployRequestFromArgs(
            args=self._parseDeploy("--substrate-max-delivery-attempts", "5")
        )
        self.assertEqual(request.substrate_max_delivery_attempts, 5)

        outputDir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, outputDir, True)
        materialized = materializeClusterManifests(
            request=DeployOrchestrator()._buildMaterializeRequest(
                request=request, output_dir=outputDir
            )
        )
        substrateArgs = [
            container["args"]
            for doc in materialized.resources
            if doc.get("kind") == "Deployment"
            and str(doc["metadata"]["name"]).startswith("opnet-substrate-replica")
            for container in doc["spec"]["template"]["spec"]["containers"]
            if container["name"] == "opnet-substrate"
        ]
        self.assertTrue(substrateArgs, "No opnet-substrate container rendered.")
        for args in substrateArgs:
            self.assertIn("--braft_opnet_state_machine_max_delivery_attempts=5", args)

    def test_bootstrapFlagsDefaultToEmpty(self) -> None:
        parsed = self._parseDeploy()

        self.assertEqual(parsed.security_controller_bootstrap_token_file, "")
        self.assertEqual(parsed.security_controller_cluster_secret_file, "")

    def test_theLoreHostFlagReachesTheDeployRequestStripped(self) -> None:
        """`--oci-registry-lore-host` is threaded to the request, and defaults empty."""
        request = deployRequestFromArgs(
            args=self._parseDeploy("--oci-registry-lore-host", "  lore.example.test ")
        )
        self.assertEqual(request.oci_registry_lore_host, "lore.example.test")
        self.assertEqual(
            deployRequestFromArgs(args=self._parseDeploy()).oci_registry_lore_host, ""
        )

    def test_bootstrapFlagsFlowThroughToTheDeployRequest(self) -> None:
        token = base64.urlsafe_b64encode(os.urandom(32)).decode("ascii").rstrip("=")
        clusterSecret = base64.b64encode(os.urandom(32)).decode("ascii")
        tokenPath = self._writeSecretFile(name="token", contents=f"{token}\n")
        clusterSecretPath = self._writeSecretFile(
            name="cluster-secret", contents=f"{clusterSecret}\n"
        )

        parsed = self._parseDeploy(
            "--security-controller-bootstrap-token-file",
            tokenPath,
            "--security-controller-cluster-secret-file",
            clusterSecretPath,
        )
        request = deployRequestFromArgs(args=parsed)

        self.assertEqual(request.security_controller_bootstrap_token, token)
        self.assertEqual(request.security_controller_cluster_secret, clusterSecret)
        # The values are paths on the command line and only paths: the point of
        # a file flag is that neither secret is ever in this process's argv.
        self.assertNotIn(token, tokenPath)
        self.assertNotIn(clusterSecret, clusterSecretPath)

    def test_exactlyOneBootstrapFlagParsesAndIsRefusedByTheOrchestrator(self) -> None:
        tokenPath = self._writeSecretFile(name="token", contents="a-bootstrap-token")

        parsed = self._parseDeploy(
            "--security-controller-bootstrap-token-file", tokenPath
        )
        request = deployRequestFromArgs(args=parsed)

        self.assertEqual(request.security_controller_cluster_secret, "")
        with self.assertRaisesRegex(ValueError, "must be set together"):
            DeployOrchestrator()._applySecurityControllerBootstrapSecret(
                request=request
            )

    def test_identityFlagsDefaultToEmpty(self) -> None:
        parsed = self._parseDeploy()

        self.assertEqual(parsed.cluster_default_workload_identity, "")
        self.assertEqual(parsed.sim_anchors_file, "")
        self.assertEqual(parsed.cts_base_url, "")
        request = deployRequestFromArgs(args=parsed)
        self.assertEqual(request.cluster_default_workload_identity, "")
        self.assertTrue(request.security_controller_trust.isEmpty())
        self.assertEqual(request.cts_base_url, "")

    def test_identityFlagsFlowThroughToTheDeployRequest(self) -> None:
        """The anchors file is read *verbatim*, unlike the secret files.

        A PEM block is multi-line and is parsed byte for byte by the Security
        Controller. `_readSecretFile` strips whitespace, which is right for a
        token on one line and would silently drop a PEM bundle's trailing
        newline here.
        """
        principal = (
            "service:lumeflow-default@"
            "11111111-1111-1111-1111-111111111111-cluster.lumesof.dev"
        )
        anchorsPem = (
            "-----BEGIN PUBLIC KEY-----\n"
            "MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=\n"
            "-----END PUBLIC KEY-----\n"
        )
        anchorsPath = self._writeSecretFile(name="sim-anchors.pem", contents=anchorsPem)

        parsed = self._parseDeploy(
            "--cluster-default-workload-identity",
            principal,
            "--sim-anchors-file",
            anchorsPath,
        )
        request = deployRequestFromArgs(args=parsed)

        self.assertEqual(request.cluster_default_workload_identity, principal)
        self.assertEqual(request.security_controller_trust.sim_anchors_pem, anchorsPem)
        self.assertEqual(
            request.security_controller_trust,
            SecurityControllerTrust(sim_anchors_pem=anchorsPem),
        )

    def test_theRemovedCapabilityJwksFileFlagIsRejectedByTheParser(self) -> None:
        """Capability keys are discovered from the CTS, never provisioned (§8.6)."""
        # The positive control: the same argv without the flag parses.
        self._parseDeploy()
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            with self.assertRaises(SystemExit):
                self._parseDeploy("--capability-jwks-file", "/tmp/keys.json")
        self.assertIn("unrecognized arguments", stderr.getvalue())
        self.assertIn("--capability-jwks-file", stderr.getvalue())

    def test_theCtsBaseUrlReachesTheRequestAndLumesofModeRequiresIt(self) -> None:
        """`--cts-base-url` is carried as given, and the orchestrator enforces it.

        Enforced where `--sim-api-base-url` is: the orchestrator resolves the
        knob before its first kubectl call, through `resolveCtsBaseUrl`. Driven
        here from the parsed command line rather than a hand-built request.
        """
        lumesofArgs = (
            "--service-identity-authority",
            "lumesof",
            "--sim-api-base-url",
            "https://sim.example.dev",
        )
        request = deployRequestFromArgs(
            args=_withTokenEnv(
                self._parseDeploy(*lumesofArgs, "--cts-base-url", "https://cts.example.dev")
            )
        )
        self.assertEqual(request.cts_base_url, "https://cts.example.dev")
        self.assertEqual(
            DeployOrchestrator._resolveServiceIdentityAuthority(
                request=request
            ).cts_base_url,
            "https://cts.example.dev",
        )

        missing = deployRequestFromArgs(args=_withTokenEnv(self._parseDeploy(*lumesofArgs)))
        with self.assertRaisesRegex(
            ValueError, "cts_base_url is required when service_identity_authority"
        ):
            DeployOrchestrator._resolveServiceIdentityAuthority(request=missing)

        # And `fake` mode, the default, refuses one.
        fakeWithUrl = deployRequestFromArgs(
            args=self._parseDeploy("--cts-base-url", "https://cts.example.dev")
        )
        with self.assertRaisesRegex(ValueError, "has no Capability Token Service"):
            DeployOrchestrator._resolveServiceIdentityAuthority(request=fakeWithUrl)

    def test_theServiceIdentityAuthorityFlagDefaultsToFakeAndReachesTheRequest(
        self,
    ) -> None:
        """The knob of Security Controller design §8.7, on the command line.

        Fixed at cluster creation, so the value a deploy is given is the value
        the cluster keeps -- and the default is the one a developer or a
        self-hosted operator gets without asking for anything.
        """
        self.assertEqual(
            self._parseDeploy().service_identity_authority, "fake"
        )

        parsed = self._parseDeploy(
            "--service-identity-authority",
            "lumesof",
            "--sim-api-base-url",
            "https://sim.example.dev",
        )
        request = deployRequestFromArgs(args=_withTokenEnv(parsed))

        self.assertEqual(request.service_identity_authority, "lumesof")
        self.assertEqual(request.sim_api_base_url, "https://sim.example.dev")
        # The token environment travels beside the URL; the orchestrator
        # resolves and checks it (unified design §4.5).
        self.assertEqual(
            request.token_env,
            readTokenEnv(
                _STAGING_ENVIRONMENT,
                simIssuer=True,
                ctsIssuer=True,
                ordinary=True,
                identity=True,
                services=True,
            ),
        )
        self.assertIsNone(
            deployRequestFromArgs(args=_withTokenEnv(self._parseDeploy())).token_env
        )

    def test_lumesofModeReadsTheTokenEnvironmentFromTheProcessEnvironment(self) -> None:
        """A `lumesof`-mode deploy reads the Security Controller's five token
        variables from `lumectl`'s own environment through `readTokenEnv`, each
        required; `fake` mode reads none and renders the fake set. The
        per-field flags are gone (unified design §4.5)."""
        lumesof = self._parseDeploy("--service-identity-authority", "lumesof")
        self.assertEqual(
            securityControllerTokenEnv(lumesof, environ=_STAGING_ENVIRONMENT).servicesAudience,
            "services.lumesof-staging.dev",
        )
        for name in _STAGING_ENVIRONMENT:
            with self.subTest(missing=name):
                environ = {k: v for k, v in _STAGING_ENVIRONMENT.items() if k != name}
                with self.assertRaises(TokenEnvError) as raised:
                    securityControllerTokenEnv(lumesof, environ=environ)
                self.assertIn(name, str(raised.exception))
        self.assertIsNone(securityControllerTokenEnv(self._parseDeploy(), environ={}))
        for flag in ("--sim-api-identity-audience", "--sim-api-services-audience"):
            with self.subTest(flag=flag):
                with contextlib.redirect_stderr(io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit):
                        self._parseDeploy(flag, "identity.example.dev")
                self.assertIn("unrecognized arguments", stderr.getvalue())

    def test_anUnknownServiceIdentityAuthorityIsRejectedByTheParser(self) -> None:
        """argparse refuses it, so the mistake never reaches a deploy at all.

        The orchestrator refuses it too -- the library is reachable without
        this CLI -- but a typo caught here is caught before anything else runs.
        """
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            with self.assertRaises(SystemExit):
                self._parseDeploy("--service-identity-authority", "other")
        self.assertIn("other", stderr.getvalue())



class ReleaseFlagsTest(unittest.TestCase):
    """`--release`, `--image` and `--no-pin` on `create` (RELEASE_DESIGN.md §4)."""

    _DIGEST_REF = "registry.example/flow@sha256:" + "0" * 64

    def setUp(self) -> None:
        self._parser = buildParser()

    def _parseDeploy(self, *extraArgs: str) -> argparse.Namespace:
        return self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "local",
                "--context",
                "minikube",
                "--public-host",
                "127.0.0.1",
                *extraArgs,
            ]
        )

    def test_theDefaultsLeaveReleaseModeAtStablePinned(self) -> None:
        parsed = self._parseDeploy()

        self.assertEqual(parsed.release, "")
        self.assertEqual(parsed.image, [])
        self.assertFalse(parsed.no_pin)
        request = deployRequestFromArgs(args=parsed)
        self.assertEqual(request.image_source, "release")
        self.assertEqual(request.release_tag, "stable")
        self.assertTrue(request.pin_images)

    def test_theThreeFlagsParseAndReachTheDeployRequest(self) -> None:
        parsed = self._parseDeploy(
            "--release=1.1.0",
            "--image",
            f"flow_server={self._DIGEST_REF}",
            "--image",
            f"flow_db={self._DIGEST_REF}",
            "--no-pin",
        )

        self.assertEqual(parsed.release, "1.1.0")
        self.assertEqual(
            parsed.image, [f"flow_server={self._DIGEST_REF}", f"flow_db={self._DIGEST_REF}"]
        )
        self.assertTrue(parsed.no_pin)
        request = deployRequestFromArgs(args=parsed)
        self.assertEqual(request.release_tag, "1.1.0")
        self.assertFalse(request.pin_images)
        self.assertEqual(
            request.image_overrides,
            (("flow_db", self._DIGEST_REF), ("flow_server", self._DIGEST_REF)),
        )

    def test_theExecutorSidecarImageFlagBecomesTheSidecarOverride(self) -> None:
        parsed = self._parseDeploy("--build", "--executor-sidecar-image", self._DIGEST_REF)

        request = deployRequestFromArgs(args=parsed)

        self.assertEqual(request.image_source, "tag")
        self.assertEqual(request.image_overrides, (("braft_opnet_sidecar", self._DIGEST_REF),))

    def test_createTakesTheFlagsIntoTheProvisionRequest(self) -> None:
        parsed = self._parser.parse_args(
            ["clusters", "create", "--provider", "local", "--release", "1.1.0", "--image", f"flow_server={self._DIGEST_REF}"]
        )

        self.assertEqual(parsed.release, "1.1.0")
        request = provisionRequestFromArgs(args=parsed)
        self.assertEqual(request.image_source, "release")
        self.assertEqual(request.release_tag, "1.1.0")
        self.assertEqual(request.image_overrides, (("flow_server", self._DIGEST_REF),))

    def test_releaseWithBuildIsRefused(self) -> None:
        parsed = self._parseDeploy("--release=1.1.0", "--build")

        with self.assertRaisesRegex(ValueError, "^--release and --no-pin need release mode"):
            deployRequestFromArgs(args=parsed)


class KubeconfigProviderFlagsTest(unittest.TestCase):
    """The `--provider=kubeconfig` flag surface, end to end through argparse.

    The refusals are asserted through the request builders rather than through
    argparse, because that is where they live: a flag that means one thing on
    one provider and nothing on another cannot be a `choices` list.
    """

    def setUp(self) -> None:
        self._parser = buildParser()

    def _parseCreate(self, *extraArgs: str) -> argparse.Namespace:
        return self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "kubeconfig",
                "--context",
                "my-cluster",
                "--public-host",
                "10.0.0.5",
                *extraArgs,
            ]
        )

    def _parseDeploy(self, *extraArgs: str) -> argparse.Namespace:
        return self._parser.parse_args(
            [
                "clusters",
                "create",
                "--provider",
                "kubeconfig",
                "--context",
                "my-cluster",
                "--public-host",
                "10.0.0.5",
                *extraArgs,
            ]
        )

    def test_everySubcommandAcceptsTheProvider(self) -> None:
        for command in (
            ["clusters", "create"],
            ["clusters", "delete", "dev"],
            ["clusters", "print-launch-command"],
            ["clusters", "redeploy", "dev"],
        ):
            with self.subTest(command=" ".join(command)):
                parsed = self._parser.parse_args(
                    [*command, "--provider", "kubeconfig"]
                )
                self.assertEqual(parsed.provider, "kubeconfig")

    def test_theProviderFlagsParseAndReachTheProvisionRequest(self) -> None:
        parsed = self._parseCreate(
            "--storage-class",
            "fast-ssd",
            "--pod-cidr",
            "10.244.0.0/16",
            "--service-cidr",
            "10.96.0.0/12",
            "--ephemeral-substrate",
            "--allow-no-egress",
        )

        self.assertEqual(parsed.storage_class, "fast-ssd")
        self.assertEqual(parsed.pod_cidr, "10.244.0.0/16")
        self.assertEqual(parsed.service_cidr, "10.96.0.0/12")
        self.assertTrue(parsed.ephemeral_substrate)
        self.assertTrue(parsed.allow_no_egress)
        self.assertFalse(hasattr(parsed, "node_names"))

        request = provisionRequestFromArgs(args=parsed)
        self.assertEqual(request.public_host, "10.0.0.5")
        self.assertEqual(request.config["kubeconfig.storage_class"], "fast-ssd")
        self.assertEqual(request.config["kubeconfig.pod_cidr"], "10.244.0.0/16")
        self.assertEqual(request.config["kubeconfig.service_cidr"], "10.96.0.0/12")
        self.assertEqual(request.config["kubeconfig.ephemeral_substrate"], "true")
        self.assertEqual(request.config["kubeconfig.allow_no_egress"], "true")
        self.assertNotIn("kubeconfig.node_names", request.config)
        self.assertNotIn("executor_operator_node_pool", request.config)

    def test_theProviderFlagsDefaultToEmpty(self) -> None:
        parsed = self._parseCreate()

        self.assertEqual(parsed.storage_class, "")
        self.assertEqual(parsed.pod_cidr, "")
        self.assertEqual(parsed.service_cidr, "")
        self.assertFalse(parsed.ephemeral_substrate)
        self.assertFalse(parsed.allow_no_egress)
        self.assertFalse(parsed.suppress_compatibility_warnings)
        self.assertEqual(parsed.shape, "test")

    def test_theProviderFlagsParseAndReachTheDeployRequest(self) -> None:
        parsed = self._parseDeploy(
            "--storage-class", "fast-ssd", "--ephemeral-substrate"
        )
        request = deployRequestFromArgs(args=parsed)

        self.assertEqual(request.stateful_storage_class, "fast-ssd")
        self.assertTrue(request.ephemeral_substrate)
        self.assertEqual(request.config["kubeconfig.storage_class"], "fast-ssd")

    def test_nodeNamesIsRetired(self) -> None:
        # lumectl writes nothing to a kubeconfig cluster's nodes
        # (CLUSTER_SHAPES_DESIGN.md section 9): no command takes the flag.
        for argv in (
            ["clusters", "create", "--provider", "kubeconfig", "--node-names", "node-a"],
            ["clusters", "redeploy", "dev", "--node-names", "node-a"],
        ):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit):
                        self._parser.parse_args(argv)

    def test_suppressCompatibilityWarningsIsOnCreateOnly(self) -> None:
        self.assertTrue(
            self._parseCreate("--suppress-compatibility-warnings").suppress_compatibility_warnings
        )
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                self._parser.parse_args(
                    ["clusters", "redeploy", "dev", "--suppress-compatibility-warnings"]
                )

    def test_theRegistryDefaultsToNone(self) -> None:
        self.assertIsNone(self._parseCreate().oci_registry_type)
        self.assertEqual(
            provisionRequestFromArgs(args=self._parseCreate()).oci_registry_type,
            "none",
        )
        self.assertEqual(
            deployRequestFromArgs(args=self._parseDeploy()).oci_registry_type,
            "none",
        )

    def test_gcrIsAcceptedAndWarns(self) -> None:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            request = deployRequestFromArgs(
                args=self._parseDeploy("--oci-registry-type", "gcr")
            )

        self.assertEqual(request.oci_registry_type, "gcr")
        self.assertIn("This is a developer flow", printed.getvalue())

    def test_requireTlsIsRefused(self) -> None:
        with self.assertRaisesRegex(
            ValueError, "TLS is not available with --provider=kubeconfig"
        ):
            deployRequestFromArgs(args=self._parseDeploy("--require-tls"))

    def test_everyShapeParses(self) -> None:
        # Kubeconfig takes every shape; `create` adjusts it before the requests
        # are built (CLUSTER_SHAPES_DESIGN.md section 8.1), so these builders,
        # handed the shape as written, take it as written.
        self.assertEqual(
            deployRequestFromArgs(args=self._parseDeploy("--shape", "standard")).shape.metadata.name,
            "standard",
        )
        self.assertEqual(
            provisionRequestFromArgs(args=self._parseCreate("--shape", "standard")).shape.metadata.name,
            "standard",
        )

    def test_anUnnamedContextIsRefused(self) -> None:
        parsed = self._parser.parse_args(
            ["clusters", "create", "--provider", "kubeconfig"]
        )

        with self.assertRaisesRegex(
            ValueError, "--context is required with --provider=kubeconfig"
        ):
            provisionRequestFromArgs(args=parsed)

    def test_theProviderFlagsAreRefusedOnAnotherProvider(self) -> None:
        for flagArgs, flagName in (
            (("--storage-class", "fast-ssd"), "--storage-class"),
            (("--pod-cidr", "10.244.0.0/16"), "--pod-cidr"),
            (("--service-cidr", "10.96.0.0/12"), "--service-cidr"),
            (("--ephemeral-substrate",), "--ephemeral-substrate"),
            (("--allow-no-egress",), "--allow-no-egress"),
        ):
            with self.subTest(flag=flagName):
                parsed = self._parser.parse_args(
                    [
                        "clusters",
                        "create",
                        "--provider",
                        "local",
                        *flagArgs,
                    ]
                )
                with self.assertRaisesRegex(
                    ValueError, f"{flagName} require --provider=kubeconfig"
                ):
                    provisionRequestFromArgs(args=parsed)


class InsecureRegistryFlagTest(unittest.TestCase):
    """`--insecure-registry` on `clusters create`, `local` only."""

    def setUp(self) -> None:
        self._parser = buildParser()

    def _parse(self, command: str, provider: str, *extraArgs: str) -> argparse.Namespace:
        return self._parser.parse_args(
            [
                "clusters",
                command,
                "--provider",
                provider,
                "--context",
                "my-cluster",
                "--public-host",
                "10.0.0.5",
                *extraArgs,
            ]
        )

    def test_createTakesTheRepeatableFlagOnLocal(self) -> None:
        parsed = self._parse(
            "create",
            "local",
            "--insecure-registry",
            "host.minikube.internal:5000",
            "--insecure-registry=10.0.0.0/8",
        )

        request = provisionRequestFromArgs(args=parsed)

        self.assertEqual(
            request.insecure_registries,
            ("host.minikube.internal:5000", "10.0.0.0/8"),
        )

    def test_theFlagReachesTheMinikubeStartOfANewProfile(self) -> None:
        parsed = self._parse(
            "create", "local", "--insecure-registry", "host.minikube.internal:5000"
        )

        args = LocalProvisioner().minikubeStartArgs(
            request=provisionRequestFromArgs(args=parsed), profile_exists=False
        )

        self.assertIn("--insecure-registry=host.minikube.internal:5000", args)

    def test_withoutTheFlagTheRequestHasNone(self) -> None:
        parsed = self._parse("create", "local")

        self.assertEqual(provisionRequestFromArgs(args=parsed).insecure_registries, ())

    def test_theFlagIsRefusedOnAnotherProvider(self) -> None:
        def _noTokenLookup(*args, **kwargs):
            raise AssertionError("a rejected flag must not first ask for a Google access token")

        for provider in ("gke", "kubeconfig"):
            with self.subTest(provider=provider):
                parsed = self._parse(
                    "create", provider, "--insecure-registry", "host.minikube.internal:5000"
                )

                with unittest.mock.patch(
                    "lumecode.actgraph.lumectl.clusters.commands.gcloudAccessTokenForArgs",
                    side_effect=_noTokenLookup,
                ), self.assertRaisesRegex(ValueError, "--insecure-registry requires --provider=local"):
                    provisionRequestFromArgs(args=parsed)

    def test_aValueMinikubeCannotTakeAsOneFlagIsRefused(self) -> None:
        for value in ("", "a:5000 b:5000", "a:5000,b:5000"):
            with self.subTest(value=value):
                parsed = self._parse("create", "local", f"--insecure-registry={value}")

                with self.assertRaisesRegex(ValueError, "no spaces or commas"):
                    provisionRequestFromArgs(args=parsed)

    def test_redeployDoesNotTakeTheFlag(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                self._parser.parse_args(
                    [
                        "clusters",
                        "redeploy",
                        "dev",
                        "--insecure-registry",
                        "host.minikube.internal:5000",
                    ]
                )


class CreateAndRedeployParserTest(unittest.TestCase):
    """The one `create` and `redeploy` (#8461); `deploy`, `up` and
    `local start|stop` are gone from the parser."""

    def setUp(self) -> None:
        self._parser = buildParser()

    def _refused(self, argv: list[str]) -> str:
        stream = io.StringIO()
        with contextlib.redirect_stderr(stream):
            with self.assertRaises(SystemExit):
                self._parser.parse_args(argv)
        return stream.getvalue()

    def test_createAndPrintLaunchCommandTakeTheShapeWithTestTheDefault(self) -> None:
        for command in ("create", "print-launch-command"):
            with self.subTest(command=command):
                self.assertEqual(
                    self._parser.parse_args(["clusters", command, "--provider", "gke"]).shape, "test"
                )
                self.assertEqual(
                    self._parser.parse_args(
                        ["clusters", command, "--provider", "gke", "--shape", "standard"]
                    ).shape,
                    "standard",
                )

    def test_theRetiredSizingAndZoneFlagsAreGoneFromEveryCommand(self) -> None:
        # The shape replaces them (CLUSTER_SHAPES_DESIGN.md section 9; lumectl
        # design, Clusters): argparse refuses each as an unknown argument.
        retired = (
            ["--machine-type", "e2-standard-4"],
            ["--node-count", "3"],
            ["--opnet-quorum", "1/1"],
            ["--flow-db-ha-profile", "single"],
            ["--executor-operator-node-pool", "ops"],
            ["--executor-operator-pod-range-name", "ops-pods"],
            ["--executor-operator-pod-range-cidr", "172.20.0.0/20"],
            ["--executor-operator-machine-type", "n2-standard-16"],
            ["--executor-operator-cpu-request", "250m"],
            ["--executor-operator-memory-request", "512Mi"],
            ["--executor-operator-cpu-limit", "1"],
            ["--executor-operator-memory-limit", "1Gi"],
            ["--opnet-zone-spread-policy", "strict"],
            ["--topology-requested-zones", "us-central1-a"],
            ["--topology-resolved-zones", "us-central1-a"],
        )
        for command in ("create", "print-launch-command", "reconcile-host-routing"):
            for flag in retired:
                with self.subTest(command=command, flag=flag[0]):
                    self.assertIn(
                        "unrecognized arguments",
                        self._refused(["clusters", command, "--provider", "gke", *flag]),
                    )

    def test_theRemovedCommandsAreNotInTheParser(self) -> None:
        for argv in (
            ["clusters", "deploy", "--provider", "local", "--context", "c", "--public-host", "h"],
            ["clusters", "up", "--provider", "local"],
            ["clusters", "local", "start"],
            ["clusters", "local", "stop"],
        ):
            with self.subTest(argv=" ".join(argv)):
                self.assertIn("invalid choice", self._refused(argv))

    def test_theLocalUtilitiesStay(self) -> None:
        for command in ("status", "logs --component flow-server", "port-forward", "smoke"):
            with self.subTest(command=command):
                parsed = self._parser.parse_args(["clusters", "local", *command.split()])
                self.assertEqual(parsed.commandPath, f"clusters local {command.split()[0]}")

    def test_createAcceptsLumesofSoItCanRefuseIt(self) -> None:
        parsed = self._parser.parse_args(["clusters", "create", "--provider", "lumesof"])

        self.assertEqual(parsed.provider, "lumesof")

    def test_printLaunchCommandAndRedeployDoNotTakeLumesof(self) -> None:
        self.assertIn(
            "invalid choice",
            self._refused(["clusters", "print-launch-command", "--provider", "lumesof"]),
        )

    def test_createHasNoClusterIdFlagOfItsOwn(self) -> None:
        self.assertIn(
            "unrecognized arguments",
            self._refused(
                ["clusters", "create", "--provider", "local", "--cluster-id", "5a0c1000-0000-4000-8000-000000000001"]
            ),
        )

    def test_redeployTakesTheClusterCredentialsAndOverrides(self) -> None:
        parsed = self._parser.parse_args(
            [
                "clusters", "redeploy",
                "dev",
                "--provider", "local",
                "--gcloud-access-token", "token-123",
                "--security-controller-bootstrap-token-file", "/tmp/token",
                "--security-controller-cluster-secret-file", "/tmp/secret",
                "--image-tag", "t2",
                "--build",
                "--clean",
                "--log-level", "DEBUG",
                "--image", "flow_server=registry.example/flow@sha256:" + "0" * 64,
            ]
        )

        self.assertEqual(parsed.commandPath, "clusters redeploy")
        self.assertEqual((parsed.cluster, parsed.provider), ("dev", "local"))
        self.assertEqual(parsed.gcloud_access_token, "token-123")
        self.assertEqual(parsed.image_tag, "t2")
        self.assertTrue(parsed.build)
        self.assertTrue(parsed.clean)
        self.assertEqual(parsed.log_level, "DEBUG")

    def test_redeployNeedsTheClusterAndTakesNoProviderOrShapeFlags(self) -> None:
        self.assertIn(
            "the following arguments are required: CLUSTER", self._refused(["clusters", "redeploy"])
        )
        for flag in (
            ["--context", "minikube"],
            ["--public-host", "10.0.0.5"],
            ["--namespace", "lumeflow"],
            ["--project-id", "test-project"],
            ["--machine-type", "e2-standard-4"],
            ["--opnet-quorum", "1/1"],
            ["--executor-operator-cpu-request", "250m"],
            # The shape is frozen at creation (CLUSTER_SHAPES_DESIGN.md section 4.4).
            ["--shape", "test"],
        ):
            with self.subTest(flag=flag[0]):
                self.assertIn(
                    "unrecognized arguments",
                    self._refused(["clusters", "redeploy", "dev", *flag]),
                )


class ClusterArgumentTest(unittest.TestCase):
    """Every `clusters` command names its cluster as an argument, not a flag.

    `delete`, `redeploy` and `podhealth` take `CLUSTER`, `create` takes `NAME`;
    `--cluster` and `--cluster-name` are gone from them, while the jobs and
    requests commands keep `--cluster`. Run through lumectl's own root parser.
    """

    _CLUSTER_UUID = "5a0c1000-0000-4000-8000-0000000000aa"

    def setUp(self) -> None:
        self._parser = buildParser()

    def _usageError(self, argv: list[str]) -> str:
        """argparse's usage error for `argv`: exit `2` and its stderr."""
        stream = io.StringIO()
        with contextlib.redirect_stderr(stream):
            with self.assertRaises(SystemExit) as raised:
                self._parser.parse_args(argv)
        self.assertEqual(raised.exception.code, 2, stream.getvalue())
        return stream.getvalue()

    def test_eachCommandTakesTheClusterBeforeOrAfterItsFlags(self) -> None:
        # (command, the argument, the flags around it, the attribute it lands in)
        cases = (
            ("delete", "mj-gke", ["--provider", "gke", "--yolo-confirm", "gke:mj-gke", "--wait"], "cluster"),
            ("redeploy", "mj-gke", ["--provider", "gke", "--build", "--image-tag", "t2"], "cluster"),
            ("podhealth", "mj-gke", ["--provider", "gke", "--request-timeout", "5"], "cluster"),
            (
                "create",
                "mj-gke",
                ["--provider", "gke", "--build", "--image", "flow_server=r/f:t", "--external-host", "h"],
                "cluster_name",
            ),
        )
        for command, cluster, flags, attribute in cases:
            for order, argv in (
                ("before", ["clusters", command, cluster, *flags]),
                ("after", ["clusters", command, *flags, cluster]),
            ):
                with self.subTest(command=command, order=order):
                    parsed = self._parser.parse_args(argv)

                    self.assertEqual(parsed.clusters_command, command)
                    self.assertEqual(getattr(parsed, attribute), cluster)
                    self.assertEqual(parsed.provider, "gke")
        # A flag's own value is never taken for the cluster.
        parsed = self._parser.parse_args(
            ["clusters", "create", "--provider", "gke", "--image", "flow_server=r/f:t", "mj-gke"]
        )
        self.assertEqual((parsed.cluster_name, parsed.image), ("mj-gke", ["flow_server=r/f:t"]))

    def test_aUuidNamesTheClusterAsItsName(self) -> None:
        for command in ("delete", "redeploy", "podhealth"):
            with self.subTest(command=command):
                parsed = self._parser.parse_args(["clusters", command, self._CLUSTER_UUID])

                self.assertEqual(parsed.cluster, self._CLUSTER_UUID)

    def test_theOldSpellingsAreUsageErrors(self) -> None:
        # (the command line, what argparse's error says): an unknown flag, or a positional
        # left missing when the old flag took its value. Never a prefix match: `--cluster`
        # is not read as `create`'s `--cluster-default-workload-identity` or `podhealth`'s
        # `--cluster-api-url` / `--cluster-id`.
        cases = (
            (["clusters", "delete", "--cluster", "mj-gke"], "unrecognized arguments: --cluster"),
            (
                ["clusters", "delete", "--cluster=mj-gke", "--provider", "gke"],
                "the following arguments are required: CLUSTER",
            ),
            (["clusters", "redeploy", "--cluster", "mj-gke"], "unrecognized arguments: --cluster"),
            (["clusters", "redeploy", "--cluster=mj-gke"], "the following arguments are required: CLUSTER"),
            (["clusters", "podhealth", "--cluster", "mj-gke"], "unrecognized arguments: --cluster"),
            (
                ["clusters", "podhealth", "--cluster=mj-gke", "--provider", "gke"],
                "unrecognized arguments: --cluster=mj-gke",
            ),
            (
                ["clusters", "create", "--cluster", "dev", "--provider", "local"],
                "unrecognized arguments: --cluster",
            ),
            (
                ["clusters", "create", "--cluster=dev", "--provider", "local"],
                "unrecognized arguments: --cluster=dev",
            ),
            (
                ["clusters", "create", "--cluster-name", "mj-gke", "--provider", "local"],
                "unrecognized arguments: --cluster-name",
            ),
            (
                ["clusters", "create", "--provider", "local", "--cluster-name=mj-gke"],
                "unrecognized arguments: --cluster-name=mj-gke",
            ),
        )
        for argv, refusal in cases:
            with self.subTest(argv=argv):
                message = self._usageError(argv)

                self.assertIn(f"error: {refusal}", message)

    def test_theClustersCommandsRefuseAnAbbreviatedFlag(self) -> None:
        # (the command line, what argparse's error says): a flag's prefix is never its flag.
        cases = (
            (["clusters", "delete", "mj", "--prov", "gke"], "unrecognized arguments: --prov gke"),
            (["clusters", "redeploy", "mj", "--prov", "gke"], "unrecognized arguments: --prov gke"),
            (["clusters", "podhealth", "mj", "--prov", "gke"], "unrecognized arguments: --prov gke"),
            (
                ["clusters", "podhealth", "mj", "--cluster-api", "unix:///tmp/gw.sock"],
                "unrecognized arguments: --cluster-api",
            ),
            (
                ["clusters", "create", "mj", "--prov", "gke"],
                "the following arguments are required: --provider",
            ),
            (
                ["clusters", "create", "mj", "--provider", "gke", "--cont", "ctx"],
                "unrecognized arguments: --cont ctx",
            ),
            (
                ["clusters", "print-launch-command", "--provider", "local", "--cluster-n", "x"],
                "unrecognized arguments: --cluster-n x",
            ),
            # The nested `clusters local` parsers too.
            (
                ["clusters", "local", "logs", "--comp", "flow-server"],
                "the following arguments are required: --component",
            ),
        )
        for argv, refusal in cases:
            with self.subTest(argv=argv):
                message = self._usageError(argv)

                self.assertIn(f"error: {refusal}", message)
        # The full names parse.
        parsed = self._parser.parse_args(["clusters", "delete", "mj", "--provider", "gke"])
        self.assertEqual((parsed.cluster, parsed.provider), ("mj", "gke"))

    def test_deleteAndRedeployNeedTheCluster(self) -> None:
        for command in ("delete", "redeploy"):
            with self.subTest(command=command):
                message = self._usageError(["clusters", command, "--provider", "local"])

                self.assertIn("the following arguments are required: CLUSTER", message)

    def test_theHelpShowsTheArgument(self) -> None:
        for command, metavar in (("delete", "CLUSTER"), ("redeploy", "CLUSTER"), ("podhealth", "[CLUSTER]"),
                                 ("create", "[NAME]")):
            with self.subTest(command=command):
                stream = io.StringIO()
                with contextlib.redirect_stdout(stream):
                    with self.assertRaises(SystemExit):
                        self._parser.parse_args(["clusters", command, "--help"])

                usage = stream.getvalue()
                self.assertIn(metavar, usage)
                self.assertNotRegex(usage, r"--cluster(-name)?\b(?!-)")

    def test_theJobsAndRequestsCommandsKeepTheClusterFlag(self) -> None:
        jobs = self._parser.parse_args(["jobs", "list", "--cluster", "dev", "--provider", "local"])
        requests = self._parser.parse_args(
            [
                "requests", "submit-sync", "--cluster", "dev", "--provider", "local",
                "--app-id", "a", "--payload", "x", "--payload-type-url", "t",
            ]
        )

        self.assertEqual((jobs.cluster, jobs.provider), ("dev", "local"))
        self.assertEqual((requests.cluster, requests.provider), ("dev", "local"))

    def test_podhealthNamedByUrlAndIdTakesNoArgument(self) -> None:
        for argv in (
            ["clusters", "podhealth", "--cluster-api-url", "unix:///tmp/gw.sock", "--cluster-id", self._CLUSTER_UUID],
            # The global spelling, before the command.
            ["--cluster-api-url", "unix:///tmp/gw.sock", "--cluster-id", self._CLUSTER_UUID, "clusters", "podhealth"],
        ):
            with self.subTest(argv=argv):
                parsed = self._parser.parse_args(argv)
                runtimeConfig = resolveRuntimeConfig(parsed)

                self.assertIsNone(parsed.cluster)
                self.assertEqual(runtimeConfig.profile.clusterApiUrl, "unix:///tmp/gw.sock")
                self.assertEqual(runtimeConfig.profile.clusterId, self._CLUSTER_UUID)
                self.assertEqual(runtimeConfig.profile.serviceIdentityAuthority, "fake")

    def test_podhealthRefusalsNameTheArgumentAndTheJobsOnesTheFlag(self) -> None:
        # (podhealth's command line, the same for `jobs list`, what podhealth's refusal says)
        cases = (
            (
                ["--provider", "local"],
                "clusters podhealth: --provider narrows CLUSTER; pass the cluster's name or UUID as "
                "CLUSTER with it.",
                "jobs list: --provider narrows --cluster; pass --cluster <name|uuid> with it.",
            ),
            (
                ["--cluster-id", self._CLUSTER_UUID],
                "clusters podhealth: CLUSTER and --cluster-id cannot be given together: the cluster "
                "CLUSTER names supplies its cluster id.",
                "jobs list: --cluster and --cluster-id cannot be given together: the cluster "
                "--cluster names supplies its cluster id.",
            ),
        )
        for flags, podhealthMessage, jobsMessage in cases:
            with self.subTest(flags=flags):
                withCluster = ["dev"] if "--cluster-id" in flags else []
                jobsCluster = ["--cluster", "dev"] if "--cluster-id" in flags else []
                with self.assertRaises(LumeCliError) as podhealth:
                    resolveRuntimeConfig(
                        self._parser.parse_args(["clusters", "podhealth", *withCluster, *flags])
                    )
                with self.assertRaises(LumeCliError) as jobs:
                    resolveRuntimeConfig(self._parser.parse_args(["jobs", "list", *jobsCluster, *flags]))

                self.assertEqual(podhealth.exception.message, podhealthMessage)
                self.assertEqual(jobs.exception.message, jobsMessage)
                self.assertNotIn("--cluster ", podhealth.exception.message)


class ClustersPullConnectionParserTest(unittest.TestCase):
    """`clusters attach-pull-connection`, `detach-pull-connection` and
    `list-pull-connections` through lumectl's own root parser."""

    _CONNECTION = "7b1d2000-0000-4000-8000-0000000000bb"
    _PREFIX = "us-central1-docker.pkg.dev/example-project/lumesof-e2e"

    def setUp(self) -> None:
        self._parser = buildParser()

    def _usageError(self, argv: list[str]) -> str:
        stream = io.StringIO()
        with contextlib.redirect_stderr(stream):
            with self.assertRaises(SystemExit) as raised:
                self._parser.parse_args(argv)
        self.assertEqual(raised.exception.code, 2, stream.getvalue())
        return stream.getvalue()

    def test_attachTakesTheClusterConnectionPrefixAndWait(self) -> None:
        flags = ["--connection", self._CONNECTION, "--repository-prefix", self._PREFIX, "--wait", "--wait-timeout", "90"]
        for order, argv in (
            ("before", ["clusters", "attach-pull-connection", "e2e-fixture", *flags]),
            ("after", ["clusters", "attach-pull-connection", *flags, "e2e-fixture"]),
        ):
            with self.subTest(order=order):
                parsed = self._parser.parse_args(argv)

                self.assertEqual(parsed.commandPath, "clusters attach-pull-connection")
                self.assertEqual(parsed.cluster, "e2e-fixture")
                self.assertEqual(parsed.connection, self._CONNECTION)
                self.assertEqual(parsed.repository_prefix, self._PREFIX)
                self.assertTrue(parsed.wait)
                self.assertEqual(parsed.wait_timeout, 90.0)
        unwaited = self._parser.parse_args(["clusters", "attach-pull-connection", "dev"])
        self.assertFalse(unwaited.wait)
        self.assertIsNone(unwaited.wait_timeout)

    def test_detachTakesTheClusterAndTheAttachmentId(self) -> None:
        parsed = self._parser.parse_args(
            ["clusters", "detach-pull-connection", "dev", "att-1", "--wait", "--wait-timeout", "30"]
        )

        self.assertEqual(parsed.commandPath, "clusters detach-pull-connection")
        self.assertEqual((parsed.cluster, parsed.attachment_id), ("dev", "att-1"))
        self.assertTrue(parsed.wait)
        self.assertEqual(parsed.wait_timeout, 30.0)
        self.assertIn(
            "the following arguments are required: ATTACHMENT_ID",
            self._usageError(["clusters", "detach-pull-connection", "dev"]),
        )

    def test_listTakesTheClusterOnly(self) -> None:
        parsed = self._parser.parse_args(["clusters", "list-pull-connections", "dev"])

        self.assertEqual(parsed.commandPath, "clusters list-pull-connections")
        self.assertEqual(parsed.cluster, "dev")
        self.assertIn(
            "unrecognized arguments: --wait",
            self._usageError(["clusters", "list-pull-connections", "dev", "--wait"]),
        )
        self.assertIn(
            "the following arguments are required: CLUSTER",
            self._usageError(["clusters", "list-pull-connections"]),
        )


if __name__ == "__main__":
    runTests()
