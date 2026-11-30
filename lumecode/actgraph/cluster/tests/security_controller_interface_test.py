"""The deployment contract between the cluster and the Security Controller binary.

Names have to agree across two packages that cannot import each other: the
Secret's name and its two keys are owned by `deploy_orchestration`, the mount
paths and the pod annotation are owned by `components`, and the directories and
file names the process reads are owned by `security_controller_main` and
`workload/trust.py`. A rename on any side produces a pod that mounts a
Secret or a ConfigMap it then cannot read -- which looks, from the outside, like
a Security Controller that simply never enrolls, or one that answers health and
refuses every exchange. This test is the only place they are compared, and it
imports the real modules rather than restating their literals.

The identity namespace name is here for the same reason: the manifest builder
no longer pre-creates one, so the *rule* is the only thing the two sides share.
"""

from __future__ import annotations

import argparse
import inspect
import os
import tempfile
import unittest

from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    PublicFormat,
)

from lumecode.actgraph.cluster.components import (
    IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
    SECURITY_CONTROLLER_API_PORT,
    SECURITY_CONTROLLER_API_PORT_NAME,
    OPERATOR_IMAGE_PULL_SECRET_NAME,
    SECURITY_CONTROLLER_BOOTSTRAP_MOUNT_PATH,
    SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
    SECURITY_CONTROLLER_FAKE_TOKEN_MOUNT_PATH,
    SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY,
    SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
    SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME,
    SERVICE_IDENTITY_AUTHORITY_FAKE,
    SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
    SECURITY_CONTROLLER_SERVICE_NAME,
    SECURITY_CONTROLLER_SIM_ANCHORS_KEY,
    SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION,
    SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME,
    SECURITY_CONTROLLER_TRUST_MOUNT_PATH,
    SECURITY_CONTROLLER_TRUST_VOLUME_NAME,
    SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH,
    SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED,
    SecurityControllerComponent,
    TOKEN_ENV_CONFIG_KEY,
)
from lumecode.iam.common.token_env import readTokenEnv
from lumecode.actgraph.cluster import deploy_orchestration
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster import oci_registry
from lumecode.actgraph.cluster.models import BuildContext
from lumecode.actgraph.cluster.providers import LocalProvider
from lumecode.actgraph.security_controller import security_controller_main
from lumecode.actgraph.security_controller.workload import admission, trust
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape
from lumecode.actgraph.cluster.materialize_cluster_manifests import shapeResourcesConfig
from lumecode.actgraph.cluster import components
from lumecode.actgraph.cluster import materialize_cluster_manifests
from lumecode.actgraph.cluster.gke_provisioner import GkeProvisioner
from lumecode.actgraph.cluster.kubeconfig_provisioner import KubeconfigProvisioner
from lumecode.actgraph.cluster.local_provisioner import LocalProvisioner
from lumecode.actgraph.cluster.models import MaterializeClusterManifestsRequest, ProvisionRequest
from lumecode.actgraph.cluster.providers import GkeProvider
from lumecode.actgraph.lumectl.core.profiles import loadProfiles
from lumecode.actgraph.runtime.v1.identity import credentials

# The `test` shape's per-component resources, which a component reads from the
# cluster config (CLUSTER_SHAPES_DESIGN.md section 5).
_SHAPE_CONFIG = shapeResourcesConfig(loadBuiltinShape("test"))

# The token environment the cluster config carries, staging's, as
# `buildCluster` resolves it for a `lumesof`-mode cluster (unified design §4.5).
_TOKEN_ENVIRONMENT = {
    "LUMESOF_SIM_ISSUER": "https://sim.api.lumesof-staging.dev",
    "LUMESOF_CTS_ISSUER": "https://cts.api.lumesof-staging.dev",
    "LUMESOF_ORDINARY_AUDIENCE": "lumesof-staging.dev",
    "LUMESOF_IDENTITY_AUDIENCE": "identity.lumesof-staging.dev",
    "LUMESOF_SERVICES_AUDIENCE": "services.lumesof-staging.dev",
}
_TOKEN_ENV = readTokenEnv(
    _TOKEN_ENVIRONMENT, simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
)
_CTS_BASE_URL = "https://cts.example.dev"
_DATABASE_FLAG = "--security-database-url=postgresql+asyncpg://x/y"


class SecurityControllerInterfaceTest(unittest.TestCase):
    def test_theMountPathIsTheDirectoryTheBinaryReads(self) -> None:
        self.assertEqual(
            SECURITY_CONTROLLER_BOOTSTRAP_MOUNT_PATH,
            security_controller_main.DEFAULT_BOOTSTRAP_SECRET_DIR,
        )
        container = self._container()
        self.assertEqual(
            container["volumeMounts"][0]["mountPath"],
            security_controller_main.DEFAULT_BOOTSTRAP_SECRET_DIR,
        )

    def test_theSecretKeysAreTheFileNamesTheBinaryReads(self) -> None:
        self.assertEqual(
            deploy_orchestration.SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY,
            security_controller_main.BOOTSTRAP_TOKEN_FILE_NAME,
        )
        self.assertEqual(
            deploy_orchestration.SECURITY_CONTROLLER_CLUSTER_SECRET_KEY,
            security_controller_main.CLUSTER_SECRET_FILE_NAME,
        )

    def test_theMountedSecretIsTheOneTheOrchestratorApplies(self) -> None:
        self.assertEqual(
            SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
            deploy_orchestration.SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
        )
        podSpec = self._podSpec()
        self.assertEqual(
            podSpec["volumes"][0]["secret"]["secretName"],
            deploy_orchestration.SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
        )

    def test_theRolloutAnnotationIsTheOneTheOrchestratorHashesFor(self) -> None:
        self.assertEqual(
            SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION,
            deploy_orchestration.SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION,
        )

    def test_theServiceAndTheContainerAgreeOnTheApiPort(self) -> None:
        """The exchange port the Service publishes is the one the pod declares.

        The binary does not listen on it yet and exposes no constant for it --
        PR 11 of the workload identity plan adds the server, and this assertion
        gains a `security_controller_main` term then. Until it does, the two
        sides that exist are compared: a Service whose target port no container
        declares resolves to nothing, and the caller sees a connection refused
        with nothing in the manifest naming the cause.
        """
        service = self._resource(kind="Service", name=SECURITY_CONTROLLER_SERVICE_NAME)
        self.assertEqual(service["spec"]["ports"][0]["port"], SECURITY_CONTROLLER_API_PORT)
        container_ports = {
            port["name"]: port["containerPort"] for port in self._container()["ports"]
        }
        self.assertEqual(
            container_ports[SECURITY_CONTROLLER_API_PORT_NAME],
            service["spec"]["ports"][0]["targetPort"],
        )
        # The health port stays off the Service, and the binary still binds it
        # from the flag this file already pins.
        self.assertNotIn(
            container_ports["health"],
            [port["port"] for port in service["spec"]["ports"]],
        )
        self.assertIn(
            f"--health-bind=tcp://0.0.0.0:{container_ports['health']}",
            self._container()["args"],
        )
        self.assertFalse(
            [arg for arg in self._container()["args"] if "50076" in arg],
            msg="PR 11 adds the flag that makes the process listen on the API port",
        )

    def test_theTrustMountIsTheDirectoryAndFilesTheBinaryReads(self) -> None:
        """The ConfigMap's mount path and keys are the binary's own constants.

        A ConfigMap volume projects each key as a file of that name, so a key
        the binary does not look for is trust material the process never sees --
        and the pod comes up, answers health, and then refuses every call to the
        workload API with nothing in the manifest naming the cause.
        """
        self.assertEqual(
            SECURITY_CONTROLLER_TRUST_MOUNT_PATH,
            security_controller_main.DEFAULT_TRUST_DIR,
        )
        self.assertEqual(
            SECURITY_CONTROLLER_SIM_ANCHORS_KEY, trust.SIM_ANCHORS_FILE_NAME
        )
        # And the rendered pod actually mounts it there and says so on argv.
        podSpec = self._podSpec()
        container = self._container()
        volume = next(
            item
            for item in podSpec["volumes"]
            if item["name"] == SECURITY_CONTROLLER_TRUST_VOLUME_NAME
        )
        self.assertEqual(
            volume["configMap"]["name"], SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME
        )
        mount = next(
            item
            for item in container["volumeMounts"]
            if item["name"] == SECURITY_CONTROLLER_TRUST_VOLUME_NAME
        )
        self.assertEqual(
            mount["mountPath"], security_controller_main.DEFAULT_TRUST_DIR
        )
        self.assertTrue(mount["readOnly"])
        self.assertIn(
            f"--trust-dir={security_controller_main.DEFAULT_TRUST_DIR}",
            container["args"],
        )
        # The ConfigMap the volume names is one this component renders, with
        # exactly the one key and no others, in both modes: the capability
        # verification keys are discovered from the CTS, never provisioned.
        for authority in (
            SERVICE_IDENTITY_AUTHORITY_LUMESOF,
            SERVICE_IDENTITY_AUTHORITY_FAKE,
        ):
            with self.subTest(authority=authority):
                configMap = self._resource(
                    kind="ConfigMap",
                    name=SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME,
                    authority=authority,
                )
                self.assertEqual(set(configMap["data"]), {trust.SIM_ANCHORS_FILE_NAME})

    def test_eachModeRendersExactlyOneCapabilityKeySource(self) -> None:
        """`--cts-base-url` in `lumesof` mode, the fixed token in `fake` mode.

        Design §8.6 and §8.7: the binary refuses both flags together and
        neither, so a render that got either half wrong is a pod that exits at
        startup. Asserted over both rendered modes, and on the parsed argv.
        """
        lumesofArgs = self._container(authority=SERVICE_IDENTITY_AUTHORITY_LUMESOF)[
            "args"
        ]
        fakeArgs = self._container(authority=SERVICE_IDENTITY_AUTHORITY_FAKE)["args"]

        self.assertIn(f"--cts-base-url={_CTS_BASE_URL}", lumesofArgs)
        self.assertFalse([arg for arg in fakeArgs if arg.startswith("--cts-base-url")])
        self.assertTrue(
            [arg for arg in fakeArgs if arg.startswith("--fake-capability-token-path=")]
        )
        self.assertFalse(
            [
                arg
                for arg in lumesofArgs
                if arg.startswith("--fake-capability-token-path")
            ]
        )
        # Never both, in either mode, read back through the binary's parser.
        for authority, renderedArgs in (
            (SERVICE_IDENTITY_AUTHORITY_LUMESOF, lumesofArgs),
            (SERVICE_IDENTITY_AUTHORITY_FAKE, fakeArgs),
        ):
            with self.subTest(authority=authority):
                parsed = security_controller_main.parseArgs(
                    [*renderedArgs, _DATABASE_FLAG],
                    environ=_TOKEN_ENVIRONMENT,
                )
                sources = [
                    bool(str(parsed.cts_base_url).strip()),
                    bool(str(parsed.fake_capability_token_path).strip()),
                ]
                self.assertEqual(sources.count(True), 1)
        self.assertEqual(
            security_controller_main.parseArgs(
                [*lumesofArgs, _DATABASE_FLAG],
                environ=_TOKEN_ENVIRONMENT,
            ).cts_base_url,
            _CTS_BASE_URL,
        )

    def test_theRenderedArgvPassesTheBinarysCapabilityKeySourceRule(self) -> None:
        """Each mode's rendered argv passes `_checkCapabilityKeySource` as-is.

        The rule is the binary's own, run on argv parsed by the binary's own
        parser, with real trust material on disk -- not a restatement of it.
        The two mounted paths on argv (`--trust-dir` and the fixed-token path)
        are moved into a temporary directory holding the same file names, so
        the binary's own readers load them; everything else is the render.
        Dropping the one capability key source from either mode is refused,
        which is what proves the rule is exercised rather than bypassed.
        """
        with tempfile.TemporaryDirectory() as workDir:
            trustDir = os.path.join(workDir, "trust")
            os.makedirs(trustDir)
            anchorPem = (
                ed25519.Ed25519PrivateKey.generate()
                .public_key()
                .public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo)
                .decode("ascii")
            )
            with open(
                os.path.join(trustDir, trust.SIM_ANCHORS_FILE_NAME),
                "w",
                encoding="ascii",
            ) as handle:
                handle.write(anchorPem)
            tokenPath = os.path.join(
                workDir, security_controller_main.FAKE_CAPABILITY_TOKEN_FILE_NAME
            )
            with open(tokenPath, "w", encoding="ascii") as handle:
                handle.write("fixed-cluster-token\n")

            def check(argv: list[str]) -> str | None:
                parsed = security_controller_main.parseArgs([*argv, _DATABASE_FLAG], environ=_TOKEN_ENVIRONMENT)
                self.assertEqual(
                    parsed.trust_dir, security_controller_main.DEFAULT_TRUST_DIR
                )
                relocated = argparse.Namespace(
                    **{
                        **vars(parsed),
                        "trust_dir": trustDir,
                        "fake_capability_token_path": (
                            tokenPath
                            if str(parsed.fake_capability_token_path).strip()
                            else ""
                        ),
                    }
                )
                trustMaterial = security_controller_main._loadTrustMaterial(
                    relocated
                )
                self.assertIsNotNone(trustMaterial)
                return security_controller_main._checkCapabilityKeySource(
                    relocated,
                    trust_material=trustMaterial,
                    fixed_capability_token=(
                        security_controller_main._readFixedCapabilityToken(relocated)
                    ),
                )

            lumesofArgs = self._container(
                authority=SERVICE_IDENTITY_AUTHORITY_LUMESOF
            )["args"]
            fakeArgs = self._container(authority=SERVICE_IDENTITY_AUTHORITY_FAKE)[
                "args"
            ]

            self.assertEqual(check(lumesofArgs), _CTS_BASE_URL)
            self.assertIsNone(check(fakeArgs))

            with self.assertRaisesRegex(ValueError, "one of --cts-base-url"):
                check(
                    [arg for arg in lumesofArgs if not arg.startswith("--cts-base-url")]
                )
            with self.assertRaisesRegex(ValueError, "one of --cts-base-url"):
                check(
                    [
                        arg
                        for arg in fakeArgs
                        if not arg.startswith("--fake-capability-token-path")
                    ]
                )

    def test_theIdentityNamespaceShapeIsTheOneTheSecurityControllerDraws(self) -> None:
        """The shape both sides agree on, and the budget this cluster fits in.

        Nothing in the manifest builder renders an identity namespace any more,
        and the name is no longer derivable from anything: the Security
        Controller draws 20 random base32 characters at admission and the row is
        the mapping. So there is no name for the two sides to agree on -- what
        they still share is the *shape*, which the cluster tests write literals
        in, and the length budget, which the deploy path enforces before it runs
        a kubectl command.

        The function is imported rather than restated for the same reason it
        always was: a cluster test asserting against a shape the Security
        Controller does not produce would keep passing against namespaces that
        never exist.
        """
        controlNamespace = "lumeflow-local"

        drawn = admission.newIdentityNamespaceName(controlNamespace)

        self.assertRegex(drawn, rf"^{controlNamespace}-id-[a-z2-7]{{20}}$")
        self.assertLessEqual(
            len(drawn), namespacePosture.MAX_NAMESPACE_NAME_LENGTH
        )
        # Two draws differ: this cluster's namespaces are not a function of
        # anything the cluster tests hold.
        self.assertNotEqual(
            drawn, admission.newIdentityNamespaceName(controlNamespace)
        )
        # And this cluster's own control namespace leaves room for one.
        self.assertLessEqual(
            len(controlNamespace), namespacePosture.MAX_CONTROL_NAMESPACE_LENGTH
        )

    def test_theRenderedArgvIsArgvTheBinaryAcceptsIncludingThePullSecret(
        self,
    ) -> None:
        """Every rendered flag parses, and the pull Secret name arrives intact.

        The manifest and the parser are in two packages that cannot import each
        other, so a flag renamed on one side is a container that exits on
        `unrecognized arguments` at startup -- and the deploy reports the
        rollout timing out rather than naming the flag. Parsed with the real
        parser, not compared against a literal.
        """
        container = self._container(extraConfig={"oci_registry.type": "gcr"})
        renderedArgs = container["args"]
        # The environment is the container's own rendered `env`, not a copy
        # of what this test configured: what the pod starts with.
        renderedEnvironment = {
            entry["name"]: entry["value"] for entry in container["env"] if "value" in entry
        }
        parsed = security_controller_main.parseArgs(
            [*renderedArgs, "--security-database-url=postgresql+asyncpg://x/y"],
            environ=renderedEnvironment,
        )
        self.assertEqual(
            parsed.image_pull_secret_name, OPERATOR_IMAGE_PULL_SECRET_NAME
        )
        # The token environment arrives through the binary's own reader, read
        # from the container environment the component rendered.
        self.assertEqual(parsed.token_env, _TOKEN_ENV)
        # And a public-registry cluster renders the same flag: Cluster Manager
        # attaches registries at run time to any cluster (design §8.2), so the
        # binary is told the pull Secret's name wherever it runs.
        publicArgs = self._container(extraConfig={"oci_registry.type": "none"})["args"]
        self.assertIn(
            f"--image-pull-secret-name={OPERATOR_IMAGE_PULL_SECRET_NAME}", publicArgs
        )
        self.assertEqual(
            security_controller_main.parseArgs(
                [*publicArgs, "--security-database-url=postgresql+asyncpg://x/y"],
                environ=_TOKEN_ENVIRONMENT,
            ).image_pull_secret_name,
            OPERATOR_IMAGE_PULL_SECRET_NAME,
        )

    def test_theRenderedRegistryFlagsParseWithTheBinarysParser(self) -> None:
        """`--lore-registry-host` and `--cluster-manager-api-base-url` reach the real parser.

        In `lumesof` mode Cluster Manager supplies both config keys (design
        §8.3, §8.7); in `fake` mode only the LORe host is set. Parsed with the
        binary's own `parseArgs`, so a flag renamed on either side is an
        `unrecognized arguments` here rather than a container that exits at
        startup. No `--scp-api-base-url` is rendered in either mode; the binary
        still accepts and ignores it only for an older Cluster Manager.
        """
        lumesofArgs = self._container(
            extraConfig={
                "oci_registry.lore_host": "Lore.Example.Test:5000",
                "cluster_manager_api.base_url": "https://cmgr.api.example.dev/",
            }
        )["args"]
        self.assertFalse(
            [arg for arg in lumesofArgs if arg.startswith("--scp-api-base-url")]
        )
        parsed = security_controller_main.parseArgs(
            [*lumesofArgs, "--security-database-url=postgresql+asyncpg://x/y"],
            environ=_TOKEN_ENVIRONMENT,
        )
        # Normalized by the binary: lower-cased host, trailing slash stripped.
        self.assertEqual(parsed.lore_registry_host, "lore.example.test:5000")
        self.assertEqual(
            parsed.cluster_manager_api_base_url, "https://cmgr.api.example.dev"
        )
        self.assertEqual(parsed.scp_api_base_url, "")

        fakeArgs = self._container(
            extraConfig={"oci_registry.lore_host": "lore.example.test"},
            authority=SERVICE_IDENTITY_AUTHORITY_FAKE,
        )["args"]
        self.assertFalse(
            [arg for arg in fakeArgs if arg.startswith("--scp-api-base-url")]
        )
        parsedFake = security_controller_main.parseArgs(
            [*fakeArgs, "--security-database-url=postgresql+asyncpg://x/y"],
            environ=_TOKEN_ENVIRONMENT,
        )
        self.assertEqual(parsedFake.lore_registry_host, "lore.example.test")

    def test_theDeploySideRegistryChecksAreTheBinarysOwn(self) -> None:
        """The render refuses exactly what the binary would refuse at startup.

        `cluster/oci_registry.py` keeps textual copies of the binary's host and
        https base URL rules, because the binary must not import cluster code.
        The host rule guards the render of `--lore-registry-host`; the https
        base URL rule guards Cluster Manager's startup (`--cm-api-base-url`),
        and the render passes that value through as
        `--cluster-manager-api-base-url`. A copy that drifted would let a
        deploy render, or Cluster Manager start with, a value the Pod then
        exits on, so the two sources, and the host pattern, must stay
        identical.
        """
        for name in ("_isRegistryHostPort", "normalizeHttpsBaseUrl"):
            with self.subTest(name=name):
                self.assertEqual(
                    inspect.getsource(getattr(oci_registry, name)),
                    inspect.getsource(getattr(security_controller_main, name)),
                )
        self.assertEqual(
            oci_registry._REGISTRY_HOST_PATTERN,
            security_controller_main._REGISTRY_HOST_PATTERN,
        )

    def test_theDefaultControlNamespaceIsTheOneTheBinaryFallsBackTo(self) -> None:
        """`namespace_posture`'s comment says the binary falls back to this.

        It does -- `security_controller_main` defaults `--control-namespace` to
        the same string -- but the two were separate literals that merely
        agreed, which is exactly the shape of a comment that stops being true
        without anything failing. The binary's fallback is what a pod uses when
        the downward API did not publish `POD_NAMESPACE`; if it drifted from
        the name the SDK client library builds its default exchange target
        from, an operator would dial a Service in a namespace the controller is
        not in.
        """
        self.assertEqual(
            namespacePosture.DEFAULT_CONTROL_NAMESPACE,
            security_controller_main.DEFAULT_CONTROL_NAMESPACE,
        )
        # And it really is the parser's default, not just a module constant.
        self.assertEqual(
            security_controller_main.parseArgs(
                [
                    "--cluster-id=11111111-1111-1111-1111-111111111111",
                    "--sim-api-base-url=https://sim.example.dev",
                    "--security-database-url=postgresql+asyncpg://x/y",
                ],
                environ=_TOKEN_ENVIRONMENT,
            ).control_namespace,
            namespacePosture.DEFAULT_CONTROL_NAMESPACE,
        )

    def test_everyDefaultNamespaceIsTheSdksControlNamespace(self) -> None:
        """A cluster deployed without `--namespace` is one the SDK can reach.

        The SDK's default Security Controller target is built from
        `credentials.DEFAULT_CONTROL_NAMESPACE`, and has no override. The
        defect this pins: the SDK named `lumeflow` while the gke and local
        providers defaulted to `lumeflow-demo` and `lumeflow-local`, so every
        workload-connection credential failed on name resolution. Each default
        is read as its code path resolves it for a request that names no
        namespace, not as a restated literal.
        """
        expected = namespacePosture.DEFAULT_CONTROL_NAMESPACE
        self.assertEqual(credentials.DEFAULT_CONTROL_NAMESPACE, expected)

        class _GkeAtKubectlSeam(GkeProvisioner):
            # kubectl is the external process; it answers the node address reads.
            def _captureCommand(self, *, command, **_kwargs) -> str:
                _ = command
                return "34.10.20.30"

        gkeRequest = ProvisionRequest(
            provider_id="gke",
            cluster_name="test-cluster",
            gcloud_access_token="token-123",
            config={"project_id": "test-project", "region": "us-central1"},
        )
        localRequest = ProvisionRequest(
            provider_id="local", kube_context="minikube", public_host="192.168.49.2"
        )
        originService = components.buildClusterApiOriginServiceManifests(provider=GkeProvider())
        resolved = {
            "gke provisioner": _GkeAtKubectlSeam()
            .resolveRuntimeContext(request=gkeRequest, resolved_region="us-central1")
            .namespace,
            "local provisioner": LocalProvisioner()
            .resolveRuntimeContext(request=localRequest)
            .namespace,
            "kubeconfig provisioner": KubeconfigProvisioner()._namespace(
                request=ProvisionRequest(provider_id="kubeconfig")
            ),
            "components._DEFAULT_NAMESPACE": components._DEFAULT_NAMESPACE,
            "NamespaceComponent": components.NamespaceComponent().namespace_name,
            "cluster-api-origin Service": originService[0]["metadata"]["namespace"],
            "materialize DEFAULT_NAMESPACE": materialize_cluster_manifests.DEFAULT_NAMESPACE,
            "MaterializeClusterManifestsRequest": MaterializeClusterManifestsRequest(
                profile="local", output_dir="/tmp/unused"
            ).namespace,
            "lumectl profile": loadProfiles()["local"].namespace,
        }
        self.assertEqual(resolved, {name: expected for name in resolved})

    def test_theSourceSecretReadIsGrantedWhereTheBinaryReadsIt(self) -> None:
        """The Role's namespace and Secret name are the ones the binary uses.

        The binary reads the source Secret from the namespace it is deployed
        into, by the name `--image-pull-secret-name` gives it. The grant for
        that read is a namespaced Role, so it is correct only if both agree --
        and a Role in the wrong namespace, or for the wrong name, is a 403 on
        every copy that surfaces as operator Pods in ImagePullBackOff, never as
        a deploy failure.

        Both sides are read off the render rather than restated: the flag from
        the container's argv, the namespace from the Deployment's own.
        """
        renderedArgs = self._container(extraConfig={"oci_registry.type": "gcr"})["args"]
        parsed = security_controller_main.parseArgs(
            [*renderedArgs, "--security-database-url=postgresql+asyncpg://x/y"],
            environ=_TOKEN_ENVIRONMENT,
        )
        role = self._resource(
            kind="Role",
            name=SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
            extraConfig={"oci_registry.type": "gcr"},
        )
        deployment = self._resource(
            kind="Deployment",
            name="security-controller",
            extraConfig={"oci_registry.type": "gcr"},
        )
        # Compared against the *parsed* flag, not a literal. The binary reads
        # the Secret from `--control-namespace`, and that flag used to be
        # rendered nowhere at all -- so the binary fell back to its
        # `POD_NAMESPACE`-or-"lumeflow" default while the Role granting the
        # read named the namespace the deploy applies into. Every copy was a
        # 403 and every admission ended with objects that never went ready,
        # with nothing in the render to show it. A literal here would have
        # asserted the Role and said nothing about the binary.
        self.assertEqual(role["metadata"]["namespace"], parsed.control_namespace)
        self.assertEqual(
            [rule["resourceNames"] for rule in role["rules"]],
            [[parsed.image_pull_secret_name], [IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME]],
        )
        self.assertEqual(
            [rule["resources"] for rule in role["rules"]],
            [["secrets"], ["configmaps"]],
        )
        self.assertEqual(
            [rule["verbs"] for rule in role["rules"]], [["get"], ["get"]]
        )
        # The literal is the contract across the package boundary: the binary
        # reads the ConfigMap by this name (plan PR 3), and Cluster Manager's
        # `image_pull_configmap.CONFIGMAP_NAME` writes it, neither importable
        # from here.
        self.assertEqual(IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME, "image-pull-connections")
        # The Secret the copy is written *from* and the namespaces it is
        # written *into* are both named from the same flag: the identity
        # namespaces the binary creates are `<control-namespace>-id-<hash>`.
        # Asserting the prefix pins the render and the binary to one namespace
        # rather than to two that happen to match.
        self.assertTrue(
            admission.newIdentityNamespaceName(
                parsed.control_namespace
            ).startswith(
                f"{parsed.control_namespace}-id-"
            )
        )
        self.assertEqual(parsed.control_namespace, "lumeflow-local")
        # The Deployment is the object whose Pod holds the ServiceAccount the
        # binding names, and it carries no namespace of its own -- the deploy
        # supplies one -- so this asserts the component was rendered for the
        # same cluster the Role names.
        self.assertNotIn("namespace", deployment["metadata"])

    def test_theFakeTokenMountIsTheFileTheBinaryReads(self) -> None:
        """The `fake`-mode fixed capability token, mounted where §8.7 says.

        Three names have to agree and they live in two packages that cannot
        import each other: the mount path, the Secret key projected as a file
        name, and the path on argv. A key the binary does not read is a Security
        Controller that comes up, finds no fixed token, and refuses every
        submission on the cluster with nothing in the manifest naming the
        cause -- which is the same failure the trust mount is asserted against
        above, and it is asserted the same way: against the binary's own
        constants and against the *parsed* argv, never a literal.
        """
        self.assertEqual(
            SECURITY_CONTROLLER_FAKE_TOKEN_MOUNT_PATH,
            security_controller_main.DEFAULT_FAKE_CAPABILITY_TOKEN_DIR,
        )
        self.assertEqual(
            SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY,
            security_controller_main.FAKE_CAPABILITY_TOKEN_FILE_NAME,
        )

        podSpec = self._podSpec(authority=SERVICE_IDENTITY_AUTHORITY_FAKE)
        container = self._container(authority=SERVICE_IDENTITY_AUTHORITY_FAKE)
        volume = next(
            item
            for item in podSpec["volumes"]
            if item["name"] == SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME
        )
        self.assertEqual(
            volume["secret"]["secretName"],
            SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
        )
        mount = next(
            item
            for item in container["volumeMounts"]
            if item["name"] == SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME
        )
        self.assertEqual(
            mount["mountPath"],
            security_controller_main.DEFAULT_FAKE_CAPABILITY_TOKEN_DIR,
        )
        self.assertTrue(mount["readOnly"])

        # The flag parses, and the path it names is the file the mount projects.
        parsed = security_controller_main.parseArgs(
            [*container["args"], "--security-database-url=postgresql+asyncpg://x/y"],
            environ=_TOKEN_ENVIRONMENT,
        )
        self.assertEqual(
            parsed.fake_capability_token_path,
            (
                f"{mount['mountPath']}/"
                f"{security_controller_main.FAKE_CAPABILITY_TOKEN_FILE_NAME}"
            ),
        )

    def test_lumesofModeRendersNeitherTheMountNorTheFlag(self) -> None:
        """The fixed token is `fake` mode only, and the render is where that holds.

        A managed cluster that mounted a fixed token would accept a bearer no
        Capability Token Service ever minted. The parser defaults the flag to
        the empty string, which is the binary's "no fixed token at all", so
        both halves are asserted: nothing on argv and nothing in the pod.
        """
        container = self._container(authority=SERVICE_IDENTITY_AUTHORITY_LUMESOF)
        podSpec = self._podSpec(authority=SERVICE_IDENTITY_AUTHORITY_LUMESOF)

        self.assertFalse(
            [
                argument
                for argument in container["args"]
                if argument.startswith("--fake-capability-token-path")
            ]
        )
        self.assertNotIn(
            SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME,
            [item["name"] for item in podSpec["volumes"]],
        )
        self.assertNotIn(
            SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME,
            [item["name"] for item in container["volumeMounts"]],
        )
        self.assertEqual(
            security_controller_main.parseArgs(
                [
                    *container["args"],
                    "--security-database-url=postgresql+asyncpg://x/y",
                ],
                environ=_TOKEN_ENVIRONMENT,
            ).fake_capability_token_path,
            "",
        )

    def test_theWrappingKeySourceAndMountAreWhatTheBinaryReads(self) -> None:
        """Design section 5.1: each rendered source parses with the binary's
        own parser to the same source, the `dedicated` mount is the directory
        it reads, the mounted Secret is the one the orchestrator creates, and
        its key is the file name the binary opens."""
        self.assertEqual(
            (SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED, SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP),
            (security_controller_main.WRAPPING_KEY_SOURCE_DEDICATED, security_controller_main.WRAPPING_KEY_SOURCE_BOOTSTRAP),
        )
        self.assertEqual(
            deploy_orchestration.SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY,
            security_controller_main.WRAPPING_KEY_FILE_NAME,
        )
        self.assertEqual(
            SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH,
            security_controller_main.DEFAULT_WRAPPING_KEY_SECRET_DIR,
        )
        self.assertEqual(
            SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
            deploy_orchestration.SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
        )
        for source in (SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP, SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED):
            with self.subTest(source=source):
                extraConfig = {SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY: source}
                container = self._container(extraConfig=extraConfig)
                parsed = security_controller_main.parseArgs(
                    [*container["args"], _DATABASE_FLAG], environ=_TOKEN_ENVIRONMENT
                )
                self.assertEqual(parsed.wrapping_key_source, source)
                self.assertEqual(parsed.wrapping_key_secret_dir, SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH)
                volumes = {
                    volume["name"]: volume
                    for volume in self._podSpec(extraConfig=extraConfig)["volumes"]
                }
                mounts = {mount["mountPath"]: mount["name"] for mount in container["volumeMounts"]}
                if source == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED:
                    self.assertEqual(
                        volumes[mounts[parsed.wrapping_key_secret_dir]]["secret"]["secretName"],
                        deploy_orchestration.SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
                    )
                else:
                    self.assertNotIn(parsed.wrapping_key_secret_dir, mounts)

    def _resource(
        self,
        *,
        kind: str,
        name: str,
        extraConfig: dict | None = None,
        authority: str = SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    ) -> dict:
        for resource in self._resources(
            extraConfig=extraConfig, authority=authority
        ):
            if resource.get("kind") == kind and resource["metadata"]["name"] == name:
                return resource
        raise AssertionError(f"Missing {kind}/{name}.")

    def _resources(
        self,
        *,
        extraConfig: dict | None = None,
        authority: str = SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    ) -> list:
        ctx = BuildContext(
            provider=LocalProvider(),
            cluster_id="11111111-1111-1111-1111-111111111111",
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG,
                "sim_api.base_url": "https://sim.example.dev",
                TOKEN_ENV_CONFIG_KEY: _TOKEN_ENV,
                # What materialization resolves for each mode: the frontend URL
                # in `lumesof` mode, empty in `fake` mode.
                "cts_api.base_url": (
                    _CTS_BASE_URL
                    if authority == SERVICE_IDENTITY_AUTHORITY_LUMESOF
                    else ""
                ),
                **(extraConfig or {}),
            },
        )
        return SecurityControllerComponent(
            service_identity_authority=authority
        ).buildResources(ctx)

    def _podSpec(
        self,
        *,
        extraConfig: dict | None = None,
        authority: str = SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    ) -> dict:
        deployment = self._resource(
            kind="Deployment",
            name="security-controller",
            extraConfig=extraConfig,
            authority=authority,
        )
        return deployment["spec"]["template"]["spec"]

    def _container(
        self,
        *,
        extraConfig: dict | None = None,
        authority: str = SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    ) -> dict:
        return self._podSpec(extraConfig=extraConfig, authority=authority)[
            "containers"
        ][0]


if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.INFO)
    unittest.main()
