"""Release mode (RELEASE_DESIGN.md §4, §5, §6).

Three layers, each against the real code: the flag matrix that picks tag or
release mode, the materializer's render of a release-mode request, and one
release-mode deploy through the real orchestrator and materializer. Only the
digest lookup (outbound HTTPS) and plan application (the cluster) are faked.
"""

from __future__ import annotations

import base64
import contextlib
import dataclasses
import hashlib
import io
import json
import logging
import os
import tempfile
import unittest
import urllib.error
import urllib.request

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from lumecode.iam.common.testing.token_env_fixture import testTokenEnv
from lumecode.actgraph.cluster.cluster_command_library import (
    ImageSelection,
    buildDeployRequest,
    resolveImageSelection,
)
from lumecode.actgraph.cluster.deploy_orchestration import CommandRunner, DeployOrchestrator
from lumecode.actgraph.cluster.image_pinning import (
    ImageLookup,
    LookupOutcome,
    resolveImageDigest,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    buildCluster,
    materializeClusterManifests,
    renderedImageKeys,
    validateImageOverrides,
)
from lumecode.actgraph.cluster.models import (
    ApplyDeploymentPlanRequest,
    MaterializeClusterManifestsRequest,
    MaterializedCluster,
    SecurityControllerTrust,
)
from lumecode.actgraph.cluster.oci_registry import (
    DEFAULT_LUMEFLOW_CLUSTER_DEV_OCI_REGISTRY,
    DEFAULT_LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY,
)
from lumecode.actgraph.cluster.release_images import (
    RELEASE_IMAGES,
    mirroredImageByKey,
    releaseImageByKey,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.cluster.cluster_shape import canonicalDocument, loadBuiltinShape, loadShapeDocument
from lumecode.actgraph.cluster.components import (
    CNPG_OPERATOR_DEPLOYMENT_NAME,
    CNPG_OPERATOR_IMAGE_DIGEST_REF,
    requireCnpgImageName,
)

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")


logging.basicConfig(level=logging.INFO)

_SDK = DEFAULT_LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY
_ZERO_DIGEST = "sha256:" + "0" * 64
_PINNED_REF = f"r@{_ZERO_DIGEST}"
_MODE_REFUSAL = "--release and --no-pin need release mode"
_DEFAULT_IDENTITY = (
    "service:lumeflow-default@"
    "11111111-1111-1111-1111-111111111111-workloads.lumesof.dev"
)


def _digestFor(key: str) -> str:
    """A distinct, well-formed digest per image key."""
    return "sha256:" + hashlib.sha256(key.encode("utf-8")).hexdigest()


def _imagePathFor(key: str) -> str:
    try:
        return releaseImageByKey(key).image_path
    except KeyError:
        return mirroredImageByKey(key).sdk_repository


def _select(provider: str, **flags) -> ImageSelection:
    arguments = {
        "provider_id": provider,
        "build": False,
        "image_tag": "",
        "release": "",
        "image": [],
        "no_pin": False,
        "executor_sidecar_image": "",
        "warn": lambda message: None,
    }
    arguments.update(flags)
    return resolveImageSelection(**arguments)


class ImageSelectionMatrixTest(unittest.TestCase):
    """Every provider against every flag combination the contract names."""

    # (label, flags, expected for local/kubeconfig, expected for gke). An
    # expected value is an ImageSelection or the refusal message prefix.
    _CASES = (
        ("none", {}, ImageSelection("release", "stable", (), True), ImageSelection("tag", "", (), True)),
        ("--build", {"build": True}, ImageSelection("tag", "", (), True), ImageSelection("tag", "", (), True)),
        ("--image-tag=x", {"image_tag": "x"}, ImageSelection("tag", "", (), True), ImageSelection("tag", "", (), True)),
        ("--release=1.1.0", {"release": "1.1.0"}, ImageSelection("release", "1.1.0", (), True), _MODE_REFUSAL),
        ("--no-pin", {"no_pin": True}, ImageSelection("release", "stable", (), False), _MODE_REFUSAL),
        (
            "--image",
            {"image": [f"flow_server={_PINNED_REF}"]},
            ImageSelection("release", "stable", (("flow_server", _PINNED_REF),), True),
            ImageSelection("tag", "", (("flow_server", _PINNED_REF),), True),
        ),
        (
            "--build --image",
            {"build": True, "image": [f"flow_server={_PINNED_REF}"]},
            ImageSelection("tag", "", (("flow_server", _PINNED_REF),), True),
            ImageSelection("tag", "", (("flow_server", _PINNED_REF),), True),
        ),
        ("--release --build", {"release": "1.1.0", "build": True}, _MODE_REFUSAL, _MODE_REFUSAL),
        ("--no-pin --image-tag", {"no_pin": True, "image_tag": "x"}, _MODE_REFUSAL, _MODE_REFUSAL),
    )

    def test_everyProviderAndFlagCombination(self) -> None:
        checked = 0
        for label, flags, expectedReleaseCapable, expectedGke in self._CASES:
            for provider, expected in (
                ("local", expectedReleaseCapable),
                ("kubeconfig", expectedReleaseCapable),
                ("gke", expectedGke),
            ):
                with self.subTest(provider=provider, flags=label):
                    if isinstance(expected, str):
                        with self.assertRaises(ValueError) as raised:
                            _select(provider, **flags)
                        self.assertTrue(
                            str(raised.exception).startswith(expected), str(raised.exception)
                        )
                    else:
                        self.assertEqual(expected, _select(provider, **flags))
                checked += 1
        self.assertEqual(27, checked)

    def test_anUnknownKeyIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "^--image: unknown or non-overridable key nope; allowed: flow_server, "):
            _select("local", image=["nope=r:1"])

    def test_aNonOverridableKeyIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "^--image: unknown or non-overridable key lumesof_base;"):
            _select("local", image=["lumesof_base=r:1"])

    def test_aDuplicateKeyIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "flow_server given more than once"):
            _select("local", image=["flow_server=a:1", "flow_server=b:2"])

    def test_badSyntaxIsRefused(self) -> None:
        for entry in ("flow_server", "=r:1", "flow_server="):
            with self.subTest(entry=entry):
                with self.assertRaisesRegex(ValueError, "^--image expects KEY=REF, got "):
                    _select("local", image=[entry])

    def test_aTagRefWarnsAndADigestRefDoesNot(self) -> None:
        warnings: list[str] = []
        _select(
            "local",
            image=["flow_server=registry.example/flow:dev", f"flow_db={_PINNED_REF}"],
            warn=warnings.append,
        )
        self.assertEqual(1, len(warnings))
        self.assertIn("flow_server=registry.example/flow:dev", warnings[0])

    def test_theExecutorSidecarImageFoldsIntoTheSidecarOverrideInBothModes(self) -> None:
        for flags, mode in (({}, "release"), ({"build": True}, "tag")):
            with self.subTest(mode=mode):
                selection = _select("local", executor_sidecar_image=_PINNED_REF, **flags)
                self.assertEqual(mode, selection.image_source)
                self.assertEqual((("braft_opnet_sidecar", _PINNED_REF),), selection.image_overrides)

    def test_theAliasAndAnExplicitSidecarOverrideWithDifferentRefsAreRefused(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            "^--executor-sidecar-image and --image braft_opnet_sidecar= name different refs$",
        ):
            _select(
                "local",
                image=[f"braft_opnet_sidecar={_PINNED_REF}"],
                executor_sidecar_image="other@sha256:" + "1" * 64,
            )

    def test_theAliasAndAnExplicitSidecarOverrideWithTheSameRefAreAccepted(self) -> None:
        selection = _select(
            "local",
            image=[f"braft_opnet_sidecar={_PINNED_REF}"],
            executor_sidecar_image=_PINNED_REF,
        )
        self.assertEqual((("braft_opnet_sidecar", _PINNED_REF),), selection.image_overrides)


def _releaseRequest(**overrides) -> MaterializeClusterManifestsRequest:
    base = {
        "profile": "local",
        "output_dir": "",
        "image_tag": "1.1.0",
        "image_source": "release",
        "release_tag": "1.1.0",
        "cluster_default_workload_identity": _DEFAULT_IDENTITY,
        "shape": _TEST_SHAPE,
    }
    base.update(overrides)
    return MaterializeClusterManifestsRequest(**base)


def _renderedImages(request: MaterializeClusterManifestsRequest) -> dict[str, object]:
    """Every container image in the render, plus the config each image key set."""
    with tempfile.TemporaryDirectory() as output_dir:
        materialized = materializeClusterManifests(
            request=dataclasses.replace(request, output_dir=output_dir)
        )
    images: set[str] = set()

    def _walk(node: object) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "image" and isinstance(value, str):
                    images.add(value)
                else:
                    _walk(value)
        elif isinstance(node, list):
            for item in node:
                _walk(item)

    for resource in materialized.resources:
        _walk(resource)
    config = buildCluster(request=request).config
    return {"container_images": images, "config": config}


class ReleaseModeRenderTest(unittest.TestCase):
    def test_everyImageRendersAsAnSdkDigestRefWhenPinned(self) -> None:
        digests = tuple((key, _digestFor(key)) for key in renderedImageKeys())
        rendered = _renderedImages(_releaseRequest(pinned_digests=digests))
        config = rendered["config"]

        for key, digest in digests:
            try:
                config_key = releaseImageByKey(key).config_key
            except KeyError:
                config_key = mirroredImageByKey(key).config_key
            with self.subTest(key=key):
                self.assertEqual(f"{_SDK}/{_imagePathFor(key)}@{digest}", config[config_key])
        self.assertEqual(
            f"{_SDK}/{_imagePathFor('braft_opnet_sidecar')}@{_digestFor('braft_opnet_sidecar')}",
            config[kubernetes_identity.SIDECAR_IMAGE_CONFIG_KEY],
        )
        self.assertEqual("release", config["images.source"])
        self.assertEqual("1.1.0", config["images.release_tag"])
        images = rendered["container_images"]
        # The sidecar is not in a manifest: the executor reads it from the config.
        self.assertEqual(
            images | {config[kubernetes_identity.SIDECAR_IMAGE_CONFIG_KEY]},
            {f"{_SDK}/{_imagePathFor(key)}@{digest}" for key, digest in digests},
        )
        for image in images:
            with self.subTest(image=image):
                self.assertTrue(image.startswith(f"{_SDK}/"), image)
                repository, at, digest = image.partition("@")
                self.assertEqual("@", at, image)
                self.assertTrue(digest.startswith("sha256:"), image)
                self.assertNotIn(":", repository, image)
                self.assertNotIn("dev-docker-registry", image)

    def test_unpinnedRendersTheReleaseTag(self) -> None:
        rendered = _renderedImages(
            _releaseRequest(image_tag="stable", release_tag="stable", pin_images=False)
        )
        config = rendered["config"]
        for release_image in RELEASE_IMAGES:
            with self.subTest(key=release_image.key):
                self.assertEqual(
                    f"{_SDK}/{release_image.image_path}:stable", config[release_image.config_key]
                )
        self.assertEqual(f"{_SDK}/postgres:stable", config["images.flow_db"])
        # The sidecar is not in a manifest: the executor reads it from the config.
        self.assertEqual(
            rendered["container_images"] | {config[kubernetes_identity.SIDECAR_IMAGE_CONFIG_KEY]},
            {f"{_SDK}/{_imagePathFor(key)}:stable" for key in renderedImageKeys()},
        )
        for image in rendered["container_images"]:
            with self.subTest(image=image):
                self.assertTrue(image.startswith(f"{_SDK}/"), image)
                self.assertTrue(image.endswith(":stable"), image)

    def test_anOverrideIsRenderedVerbatimAndBeatsTheDigest(self) -> None:
        override = "registry.example/team/flow-server@sha256:" + "f" * 64
        digests = tuple((key, _digestFor(key)) for key in renderedImageKeys())
        rendered = _renderedImages(
            _releaseRequest(
                pinned_digests=digests,
                image_overrides=(("flow_server", override),),
            )
        )
        self.assertEqual(override, rendered["config"]["images.flow_server"])
        self.assertIn(override, rendered["container_images"])

    def test_aSidecarOverrideReachesTheOperatorSidecarKey(self) -> None:
        override = "registry.example/team/sidecar@sha256:" + "e" * 64
        for request in (
            _releaseRequest(image_overrides=(("braft_opnet_sidecar", override),)),
            # Tag mode too: this is how --executor-sidecar-image keeps working.
            MaterializeClusterManifestsRequest(
                shape=_TEST_SHAPE,
                profile="local",
                output_dir="",
                image_tag="9.9.9",
                image_overrides=(("braft_opnet_sidecar", override),),
                cluster_default_workload_identity=_DEFAULT_IDENTITY,
            ),
        ):
            with self.subTest(mode=request.image_source):
                config = buildCluster(request=request).config
                self.assertEqual(override, config["images.braft_opnet_sidecar"])
                self.assertEqual(override, config[kubernetes_identity.SIDECAR_IMAGE_CONFIG_KEY])

    def test_tagModeKeepsTheSourceRefForFlowDb(self) -> None:
        request = MaterializeClusterManifestsRequest(
            shape=_TEST_SHAPE,
            profile="local",
            output_dir="",
            image_tag="9.9.9",
            cluster_default_workload_identity=_DEFAULT_IDENTITY,
        )
        config = buildCluster(request=request).config
        self.assertEqual("postgres:16", config["images.flow_db"])
        self.assertEqual("tag", config["images.source"])
        self.assertEqual("", config["images.release_tag"])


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


class BuiltInImageBindingTest(unittest.TestCase):
    """A built-in shape binds every image exactly as the pre-binding renderer
    selected it (CLUSTER_SHAPE_SCHEMA_DESIGN.md section 12): each `images.*`
    value is spelled out here from the release table, not read back from the
    code under test."""

    _OVERRIDE = "registry.example/team/flow-server@sha256:" + "f" * 64
    # `FlowDbComponent`'s HA PostgreSQL default: the tag and the multi-arch
    # index digest `ghcr.io/cloudnative-pg/postgresql:16.14` resolved to when recorded.
    _FLOW_DB_HA = (
        "ghcr.io/cloudnative-pg/postgresql:16.14"
        "@sha256:93d0456be6e8e7a5d2d4e54953967f8b2d7f410c5ab7ca1739f42383436df035"
    )
    # As Cluster Manager records it: a tag followed by a digest.
    _OVERRIDE_FLOW_DB_HA = f"registry.example/cm/postgresql:16.14@sha256:{'c' * 64}"
    _OVERRIDE_CNPG_OPERATOR = f"registry.example/cm/cloudnative-pg@sha256:{'d' * 64}"

    def _checkpointRender(self, deployed: tuple[tuple[str, str], ...]) -> MaterializeClusterManifestsRequest:
        """Cluster Manager's wave render of `standard` on GKE: tag mode, no tag
        at all, every checkpointed entry an override (`kubectl_deployer`)."""
        return MaterializeClusterManifestsRequest(
            shape=loadBuiltinShape("standard"),
            profile="gke",
            output_dir="",
            image_tag="",
            image_source="tag",
            image_overrides=deployed,
            cluster_default_workload_identity=_DEFAULT_IDENTITY,
        )

    def test_standardOnGkeInReleaseModeRendersTodaysImages(self) -> None:
        digests = tuple((key, _digestFor(key)) for key in renderedImageKeys())
        request = _releaseRequest(
            profile="gke",
            shape=loadBuiltinShape("standard"),
            pinned_digests=digests,
            image_overrides=(("flow_server", self._OVERRIDE),),
        )
        rendered = _renderedImages(request)
        config = rendered["config"]

        def _pinned(key: str, image_path: str) -> str:
            return f"{_SDK}/{image_path}@{_digestFor(key)}"

        expected = {
            "images.flow_server": self._OVERRIDE,
            "images.executor_control": _pinned(
                "executor_control", "lumecode-lumeflow-runtime-v1-executor-executor_control_oci_image"
            ),
            "images.opnet_server": _pinned(
                "opnet_server", "lumecode-lumeflow-runtime-v1-opnet-opnet_server_substrate_oci_image"
            ),
            "images.opnet_substrate": _pinned(
                "opnet_substrate", "lumecode-lumeflow-runtime-v1-opnet-braft_opnet-braft_substrate_main_oci_image"
            ),
            "images.braft_opnet_sidecar": _pinned(
                "braft_opnet_sidecar",
                "lumecode-lumeflow-runtime-v1-opnet-braft_opnet-sidecar-braft_opnet_sidecar_oci_image",
            ),
            "images.config_query_server": _pinned(
                "config_query_server",
                "lumecode-lumeflow-runtime-v1-config_query_server-config_query_server_oci_image",
            ),
            "images.flow_db": _pinned("flow_db", "postgres"),
            "images.flow_db_migration_runner": _pinned(
                "flow_db_migration_runner", "lumecode-crdb-schemas-flow-flow_migration_runner_oci_image"
            ),
            "images.security_db_migration_runner": _pinned(
                "security_db_migration_runner",
                "lumecode-crdb-schemas-security_controller-security_controller_migration_runner_oci_image",
            ),
            "images.security_controller": _pinned(
                "security_controller", "lumecode-lumeflow-security_controller-security_controller_oci_image"
            ),
            "images.cluster_api": _pinned(
                "cluster_api", "lumecode-lumeflow-runtime-v1-cluster_api-cluster_api_oci_image"
            ),
            "images.fake_identity_authority": _pinned(
                "fake_identity_authority",
                "lumecode-iam-service_identity_manager-fake_authority-fake_authority_oci_image",
            ),
            "images.flow_db_ha": self._FLOW_DB_HA,
            "images.cnpg_operator": CNPG_OPERATOR_IMAGE_DIGEST_REF,
        }
        actual = {key: value for key, value in config.items() if key.startswith("images.")}
        # The image-selection settings beside the images, not images themselves.
        for setting in ("images.source", "images.release_tag", "images.registry_base"):
            actual.pop(setting)
        self.assertEqual(expected, actual)
        # The manifests carry them: `standard` is `ha`, so the CloudNativePG
        # operator and the HA PostgreSQL image render too. The sidecar and the
        # fake authority (not rendered in `lumesof` mode) are read from config only.
        self.assertIn(self._FLOW_DB_HA, rendered["container_images"] | _cnpgImageNames(request))
        _assertCnpgImageNamesPassTheOperatorRule(self, _cnpgImageNames(request))
        self.assertIn(CNPG_OPERATOR_IMAGE_DIGEST_REF, rendered["container_images"])
        self.assertIn(self._OVERRIDE, rendered["container_images"])

    def test_clusterManagersCheckpointedOverridesRenderUnchanged(self) -> None:
        # Cluster Manager's wave render: tag mode, every rendered key an
        # override from its checkpoint, the built-in shape's symbols.
        deployed = tuple(
            (key, f"registry.example/cm/{key.replace('_', '-')}@{_digestFor(key)}") for key in renderedImageKeys()
        )
        config = buildCluster(
            request=MaterializeClusterManifestsRequest(
                shape=loadBuiltinShape("standard"),
                profile="gke",
                output_dir="",
                # As `kubectl_deployer` sends a wave render: no tag at all.
                image_tag="",
                image_source="tag",
                image_overrides=deployed,
                cluster_default_workload_identity=_DEFAULT_IDENTITY,
            )
        ).config
        for key, ref in deployed:
            with self.subTest(key=key):
                config_key = (releaseImageByKey(key) if key != "flow_db" else mirroredImageByKey(key)).config_key
                self.assertEqual(ref, config[config_key])
        self.assertEqual(self._FLOW_DB_HA, config["images.flow_db_ha"])
        self.assertEqual(CNPG_OPERATOR_IMAGE_DIGEST_REF, config["images.cnpg_operator"])
        # An operation checkpointed with the twelve keyed entries only renders
        # both CloudNativePG roles at their recorded digests.
        request = self._checkpointRender(deployed)
        container = _cnpgOperatorContainer(request)
        self.assertEqual({self._FLOW_DB_HA}, _cnpgImageNames(request))
        _assertCnpgImageNamesPassTheOperatorRule(self, _cnpgImageNames(request))
        self.assertEqual(CNPG_OPERATOR_IMAGE_DIGEST_REF, container["image"])
        self.assertEqual(CNPG_OPERATOR_IMAGE_DIGEST_REF, _operatorImageEnv(container))

    def test_clusterManagersFourteenEntrySnapshotRendersBothCloudNativePgOverrides(self) -> None:
        # The snapshot `KubectlControlPlaneDeployer._resolveImages` checkpoints:
        # the twelve keyed entries plus `flow_db_ha` and `cnpg_operator`.
        deployed = tuple(
            sorted(
                [
                    *(
                        (key, f"registry.example/cm/{key.replace('_', '-')}@{_digestFor(key)}")
                        for key in renderedImageKeys()
                    ),
                    ("flow_db_ha", self._OVERRIDE_FLOW_DB_HA),
                    ("cnpg_operator", self._OVERRIDE_CNPG_OPERATOR),
                ]
            )
        )
        self.assertEqual(14, len(deployed))
        request = self._checkpointRender(deployed)

        config = buildCluster(request=request).config
        container = _cnpgOperatorContainer(request)
        cluster_images = _cnpgImageNames(request)

        logging.info(
            f"14-entry render: Cluster.imageName={cluster_images} operator={container['image']}"
        )
        self.assertEqual(self._OVERRIDE_FLOW_DB_HA, config["images.flow_db_ha"])
        self.assertEqual(self._OVERRIDE_CNPG_OPERATOR, config["images.cnpg_operator"])
        self.assertEqual({self._OVERRIDE_FLOW_DB_HA}, cluster_images)
        _assertCnpgImageNamesPassTheOperatorRule(self, cluster_images)
        self.assertEqual(self._OVERRIDE_CNPG_OPERATOR, container["image"])
        self.assertEqual(self._OVERRIDE_CNPG_OPERATOR, _operatorImageEnv(container))
        for key, ref in deployed:
            if key in ("flow_db_ha", "cnpg_operator"):
                continue
            with self.subTest(key=key):
                config_key = (releaseImageByKey(key) if key != "flow_db" else mirroredImageByKey(key)).config_key
                self.assertEqual(ref, config[config_key])

    def test_theFourteenEntrySnapshotPassesTheDeployImageCheck(self) -> None:
        # `DeployOrchestrator.deploy`'s pre-flight on the same snapshot: the two
        # CloudNativePG keys are accepted when the shape names their symbols.
        deployed = (
            *((key, f"registry.example/cm/{key.replace('_', '-')}@{_digestFor(key)}") for key in renderedImageKeys()),
            ("flow_db_ha", self._OVERRIDE_FLOW_DB_HA),
            ("cnpg_operator", self._OVERRIDE_CNPG_OPERATOR),
        )
        validateImageOverrides(shape=loadBuiltinShape("standard"), image_overrides=tuple(deployed))


def _assertCnpgImageNamesPassTheOperatorRule(test: unittest.TestCase, image_names: set[str]) -> None:
    """The render has at least one CNPG `Cluster`, and each `spec.imageName`
    passes `components.requireCnpgImageName`, the shared mirror of the
    operator's admission rule: a PostgreSQL version tag, not `latest`, and not
    a digest alone."""
    test.assertTrue(image_names, "the render has no CloudNativePG Cluster")
    for image_name in image_names:
        with test.subTest(image_name=image_name):
            requireCnpgImageName(image_name)


def _cnpgOperatorContainer(request: MaterializeClusterManifestsRequest) -> dict:
    """The CloudNativePG operator Deployment's container in the render."""
    with tempfile.TemporaryDirectory() as output_dir:
        resources = materializeClusterManifests(
            request=dataclasses.replace(request, output_dir=output_dir)
        ).resources
    (deployment,) = [
        resource
        for resource in resources
        if resource.get("kind") == "Deployment"
        and resource.get("metadata", {}).get("name") == CNPG_OPERATOR_DEPLOYMENT_NAME
    ]
    (container,) = deployment["spec"]["template"]["spec"]["containers"]
    return container


def _operatorImageEnv(container: dict) -> str:
    (image_env,) = [env for env in container["env"] if env["name"] == "OPERATOR_IMAGE_NAME"]
    return image_env["value"]


def _cnpgImageNames(request: MaterializeClusterManifestsRequest) -> set[str]:
    """The `imageName` of every CloudNativePG `Cluster` in the render."""
    with tempfile.TemporaryDirectory() as output_dir:
        resources = materializeClusterManifests(
            request=dataclasses.replace(request, output_dir=output_dir)
        ).resources
    return {
        resource["spec"]["imageName"]
        for resource in resources
        if resource.get("kind") == "Cluster" and "imageName" in resource.get("spec", {})
    }


class _RecordingCommandRunner(CommandRunner):
    """Records every command and answers every read with nothing."""

    def __init__(self) -> None:
        self.commands: list[list[str]] = []

    def runCommand(self, *, command: list[str], cwd=None) -> None:
        _ = cwd
        self.commands.append(list(command))

    def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
        _ = (cwd, input_text)
        self.commands.append(list(command))

    def captureCommand(self, *, command: list[str], cwd=None) -> str:
        _ = cwd
        self.commands.append(list(command))
        if _isKubeApiEndpointsRead(command):
            return _KUBE_API_ENDPOINTS_JSON
        return ""


def _simAnchorsPem() -> str:
    return (
        ed25519.Ed25519PrivateKey.generate()
        .public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("ascii")
    )


_OVERRIDE = "registry.example/team/flow-server@sha256:" + "f" * 64


def _releaseDeployRequest():
    """A release-mode request as `buildDeployRequest` builds it for `--release=1.1.0`."""
    request = buildDeployRequest(
        provider_id="local",
        kube_context="minikube",
        namespace="lumeflow-demo",
        public_host="127.0.0.1",
        release="1.1.0",
        image=[f"flow_server={_OVERRIDE}"],
        require_tls=False,
        sim_api_base_url="https://sim.example.dev",
        token_env=testTokenEnv(
            simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
        ),
        service_identity_authority="lumesof",
        cts_base_url="https://cts.example.dev",
        organization_id="33333333-3333-3333-3333-333333333333",
        cluster_default_workload_identity=_DEFAULT_IDENTITY,
    )
    return dataclasses.replace(
        request,
        security_controller_bootstrap_token=(
            base64.urlsafe_b64encode(os.urandom(32)).decode("ascii").rstrip("=")
        ),
        security_controller_cluster_secret=base64.b64encode(os.urandom(32)).decode("ascii"),
        security_controller_trust=SecurityControllerTrust(
            sim_anchors_pem=_simAnchorsPem(),
        ),
    )


def _keyForRef(ref: str) -> str:
    return next(k for k in renderedImageKeys() if f"/{_imagePathFor(k)}:" in ref)


class _RegistryResponse:
    """The parts of an `http.client.HTTPResponse` the lookup reads."""

    def __init__(self, headers: dict[str, str]) -> None:
        self.headers = headers

    def __enter__(self) -> "_RegistryResponse":
        return self

    def __exit__(self, *exc_info) -> None:
        return None


def _registryResolver(*, failing_key: str, error: Exception):
    """The real lookup over a stand-in for `urlopen`.

    Every manifest URL answers with a digest header except `failing_key`'s,
    which raises `error`.
    """

    def _opener(request: urllib.request.Request, *, timeout: float) -> _RegistryResponse:
        _ = timeout
        key = next(
            k for k in renderedImageKeys() if f"/{_imagePathFor(k)}/manifests/" in request.full_url
        )
        if key == failing_key:
            raise error
        return _RegistryResponse({"Docker-Content-Digest": _digestFor(key)})

    return lambda ref: resolveImageDigest(ref, opener=_opener)


class ReleaseModeDeployTest(unittest.TestCase):
    """A release-mode deploy through `buildDeployRequest` and the real orchestrator."""

    def _deploy(self, *, resolver, clean: bool = False):
        """Run one deploy; return (runner, materialized, applied, stdout, error)."""
        materialized: list[MaterializeClusterManifestsRequest] = []

        def _materialize(*, request: MaterializeClusterManifestsRequest) -> MaterializedCluster:
            materialized.append(request)
            return materializeClusterManifests(request=request)

        runner = _RecordingCommandRunner()
        applied: list[ApplyDeploymentPlanRequest] = []
        stdout = io.StringIO()
        error: Exception | None = None
        with contextlib.redirect_stdout(stdout):
            try:
                DeployOrchestrator(
                    command_runner=runner,
                    sleep_fn=lambda seconds: None,
                    materialize_cluster_fn=_materialize,
                    apply_deployment_plan_fn=lambda *, request: applied.append(request),
                    image_digest_resolver=resolver,
                ).deploy(request=dataclasses.replace(_releaseDeployRequest(), clean=clean))
            except RuntimeError as raised:
                error = raised
        return runner, materialized, applied, stdout.getvalue(), error

    def test_everyProviderLooksUpTheSameRefs(self) -> None:
        """Every provider looks up one release-tag ref per rendered image key, and no other."""
        expected = sorted(f"{_SDK}/{_imagePathFor(key)}:1.1.0" for key in renderedImageKeys())
        for provider_id in ("local", "kubeconfig", "gke"):
            with self.subTest(provider_id=provider_id):
                looked_up: list[str] = []

                def _resolver(ref: str) -> ImageLookup:
                    looked_up.append(ref)
                    return ImageLookup(LookupOutcome.FOUND, _digestFor(_keyForRef(ref)))

                orchestrator = DeployOrchestrator(
                    command_runner=_RecordingCommandRunner(), image_digest_resolver=_resolver
                )
                request = dataclasses.replace(
                    _releaseDeployRequest(), provider_id=provider_id, image_overrides=()
                )

                orchestrator._resolvePinnedDigests(request=request)

                self.assertEqual(sorted(looked_up), expected)

    def test_aRoleNamingAnotherRolesSymbolIsNotPinned(self) -> None:
        """`flowServer: $$LUMESOF_EXECUTOR_CONTROL` renders executor-control's
        image, so `flow_server`'s tag is never looked up or pinned."""
        document = json.loads(canonicalDocument(_TEST_SHAPE))
        document["spec"]["images"]["flowServer"] = "$$LUMESOF_EXECUTOR_CONTROL"
        shape = loadShapeDocument(json.dumps(document), source="test with flowServer on executor-control")
        looked_up: list[str] = []

        def _resolver(ref: str) -> ImageLookup:
            looked_up.append(ref)
            return ImageLookup(LookupOutcome.FOUND, _digestFor(_keyForRef(ref)))

        orchestrator = DeployOrchestrator(
            command_runner=_RecordingCommandRunner(), image_digest_resolver=_resolver
        )
        request = dataclasses.replace(_releaseDeployRequest(), shape=shape, image_overrides=())

        pinned = dict(orchestrator._resolvePinnedDigests(request=request))

        expected_keys = [key for key in renderedImageKeys() if key != "flow_server"]
        self.assertEqual([f"{_SDK}/{_imagePathFor(key)}:1.1.0" for key in expected_keys], looked_up)
        self.assertNotIn("flow_server", pinned)
        # Rendered with those pins, flowServer carries executor-control's digest.
        config = buildCluster(
            request=_releaseRequest(shape=shape, pinned_digests=tuple(sorted(pinned.items())))
        ).config
        executor_control = f"{_SDK}/{_imagePathFor('executor_control')}@{_digestFor('executor_control')}"
        self.assertEqual(executor_control, config["images.executor_control"])
        self.assertEqual(executor_control, config["images.flow_server"])

    def test_theRequestIsReleaseModeFromTheSdkRegistry(self) -> None:
        request = _releaseDeployRequest()
        self.assertEqual("release", request.image_source)
        self.assertEqual("1.1.0", request.image_tag)
        self.assertEqual("none", request.oci_registry_type)

    def test_aReleaseDeployPinsPrintsAndBuildsNothing(self) -> None:
        looked_up: list[str] = []

        def _resolver(ref: str) -> ImageLookup:
            looked_up.append(ref)
            return ImageLookup(LookupOutcome.FOUND, _digestFor(_keyForRef(ref)))

        runner, materialized, applied, output, error = self._deploy(resolver=_resolver)
        self.assertIsNone(error)

        # One lookup per image except the override, each on the release tag.
        expected_keys = [key for key in renderedImageKeys() if key != "flow_server"]
        self.assertEqual(
            [f"{_SDK}/{_imagePathFor(key)}:1.1.0" for key in expected_keys], looked_up
        )
        self.assertEqual(1, len(materialized))
        self.assertEqual(
            tuple(sorted((key, _digestFor(key)) for key in expected_keys)),
            materialized[0].pinned_digests,
        )
        self.assertEqual("release", materialized[0].image_source)
        self.assertEqual(_SDK, materialized[0].registry_base)

        block = output[output.index("==> Image source:") :].splitlines()
        self.assertEqual(f"==> Image source: release 1.1.0 ({_SDK})", block[0])
        expected_lines = [f"    flow_server: {_OVERRIDE}"] + [
            f"    {key}: {_SDK}/{_imagePathFor(key)}@{_digestFor(key)}" for key in expected_keys
        ]
        # Table order: flow_server is the first key.
        self.assertEqual(expected_lines, block[1 : 1 + len(expected_lines)])

        flat = [" ".join(command) for command in runner.commands]
        self.assertFalse([c for c in flat if c.startswith("bazel ")], flat)
        self.assertFalse([c for c in flat if "minikube" in c and "image load" in c], flat)
        self.assertFalse([c for c in flat if c.startswith("docker ")], flat)
        self.assertNotIn(DEFAULT_LUMEFLOW_CLUSTER_DEV_OCI_REGISTRY, output)
        self.assertEqual(1, len(applied))

    def test_aMissingTagStopsTheDeployBeforeAnyApply(self) -> None:
        not_found = urllib.error.HTTPError(
            url="https://example", code=404, msg="Not Found", hdrs=None, fp=None
        )
        runner, materialized, applied, _, error = self._deploy(
            resolver=_registryResolver(failing_key="opnet_server", error=not_found)
        )

        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(
            "The SDK registry has no image for release tag '1.1.0':\n"
            f"  opnet_server: {_SDK}/{_imagePathFor('opnet_server')}:1.1.0\n"
            "Pass --release <tag> for a release that exists, or --image-tag <tag> "
            "to deploy a developer tag.",
            str(error),
        )
        flat = [" ".join(command) for command in runner.commands]
        self.assertFalse([c for c in flat if c.startswith("kubectl") and " apply" in c], flat)
        self.assertEqual([], materialized)
        self.assertEqual([], applied)

    def test_aMissingTagWithCleanDeletesNoNamespace(self) -> None:
        """`--clean` deletes the namespaces only after the release tag is known to exist."""
        not_found = urllib.error.HTTPError(
            url="https://example", code=404, msg="Not Found", hdrs=None, fp=None
        )
        runner, _, applied, output, error = self._deploy(
            resolver=_registryResolver(failing_key="opnet_server", error=not_found), clean=True
        )

        self.assertIsInstance(error, RuntimeError)
        self.assertTrue(
            str(error).startswith("The SDK registry has no image for release tag '1.1.0':"), str(error)
        )
        self.assertNotIn("Deleting namespace", output)
        flat = [" ".join(command) for command in runner.commands]
        self.assertFalse([c for c in flat if "delete" in c and "namespace" in c], flat)
        self.assertEqual([], applied)

    def test_anUnreachableRegistryRendersTheTagWithAWarningAndProceeds(self) -> None:
        _, materialized, applied, output, error = self._deploy(
            resolver=_registryResolver(
                failing_key="opnet_server", error=urllib.error.URLError("no route to host")
            )
        )

        self.assertIsNone(error)
        tag_ref = f"{_SDK}/{_imagePathFor('opnet_server')}:1.1.0"
        self.assertIn(
            f"==> WARNING: could not resolve {tag_ref} to a digest (URLError); opnet_server uses the tag.",
            output,
        )
        self.assertIn(f"    opnet_server: {tag_ref}", output)
        self.assertNotIn("opnet_server", dict(materialized[0].pinned_digests))
        self.assertEqual(1, len(applied))

    def test_releaseModeRefusesToBuildPublishOrSideLoad(self) -> None:
        orchestrator = DeployOrchestrator(command_runner=_RecordingCommandRunner())
        request = dataclasses.replace(_releaseDeployRequest(), build=True)
        cases = (
            ("_buildAndPublishDeployImagesIfRequested", request),
            # A non-minikube provider takes the publish path.
            (
                "_publishOperatorExecutorImagesIfRequested",
                dataclasses.replace(request, provider_id="kubeconfig", kube_context="prod"),
            ),
            # The local provider side-loads into minikube.
            ("_loadOperatorImagesIntoMinikubeIfRequested", request),
        )
        for name, case_request in cases:
            with self.subTest(function=name):
                with self.assertRaisesRegex(
                    RuntimeError, f"^{name} must not run in release mode$"
                ):
                    getattr(orchestrator, name)(request=case_request)


if __name__ == "__main__":
    unittest.main()
