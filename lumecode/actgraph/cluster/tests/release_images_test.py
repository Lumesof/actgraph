import logging
import os
from pathlib import Path
import tempfile
import unittest

import yaml
from python.runfiles import Runfiles

from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    buildCluster,
    renderedImageKeys,
)
from lumecode.actgraph.cluster.models import MaterializeClusterManifestsRequest
from lumecode.actgraph.cluster.release_images import (
    MIRRORED_IMAGES,
    RELEASE_IMAGES,
    SAMPLE_OPERATOR_IMAGES,
    STANDARD_IMAGE_ROLES,
    allImageKeys,
    mirroredImageByKey,
    overridableKeys,
    releaseImageByKey,
    standardImageRoleByName,
    standardImageRoleBySymbol,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")

_REGISTRY_BASE = "registry.example.test/lumeflow"
_IMAGE_TAG = "1.2.3"
_BUNDLE_KEYS = (
    "flow_server",
    "executor_control",
    "opnet_server",
    "opnet_substrate",
    "braft_opnet_sidecar",
    "config_query_server",
    "flow_db_migration_runner",
    "security_db_migration_runner",
    "security_controller",
    "fake_identity_authority",
    "cluster_api",
)


def _publishedRepository(imageLabel: str) -> str:
    """The repository the image's publish target really pushes to.

    Reads the repository file `lumesof_oci_image_publish` generates for the
    publish target beside the image (`<name>_image` -> `<name>_publish`), so a
    pinned `repository_name` is honoured; a re-derivation from the label would
    name the package's current path, which a move changes and a pin does not.
    """
    package, _, name = imageLabel.removeprefix("//").partition(":")
    publishName = f"{name.removesuffix('_image')}_publish"
    relPath = f"_main/{package}/_{publishName}_repository_.repository.txt"
    resolved = Runfiles.Create().Rlocation(relPath)
    if not resolved or not os.path.exists(resolved):
        raise RuntimeError(f"could not resolve {relPath} for {imageLabel} from runfiles")
    with open(resolved, encoding="utf-8") as f:
        return f.read().strip().rpartition("/")[2]


def _localRequest(*, output_dir: str) -> MaterializeClusterManifestsRequest:
    return MaterializeClusterManifestsRequest(
        shape=_TEST_SHAPE,
        profile="local",
        output_dir=output_dir,
        registry_base=_REGISTRY_BASE,
        image_tag=_IMAGE_TAG,
        deploy_revision="render-only",
    )


def _containerImagesByName(docs: list[dict[str, object]]) -> dict[str, set[str]]:
    """Map each workload's metadata.name to the images of its containers."""
    imagesByName: dict[str, set[str]] = {}
    for doc in docs:
        template = (doc.get("spec") or {}).get("template")
        if not template:
            continue
        podSpec = template["spec"]
        containers = list(podSpec.get("containers", ())) + list(
            podSpec.get("initContainers", ())
        )
        name = doc["metadata"]["name"]
        imagesByName.setdefault(name, set()).update(c["image"] for c in containers)
    return imagesByName


class ReleaseImagesTest(unittest.TestCase):
    def test_bundleKeysAndOrder(self) -> None:
        self.assertEqual(tuple(image.key for image in RELEASE_IMAGES), _BUNDLE_KEYS)
        for image in RELEASE_IMAGES:
            self.assertEqual(image.config_key, f"images.{image.key}")

    def test_everyImagePathMatchesWhatTheMaterializerRenders(self) -> None:
        with tempfile.TemporaryDirectory() as outputDir:
            builder = buildCluster(request=_localRequest(output_dir=outputDir))
            config = builder.config
            builder.materialize(output_dir=outputDir)
            with (Path(outputDir) / "manifests" / "all-resources.yaml").open(
                "r", encoding="utf-8"
            ) as stream:
                rendered = stream.read()

        for image in RELEASE_IMAGES:
            with self.subTest(key=image.key):
                expected = f"{_REGISTRY_BASE}/{image.image_path}:{_IMAGE_TAG}"
                self.assertEqual(config[image.config_key], expected)
                # The reference also reaches the rendered manifests, either as
                # a container image or, for the sidecar, as the runtime
                # setting operator Pods are launched with.
                self.assertIn(expected, rendered)
        self.assertEqual(
            config[kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY],
            f"{_REGISTRY_BASE}/{releaseImageByKey('braft_opnet_sidecar').image_path}:{_IMAGE_TAG}",
        )

    def test_everyImagePathIsTheRepositoryItsLabelPublishesTo(self) -> None:
        # The materializer reads the table, so rendering alone cannot catch a
        # wrong path. The path must be the repository the image's own label
        # publishes to.
        for image in RELEASE_IMAGES + SAMPLE_OPERATOR_IMAGES:
            with self.subTest(key=image.key):
                self.assertEqual(image.image_path, _publishedRepository(image.image_target))

    def test_flowDbImageServesTheDatabaseAndBothPsqlJobs(self) -> None:
        with tempfile.TemporaryDirectory() as outputDir:
            builder = buildCluster(request=_localRequest(output_dir=outputDir))
            builder.setConfig("images.flow_db", "mirror.example.test/postgres:stable")
            builder.materialize(output_dir=outputDir)
            with (Path(outputDir) / "manifests" / "all-resources.yaml").open(
                "r", encoding="utf-8"
            ) as stream:
                docs = [doc for doc in yaml.safe_load_all(stream) if doc is not None]

        imagesByName = _containerImagesByName(docs)
        for name in ("flow-db-rw", "flow-db-bootstrap-cluster", "security-db-create"):
            with self.subTest(workload=name):
                self.assertEqual(imagesByName[name], {"mirror.example.test/postgres:stable"})

    def test_flowDbDefaultsToTheMirroredSource(self) -> None:
        with tempfile.TemporaryDirectory() as outputDir:
            builder = buildCluster(request=_localRequest(output_dir=outputDir))
            builder.materialize(output_dir=outputDir)
            with (Path(outputDir) / "manifests" / "all-resources.yaml").open(
                "r", encoding="utf-8"
            ) as stream:
                docs = [doc for doc in yaml.safe_load_all(stream) if doc is not None]

        imagesByName = _containerImagesByName(docs)
        for name in ("flow-db-rw", "flow-db-bootstrap-cluster", "security-db-create"):
            with self.subTest(workload=name):
                self.assertEqual(imagesByName[name], {"postgres:16"})
        self.assertEqual(mirroredImageByKey("flow_db").source_ref, "postgres:16")

    def test_releaseImageByKeyRejectsUnknownKey(self) -> None:
        with self.assertRaises(KeyError):
            releaseImageByKey("nope")
        with self.assertRaises(KeyError):
            mirroredImageByKey("nope")
        self.assertEqual(releaseImageByKey("flow_server").config_key, "images.flow_server")

    def test_overridableKeys(self) -> None:
        self.assertEqual(overridableKeys(), _BUNDLE_KEYS + ("flow_db", "egress_probe"))
        self.assertNotIn("lumesof_base", overridableKeys())
        self.assertEqual(
            allImageKeys(),
            _BUNDLE_KEYS + ("flow_db", "egress_probe", "lumesof_base"),
        )

    def test_mirroredImages(self) -> None:
        self.assertEqual(
            [
                (image.key, image.config_key, image.source_ref, image.sdk_repository)
                for image in MIRRORED_IMAGES
            ],
            [
                ("flow_db", "images.flow_db", "postgres:16", "postgres"),
                ("egress_probe", None, "busybox:1.36", "busybox"),
                (
                    "lumesof_base",
                    None,
                    "us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumesof-base",
                    "lumesof-base",
                ),
            ],
        )
        for image in MIRRORED_IMAGES:
            with self.subTest(key=image.key):
                lastSegment = image.source_ref.rsplit("/", 1)[-1].split(":", 1)[0]
                self.assertEqual(image.sdk_repository, lastSegment)

    def test_bazelLabelsAreWellFormed(self) -> None:
        for image in RELEASE_IMAGES + SAMPLE_OPERATOR_IMAGES:
            for label in (image.image_target, image.sdk_push_target):
                with self.subTest(key=image.key, label=label):
                    self.assertTrue(label.startswith("//"))
                    self.assertEqual(label.count(":"), 1)
                    package, name = label[2:].split(":")
                    self.assertTrue(package)
                    self.assertTrue(name)
                    self.assertNotIn(" ", label)


# CLUSTER_SHAPE_SCHEMA_DESIGN.md §7.1, row by row: (role, symbol, image key).
_DESIGN_ROLE_TABLE = (
    ("flowServer", "LUMESOF_FLOW_SERVER", "flow_server"),
    ("executorControl", "LUMESOF_EXECUTOR_CONTROL", "executor_control"),
    ("opnetManager", "LUMESOF_OPNET_MANAGER", "opnet_server"),
    ("opnetSubstrate", "LUMESOF_OPNET_SUBSTRATE", "opnet_substrate"),
    ("braftOpnetSidecar", "LUMESOF_BRAFT_OPNET_SIDECAR", "braft_opnet_sidecar"),
    ("configQuery", "LUMESOF_CONFIG_QUERY", "config_query_server"),
    ("flowDb", "LUMESOF_FLOW_DB", "flow_db"),
    ("flowDbHa", "LUMESOF_FLOW_DB_HA", None),
    ("flowDbMigration", "LUMESOF_FLOW_DB_MIGRATION", "flow_db_migration_runner"),
    ("securityDbMigration", "LUMESOF_SECURITY_DB_MIGRATION", "security_db_migration_runner"),
    ("securityController", "LUMESOF_SECURITY_CONTROLLER", "security_controller"),
    ("clusterApiGateway", "LUMESOF_CLUSTER_API_GATEWAY", "cluster_api"),
    ("fakeIdentityAuthority", "LUMESOF_FAKE_IDENTITY_AUTHORITY", "fake_identity_authority"),
    ("cloudNativePgOperator", "LUMESOF_CLOUDNATIVE_PG_OPERATOR", None),
)


class StandardImageRolesTest(unittest.TestCase):
    def test_theTableIsTheDesignsFourteenRolesAndSymbols(self) -> None:
        self.assertEqual(len(STANDARD_IMAGE_ROLES), 14)
        self.assertEqual(
            tuple((role.role, role.symbol, role.image_key) for role in STANDARD_IMAGE_ROLES),
            _DESIGN_ROLE_TABLE,
        )
        self.assertEqual(len({role.role for role in STANDARD_IMAGE_ROLES}), 14)
        self.assertEqual(len({role.symbol for role in STANDARD_IMAGE_ROLES}), 14)
        for role in STANDARD_IMAGE_ROLES:
            with self.subTest(role=role.role):
                self.assertRegex(role.symbol, r"^LUMESOF_[A-Z0-9]+(_[A-Z0-9]+)*$")

    def test_keyedRolesAreExactlyTheRenderedImages(self) -> None:
        keyed = [role for role in STANDARD_IMAGE_ROLES if role.image_key is not None]
        self.assertEqual({role.image_key for role in keyed}, set(renderedImageKeys()))
        self.assertEqual(len(keyed), 12)

    def test_theCloudNativePgRolesReadTheirComponentConfigKeys(self) -> None:
        self.assertEqual(
            [
                (role.role, role.image_key, role.config_key)
                for role in STANDARD_IMAGE_ROLES
                if role.image_key is None
            ],
            [
                ("flowDbHa", None, "images.flow_db_ha"),
                ("cloudNativePgOperator", None, "images.cnpg_operator"),
            ],
        )

    def test_overrideKeysAreTheImageKeyElseTheCloudNativePgSnapshotKeys(self) -> None:
        for role in STANDARD_IMAGE_ROLES:
            if role.image_key is not None:
                with self.subTest(role=role.role):
                    self.assertEqual(role.override_key, role.image_key)
        self.assertEqual(
            [(role.role, role.override_key) for role in STANDARD_IMAGE_ROLES if role.image_key is None],
            [("flowDbHa", "flow_db_ha"), ("cloudNativePgOperator", "cnpg_operator")],
        )
        self.assertEqual(len({role.override_key for role in STANDARD_IMAGE_ROLES}), 14)
        # Neither is a `--image` flag key.
        self.assertFalse({"flow_db_ha", "cnpg_operator"} & set(overridableKeys()))

    def test_everyKeyedRolesConfigKeyIsSetByARealRender(self) -> None:
        with tempfile.TemporaryDirectory() as outputDir:
            builder = buildCluster(request=_localRequest(output_dir=outputDir))
        for role in STANDARD_IMAGE_ROLES:
            if role.image_key is None:
                continue
            with self.subTest(role=role.role):
                self.assertTrue(str(builder.config.get(role.config_key, "")))

    def test_lookupsByNameAndSymbol(self) -> None:
        for role in STANDARD_IMAGE_ROLES:
            with self.subTest(role=role.role):
                self.assertIs(standardImageRoleByName(role.role), role)
                self.assertIs(standardImageRoleBySymbol(role.symbol), role)
        self.assertEqual(
            standardImageRoleBySymbol("LUMESOF_CLOUDNATIVE_PG_OPERATOR").role,
            "cloudNativePgOperator",
        )
        with self.assertRaises(KeyError):
            standardImageRoleByName("flow_server")
        with self.assertRaises(KeyError):
            standardImageRoleBySymbol("$$LUMESOF_FLOW_SERVER")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
