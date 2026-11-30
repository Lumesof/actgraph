"""The images a release carries (RELEASE_DESIGN.md §2, §3).

`RELEASE_IMAGES` are the images this repository builds and a cluster renders.
`MIRRORED_IMAGES` are images built elsewhere that a release copies into the
SDK registry. `SAMPLE_OPERATOR_IMAGES` are images this repository builds that
a release pushes with the bundle but no cluster renders.

The materializer renders every bundle image from this list. No other module
spells an image path.
"""

from __future__ import annotations

import dataclasses

from lumecode.actgraph.cluster.shape_types import STANDARD_IMAGE_SYMBOLS


@dataclasses.dataclass(frozen=True)
class ReleaseImage:
    """One image this repository builds and a release pushes."""

    # The short name, as `--image <key>=<ref>` spells it.
    key: str
    # The materializer config key the rendered manifests read. None when no
    # rendered manifest reads the image.
    config_key: str | None
    # The repository name under the registry base.
    image_path: str
    # The Bazel label of the `oci_image`.
    image_target: str
    # The Bazel label of the target that pushes it to the SDK registry.
    sdk_push_target: str
    overridable: bool = True


@dataclasses.dataclass(frozen=True)
class MirroredImage:
    """One image built elsewhere that a release copies into the SDK registry."""

    key: str
    # None when no rendered manifest reads the image.
    config_key: str | None
    # Where the image comes from.
    source_ref: str
    # The repository name in the SDK registry: the last path segment of the
    # source, without its tag.
    sdk_repository: str
    overridable: bool


BRAFT_OPNET_SIDECAR_IMAGE_PATH = (
    "lumecode-lumeflow-runtime-v1-opnet-braft_opnet-sidecar-braft_opnet_sidecar_oci_image"
)
FAKE_IDENTITY_AUTHORITY_IMAGE_PATH = (
    "lumecode-iam-service_identity_manager-fake_authority-fake_authority_oci_image"
)

_SDK_ARTIFACTS = "//lumecode/sdk_artifacts"

RELEASE_IMAGES: tuple[ReleaseImage, ...] = (
    ReleaseImage(
        key="flow_server",
        config_key="images.flow_server",
        image_path="lumecode-lumeflow-runtime-v1-flow_server-flow_server_oci_image",
        image_target="//lumecode/actgraph/runtime/v1/flow_server:flow_server_oci_image",
        sdk_push_target=f"{_SDK_ARTIFACTS}:flow-server-oci-push-sdk",
    ),
    ReleaseImage(
        key="executor_control",
        config_key="images.executor_control",
        image_path="lumecode-lumeflow-runtime-v1-executor-executor_control_oci_image",
        image_target="//lumecode/actgraph/runtime/v1/executor:executor_control_oci_image",
        sdk_push_target=f"{_SDK_ARTIFACTS}:executor-control-oci-push-sdk",
    ),
    ReleaseImage(
        key="opnet_server",
        config_key="images.opnet_server",
        image_path="lumecode-lumeflow-runtime-v1-opnet-opnet_server_substrate_oci_image",
        image_target="//lumecode/actgraph/runtime/v1/opnet:opnet_server_substrate_oci_image",
        sdk_push_target=f"{_SDK_ARTIFACTS}:opnet-server-substrate-oci-push-sdk",
    ),
    ReleaseImage(
        key="opnet_substrate",
        config_key="images.opnet_substrate",
        image_path="lumecode-lumeflow-runtime-v1-opnet-braft_opnet-braft_substrate_main_oci_image",
        image_target=(
            "//lumecode/actgraph/runtime/v1/opnet/braft_opnet:braft_substrate_main_oci_image"
        ),
        sdk_push_target=f"{_SDK_ARTIFACTS}:opnet-substrate-oci-push-sdk",
    ),
    ReleaseImage(
        key="braft_opnet_sidecar",
        config_key="images.braft_opnet_sidecar",
        image_path=BRAFT_OPNET_SIDECAR_IMAGE_PATH,
        image_target=(
            "//lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar:braft_opnet_sidecar_oci_image"
        ),
        sdk_push_target=f"{_SDK_ARTIFACTS}:braft-opnet-sidecar-oci-push-sdk",
    ),
    ReleaseImage(
        key="config_query_server",
        config_key="images.config_query_server",
        image_path="lumecode-lumeflow-runtime-v1-config_query_server-config_query_server_oci_image",
        image_target=(
            "//lumecode/actgraph/runtime/v1/config_query_server:config_query_server_oci_image"
        ),
        sdk_push_target=f"{_SDK_ARTIFACTS}:config-query-server-oci-push-sdk",
    ),
    ReleaseImage(
        key="flow_db_migration_runner",
        config_key="images.flow_db_migration_runner",
        image_path="lumecode-crdb-schemas-flow-flow_migration_runner_oci_image",
        image_target="//lumecode/crdb/schemas/flow:flow_migration_runner_oci_image",
        sdk_push_target=f"{_SDK_ARTIFACTS}:flow-db-migration-runner-oci-push-sdk",
    ),
    ReleaseImage(
        key="security_db_migration_runner",
        config_key="images.security_db_migration_runner",
        image_path=(
            "lumecode-crdb-schemas-security_controller-"
            "security_controller_migration_runner_oci_image"
        ),
        image_target=(
            "//lumecode/crdb/schemas/security_controller:"
            "security_controller_migration_runner_oci_image"
        ),
        sdk_push_target=f"{_SDK_ARTIFACTS}:security-db-migration-runner-oci-push-sdk",
    ),
    ReleaseImage(
        key="security_controller",
        config_key="images.security_controller",
        image_path="lumecode-lumeflow-security_controller-security_controller_oci_image",
        image_target="//lumecode/actgraph/security_controller:security_controller_oci_image",
        sdk_push_target=f"{_SDK_ARTIFACTS}:security-controller-oci-push-sdk",
    ),
    ReleaseImage(
        key="fake_identity_authority",
        config_key="images.fake_identity_authority",
        image_path=FAKE_IDENTITY_AUTHORITY_IMAGE_PATH,
        image_target=(
            "//lumecode/iam/service_identity_manager/fake_authority:fake_authority_oci_image"
        ),
        sdk_push_target=f"{_SDK_ARTIFACTS}:fake-identity-authority-oci-push-sdk",
    ),
    ReleaseImage(
        key="cluster_api",
        config_key="images.cluster_api",
        image_path="lumecode-lumeflow-runtime-v1-cluster_api-cluster_api_oci_image",
        image_target="//lumecode/actgraph/runtime/v1/cluster_api:cluster_api_oci_image",
        sdk_push_target=f"{_SDK_ARTIFACTS}:cluster-api-oci-push-sdk",
    ),
)

# The even/odd smoke test operators. The publisher pushes them with every
# release so the smoke run uses operators built with the control plane.
SAMPLE_OPERATOR_IMAGES: tuple[ReleaseImage, ...] = (
    ReleaseImage(
        key="even_odd_sorter",
        config_key=None,
        image_path="lumecode-lumeflow-runtime-v1-operator-even_odd_sync_sorter_operator_image",
        image_target="//lumecode/actgraph/runtime/v1/operator:even_odd_sync_sorter_operator_image",
        sdk_push_target=f"{_SDK_ARTIFACTS}:even-odd-sorter-oci-push-sdk",
        overridable=False,
    ),
    ReleaseImage(
        key="even_odd_verifier",
        config_key=None,
        image_path="lumecode-lumeflow-runtime-v1-operator-even_odd_sync_verifier_operator_image",
        image_target=(
            "//lumecode/actgraph/runtime/v1/operator:even_odd_sync_verifier_operator_image"
        ),
        sdk_push_target=f"{_SDK_ARTIFACTS}:even-odd-verifier-oci-push-sdk",
        overridable=False,
    ),
)

MIRRORED_IMAGES: tuple[MirroredImage, ...] = (
    MirroredImage(
        key="flow_db",
        config_key="images.flow_db",
        source_ref="postgres:16",
        sdk_repository="postgres",
        overridable=True,
    ),
    # The kubeconfig preflight reads this image directly; no manifest does.
    MirroredImage(
        key="egress_probe",
        config_key=None,
        source_ref="busybox:1.36",
        sdk_repository="busybox",
        overridable=True,
    ),
    # The base image `@lumesof_base_image` in OCI_EXTERNAL.MODULE.bazel pulls.
    # The digest stays there; the release reads it from that pull.
    MirroredImage(
        key="lumesof_base",
        config_key=None,
        source_ref=(
            "us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumesof-base"
        ),
        sdk_repository="lumesof-base",
        overridable=False,
    ),
)

_RELEASE_IMAGE_BY_KEY = {image.key: image for image in RELEASE_IMAGES}
_MIRRORED_IMAGE_BY_KEY = {image.key: image for image in MIRRORED_IMAGES}


def releaseImageByKey(key: str) -> ReleaseImage:
    """The bundle image named `key`. Raises KeyError for an unknown key."""
    return _RELEASE_IMAGE_BY_KEY[key]


def mirroredImageByKey(key: str) -> MirroredImage:
    """The mirrored image named `key`. Raises KeyError for an unknown key."""
    return _MIRRORED_IMAGE_BY_KEY[key]


def overridableKeys() -> tuple[str, ...]:
    """The keys `--image` may override: bundle keys, then mirrored keys."""
    return tuple(image.key for image in RELEASE_IMAGES if image.overridable) + tuple(
        image.key for image in MIRRORED_IMAGES if image.overridable
    )


def allImageKeys() -> tuple[str, ...]:
    """Every image key a release carries: bundle keys, then mirrored keys."""
    return tuple(image.key for image in RELEASE_IMAGES) + tuple(
        image.key for image in MIRRORED_IMAGES
    )


@dataclasses.dataclass(frozen=True)
class StandardImageRole:
    """One `v1` standard image role (CLUSTER_SHAPE_SCHEMA_DESIGN.md §7.1).

    A role is a semantic image a cluster renders, not each place the image
    appears: the PostgreSQL image also runs the Flow DB helper Jobs, and the
    operator image is reused through `OPERATOR_IMAGE_NAME`.
    """

    # The key under a shape's `spec.images`, e.g. "flowServer".
    role: str
    # The provider variable bound to the role, without its `$$` sigil, e.g.
    # "LUMESOF_FLOW_SERVER".
    symbol: str
    # The `RELEASE_IMAGES` or `MIRRORED_IMAGES` key. None for the two
    # CloudNativePG roles, which no release carries: their components render
    # them from a recorded default.
    image_key: str | None
    # The materializer config key the render reads the image from.
    config_key: str
    # The `image_overrides` key a provider reference to this role's symbol
    # binds through first: `image_key` for a keyed role, `flow_db_ha` and
    # `cnpg_operator` for the two CloudNativePG roles. Cluster Manager's image
    # snapshot carries all fourteen. Not a `--image` flag key
    # (`overridableKeys()`).
    override_key: str


# Each role's `RELEASE_IMAGES` / `MIRRORED_IMAGES` key, or, for the two
# CloudNativePG roles no release carries, the config key their component reads:
# `images.flow_db_ha` by `FlowDbComponent` (defaulting to its recorded
# PostgreSQL image) and `images.cnpg_operator` by `CnpgOperatorComponent`
# (defaulting to the vendored operator's `CNPG_OPERATOR_IMAGE_DIGEST_REF`). The
# roles and their symbols are `shape_types.STANDARD_IMAGE_SYMBOLS`.
_ROLE_IMAGE_KEYS: dict[str, str] = {
    "flowServer": "flow_server",
    "executorControl": "executor_control",
    "opnetManager": "opnet_server",
    "opnetSubstrate": "opnet_substrate",
    "braftOpnetSidecar": "braft_opnet_sidecar",
    "configQuery": "config_query_server",
    "flowDb": "flow_db",
    "flowDbMigration": "flow_db_migration_runner",
    "securityDbMigration": "security_db_migration_runner",
    "securityController": "security_controller",
    "clusterApiGateway": "cluster_api",
    "fakeIdentityAuthority": "fake_identity_authority",
}
_ROLE_CONFIG_KEYS: dict[str, str] = {
    "flowDbHa": "images.flow_db_ha",
    "cloudNativePgOperator": "images.cnpg_operator",
}
# The override keys of the two CloudNativePG roles (`StandardImageRole.override_key`).
_ROLE_OVERRIDE_KEYS: dict[str, str] = {
    "flowDbHa": "flow_db_ha",
    "cloudNativePgOperator": "cnpg_operator",
}


def _imageRole(role: str, symbol: str) -> StandardImageRole:
    """A role backed by a release or mirrored image, or by a component's config key."""
    if role in _ROLE_CONFIG_KEYS:
        return StandardImageRole(
            role=role,
            symbol=symbol,
            image_key=None,
            config_key=_ROLE_CONFIG_KEYS[role],
            override_key=_ROLE_OVERRIDE_KEYS[role],
        )
    image_key = _ROLE_IMAGE_KEYS[role]
    image = _RELEASE_IMAGE_BY_KEY.get(image_key) or _MIRRORED_IMAGE_BY_KEY[image_key]
    if image.config_key is None:
        raise ValueError(f"image {image_key!r} is not rendered, so it cannot back role {role!r}")
    return StandardImageRole(
        role=role,
        symbol=symbol,
        image_key=image_key,
        config_key=image.config_key,
        override_key=image_key,
    )


# The fourteen roles, in the order of the design's §7.1 table.
STANDARD_IMAGE_ROLES: tuple[StandardImageRole, ...] = tuple(
    _imageRole(role, symbol) for role, symbol in STANDARD_IMAGE_SYMBOLS
)

_STANDARD_IMAGE_ROLE_BY_NAME = {role.role: role for role in STANDARD_IMAGE_ROLES}
_STANDARD_IMAGE_ROLE_BY_SYMBOL = {role.symbol: role for role in STANDARD_IMAGE_ROLES}


def standardImageRoleByName(role: str) -> StandardImageRole:
    """The standard role keyed `role` under `spec.images`. Raises KeyError if unknown."""
    return _STANDARD_IMAGE_ROLE_BY_NAME[role]


def standardImageRoleBySymbol(symbol: str) -> StandardImageRole:
    """The standard role bound to provider variable `symbol` (no sigil). Raises KeyError."""
    return _STANDARD_IMAGE_ROLE_BY_SYMBOL[symbol]
