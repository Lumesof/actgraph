from __future__ import annotations

import functools
import hashlib
import ipaddress
import json
import re
from collections.abc import Mapping

from dataclasses import dataclass
from typing import TYPE_CHECKING

from python.runfiles import Runfiles

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.iam.common.token_env import (
    CTS_ISSUER_ENV,
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
    TokenEnv,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster.models import (
    DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
    BuildContext,
    ComponentDeployPolicy,
    ComponentWaitRule,
    ExportEntry,
    KubeApiEndpoint,
    TlsServerRequirement,
)
from lumecode.actgraph.cluster.oci_registry import (
    DEFAULT_LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY,
    joinRegistryImage,
)
from lumecode.actgraph.cluster.release_images import (
    FAKE_IDENTITY_AUTHORITY_IMAGE_PATH,
    mirroredImageByKey,
    releaseImageByKey,
)
from lumecode.actgraph.cluster.resource_model import K8sResource
from lumecode.actgraph.cluster.topology import (
    ZONE_SPREAD_STRICT,
    sortZonesDeterministically,
    validateStrictPlacementCapacity,
    zoneSpreadPolicyForProvider,
)
# The operator Pod label keys, the node label and taint, and the in-cluster OpNet
# Service names and ports. They live in the executor execution design's
# concrete-values module because the executor's Deployment builder renders
# against the same values: a local copy here is exactly how a NetworkPolicy that
# selects one address and a sidecar that dials another both keep passing their
# own tests.
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)

if TYPE_CHECKING:
    from lumecode.actgraph.cluster.provider import Provider


_DEFAULT_CLUSTER_ID = "11111111-1111-1111-1111-111111111111"
_DEFAULT_CLUSTER_NAME = "lumeflow-local-cluster"
_DEFAULT_LOG_LEVEL = "INFO"
# The substrate's redelivery lease, the cluster's one value: published in the
# runtime ConfigMap as `OPNET_DELIVERY_LEASE_MS`, from which the OpNet server
# fixes it into every queue it creates (`--pending-ack-max-duration-millis`)
# and Flow Server hands it to every operator it launches (the SDK renews each
# held delivery every lease/3, and the sidecar checks its retry budget against
# it), and exported as `opnet.substrate.delivery_lease_ms` for the gateway's
# sync client. The cluster shape's `spec.opnet.timing.deliveryLease` sets it
# (`OPNET_DELIVERY_LEASE_MS_CONFIG_KEY`); a shape without one gets this
# default. 10 s: a crashed operator's or a lost hand-out's delivery is
# redelivered within 10 s, and the 60 s default call deadline leaves room for
# several redeliveries.
DEFAULT_OPNET_DELIVERY_LEASE_MS = 10_000
# The build-context key materialization sets from the shape's delivery lease,
# in milliseconds. Read only through `_opnetDeliveryLeaseMs`.
OPNET_DELIVERY_LEASE_MS_CONFIG_KEY = "opnet.timing.delivery_lease_ms"
# The build-context key materialization sets from the shape's
# `spec.opnet.timing.reconnectAttemptDeadline`, in milliseconds, whatever the
# executor. Exported as `opnet.substrate.reconnect_attempt_deadline_ms` for the
# gateway's sync client (the sidecar's copy is the Kubernetes executor's
# `executor.kubernetes.sidecar_reconnect_attempt_deadline_ms`). Unset: no
# export, and the client keeps its default.
OPNET_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY = "opnet.timing.reconnect_attempt_deadline_ms"
# The substrate's raft election timeout, rendered on every replica and checked
# by the OpNet server against the lease (lease >= 3 x election timeout).
DEFAULT_SUBSTRATE_RAFT_ELECTION_TIMEOUT_MS = 1_000
# The OpNet server's startup rule (`opnet_server_substrate_main`): a lease
# under this many election timeouts expires deliveries whose holders are still
# renewing through an ordinary election.
_LEASE_ELECTION_TIMEOUT_MULTIPLE = 3
_OPNET_DELIVERY_LEASE_MS_KEY = "OPNET_DELIVERY_LEASE_MS"
# OpNet substrate raft storage. Defaults are the cost-sensible tier; the
# durable tier is disk_type="ssd" with fsync=True.
_DEFAULT_SUBSTRATE_DISK_TYPE = "balanced"
_DEFAULT_SUBSTRATE_DISK_SIZE = "20Gi"
_DEFAULT_SUBSTRATE_FSYNC = False
# uid/gid of "appuser" in @lumesof_base_image (bazel/pkg/Dockerfile.base runs
# `useradd appuser`, which lands on 1001). Verified against a running
# container: uid=1001(appuser) gid=1001(appuser). A provisioned PVC mounts
# root:root, unlike an emptyDir which kubelet chowns for the container, so
# without fsGroup braft fails with FILE_ERROR_ACCESS_DENIED creating its log
# directory and the pod crashloops. This only works where the CSI driver
# reports fsGroupPolicy: File, which pd.csi.storage.gke.io does; minikube's
# in-tree hostPath provisioner does not, so LocalProvider strips the claim and
# the fsGroup back to an emptyDir -- see _stripLocalSubstrateClaimStorage in
# providers.py.
_SUBSTRATE_FS_GROUP = 1001
# The per-deploy revision stamped on every Lumesof cluster-side pod template
# pulled from a mutable tag. Those images are `imagePullPolicy: Always` on a tag
# such as `:latest`, and `kubectl apply` rolls a Deployment only when its pod
# template changes -- so a deploy that published a new image under the same tag
# left the old pod running indefinitely. Two concrete failures this closes:
#   * a stale Security Controller after a schema rename. Its template changes
#     only through the bootstrap and trust-hash annotations, and a redeploy that
#     reuses a caller-supplied bootstrap token and unchanged trust material
#     changes neither, so the old controller kept running against the renamed
#     schema.
#   * a stale fake identity authority after the legacy route was removed. Its
#     template carried no changing annotation at all, so a deploy rolled the
#     controller (which no longer falls back to the legacy route) while leaving
#     the old authority serving only that route, and workload certification
#     failed with 404 until someone deleted the pod by hand.
# `DeployOrchestrator.deploy` sets a fresh value once per run, so every deploy
# rolls every stamped workload and the `deployment_rollout` wait rules then
# verify each one actually reached the deployed revision. A pure render with
# no orchestration gets the fixed sentinel, so render tests stay deterministic.
# This is additive: the Security Controller's bootstrap and trust-hash
# annotations still mark *why* a template changed.
# The opnet substrate replicas are deliberately NOT stamped -- see
# `BraftOpnetSubstrateComponent`.
DEPLOY_REVISION_ANNOTATION = "lumesof.dev/deploy-revision"
DEPLOY_REVISION_CONFIG_KEY = "deploy.revision"
DEPLOY_REVISION_UNSET = "render-only"
# Flow's PostgreSQL deployment. The Service carries CloudNativePG's read-write
# endpoint name from the outset so turning on the high-availability profile is
# a config change, not a migration for every existing cluster.
FLOW_DB_SERVICE_NAME = "flow-db-rw"
FLOW_DB_PORT = 5432
FLOW_DB_USER = "postgres"
FLOW_DB_NAME = "flow"
_POSTGRES_IMAGE = mirroredImageByKey("flow_db").source_ref
FLOW_DB_PROFILE_SINGLE = "single"
FLOW_DB_PROFILE_DURABLE = "durable"
FLOW_DB_PROFILE_HA = "ha"
FLOW_DB_PROFILES = (FLOW_DB_PROFILE_SINGLE, FLOW_DB_PROFILE_DURABLE, FLOW_DB_PROFILE_HA)
# CloudNativePG publishes <name>-rw, -ro and -r Services, so naming the cluster
# after the read-write endpoint keeps DATABASE_URL identical across profiles.
_CNPG_CLUSTER_NAME = "flow-db"
# The HA profile's client authentication rule (`_buildHaResources`).
_FLOW_DB_HA_TRUST_RULE = "host all all all trust"
# The HA PostgreSQL image `FlowDbComponent` renders when `images.flow_db_ha` is
# unset: the provider value of `$$LUMESOF_FLOW_DB_HA`, and the Cluster Manager
# snapshot's `flow_db_ha` entry. The tag `16.14` followed by the multi-arch
# index digest it resolved to when recorded (see
# `third_party_manifests/cnpg/README.md`), so no deploy looks it up. The tag
# stays because CloudNativePG refuses a digest-only `imageName`: it reads the
# tag to detect upgrades.
FLOW_DB_HA_DEFAULT_IMAGE = (
    "ghcr.io/cloudnative-pg/postgresql:16.14"
    "@sha256:93d0456be6e8e7a5d2d4e54953967f8b2d7f410c5ab7ca1739f42383436df035"
)

# CloudNativePG's admission rule for `Cluster.spec.imageName`, mirrored from
# `validateImageName` in `internal/webhook/v1/cluster_webhook.go` (v1.30.1) and
# the two cloudnative-pg/machinery v0.6.0 helpers it calls (the version v1.30.1's
# go.mod pins): `reference.New` (`pkg/image/reference/imagename.go`) to read the
# tag, and `version.FromTag` (`pkg/postgres/version/version.go`) to parse it.
# Go's `$` (no multiline flag) is `\Z` here, and `\d` (ASCII under RE2) is [0-9].
_CNPG_REFERENCE_DIGEST = re.compile(r"@sha256:(?P<sha256>[a-fA-F0-9]+)\Z")
_CNPG_REFERENCE_TAG = re.compile(r":(?P<tag>[^/]+)\Z")
_CNPG_REFERENCE_HOST = re.compile(r"[^./:]+((\.[^./:]+)+(:[0-9]+)?|:[0-9]+)/")
_CNPG_SEMANTIC_VERSION = re.compile(r"(?:[0-9]\.?)+")
# Go's `strconv.Atoi` refuses a value outside int64.
_GO_MAX_INT = 2**63 - 1


def _cnpgReferenceTag(name: str) -> str:
    """The tag `reference.New` reads from `name`: "" when only a digest
    selects the image, `latest` when nothing does. A registry port is not a tag."""
    if "/" not in name:
        name = f"docker.io/library/{name}"
    elif _CNPG_REFERENCE_HOST.match(name) is None:
        name = f"docker.io/{name}"
    digest = _CNPG_REFERENCE_DIGEST.search(name)
    if digest is not None:
        name = name[: digest.start()]
    tag = _CNPG_REFERENCE_TAG.search(name)
    if tag is not None:
        return tag.group("tag")
    return "" if digest is not None else "latest"


def _cnpgVersionFromTag(tag: str) -> None:
    """`version.FromTag`: the tag must start with a `major[.minor...]` run of
    digits and dots whose major and minor parse as integers. Raises ValueError."""
    match = _CNPG_SEMANTIC_VERSION.match(tag)
    if match is None:
        raise ValueError(f"version not starting with a semantic version: {tag}")
    parts = match.group(0).split(".")
    for label, part in (("major", parts[0]), ("minor", parts[1] if len(parts) > 1 else "0")):
        if not part or int(part) > _GO_MAX_INT:
            raise ValueError(f"wrong PostgreSQL {label} in version {match.group(0)}")


def requireCnpgImageName(value: str) -> None:
    """Refuse an image CloudNativePG would refuse as `Cluster.spec.imageName`.

    The tag, the last path component's `:tag` before any `@sha256:` digest (so
    a registry port is not a tag), must be present (a digest-only reference is
    refused: the operator reads the tag to detect upgrades), must not be
    `latest`, and must parse as a PostgreSQL version (`16`, `16.14`,
    `16.14-bookworm`). Unlike the webhook, which leaves an empty name to its
    default image, an empty value is refused: every `ha` render names one.
    Raises ValueError naming the rule.
    """
    name = str(value)
    if not name:
        raise ValueError("CloudNativePG needs an imageName; none was given")
    tag = _cnpgReferenceTag(name)
    if tag == "latest":
        raise ValueError(f"{name!r}: CloudNativePG can't use 'latest' as image tag (it can't detect upgrades)")
    if tag == "":
        raise ValueError(
            f"{name!r}: CloudNativePG can't use just the image sha (it can't detect upgrades); "
            "use repo:tag@sha256:..."
        )
    try:
        _cnpgVersionFromTag(tag)
    except ValueError as error:
        raise ValueError(f"{name!r}: CloudNativePG needs a PostgreSQL version tag: {error}") from None
# The CloudNativePG operator (CLUSTER_SHAPES_DESIGN.md §3.4). The `cnpg-operator`
# plan step installs it from the upstream release manifest checked in under
# `third_party_manifests/cnpg/` on every deploy whose Flow DB profile is `ha`
# to a provider declaring the `cnpg-operator` capability. The manifest puts the operator in `cnpg-system`;
# the operator calls each `ha` instance's status endpoint from there.
CNPG_OPERATOR_COMPONENT_ID = "cnpg-operator"
CNPG_OPERATOR_CAPABILITY = "cnpg-operator"
_CNPG_OPERATOR_NAMESPACE = "cnpg-system"
CNPG_OPERATOR_VERSION = "1.30.1"
CNPG_OPERATOR_MANIFEST_RUNFILES_PATH = (
    f"_main/lumecode/actgraph/cluster/third_party_manifests/cnpg/cnpg-{CNPG_OPERATOR_VERSION}.yaml"
)
CNPG_OPERATOR_DEPLOYMENT_NAME = "cnpg-controller-manager"
_CNPG_OPERATOR_CONTAINER_NAME = "manager"
# The image the manifest names, and the multi-arch index digest that tag
# resolved to when the manifest was vendored (see the README beside it). The
# operator runs, and bootstraps instance Pods with, the `images.cnpg_operator`
# setting when it is set; the recorded digest is the default.
CNPG_OPERATOR_IMAGE_TAG_REF = f"ghcr.io/cloudnative-pg/cloudnative-pg:{CNPG_OPERATOR_VERSION}"
CNPG_OPERATOR_IMAGE_DIGEST_REF = (
    "ghcr.io/cloudnative-pg/cloudnative-pg"
    "@sha256:923c267ec29636db3bee20f993d0ec4973fa22998e1adad37da79e4d32b5bc07"
)
_CNPG_OPERATOR_IMAGE_ENV = "OPERATOR_IMAGE_NAME"
FLOW_DB_EVICTION_TOLERATION_SECONDS = 120
# The Security Controller's database. A second database on the same in-cluster
# PostgreSQL instance as flow -- same host, port and superuser, different
# database. Security Controller design §7.
SECURITY_DB_NAME = "security_controller"
SECURITY_DB_CREATE_JOB_NAME = "security-db-create"
SECURITY_DB_MIGRATE_JOB_NAME = "security-db-migrate"
# The Security Controller itself. Security Controller design §8.1.
SECURITY_CONTROLLER_COMPONENT_ID = "security-controller"
# Repeated here rather than imported from `deploy_orchestration`, which imports
# this module: the Secret's name, its two keys, and the annotation are owned
# there, and `foundational_components_test` asserts these copies still equal the
# originals so a rename on either side fails a test instead of a deployment.
SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME = "security-controller-bootstrap"
SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION = (
    "lumesof.dev/security-controller-bootstrap-sha256"
)
# Where the bootstrap Secret is mounted. This must equal
# `security_controller_main.DEFAULT_BOOTSTRAP_SECRET_DIR`; the same test asserts
# it, because a mount path the binary does not read is a pod that starts and
# never enrolls.
SECURITY_CONTROLLER_BOOTSTRAP_MOUNT_PATH = "/etc/lumesof/security-controller/bootstrap"
SECURITY_CONTROLLER_BOOTSTRAP_VOLUME_NAME = "security-controller-bootstrap"
# Where the Security Controller's wrapping key comes from (Security Controller
# design §5.1): `bootstrap` reads `cluster-secret` from the bootstrap Secret, as
# every cluster rendered before the flag did; `dedicated` reads `wrapping-key`
# from the immutable `security-controller-wrapping-key` Secret, which only this
# component mounts. Set by the deploy as `security_controller.wrapping_key_source`.
# The values, the Secret's name and the mount path must equal
# `deploy_orchestration`'s and `security_controller_main`'s;
# `security_controller_interface_test` compares them.
SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY = "security_controller.wrapping_key_source"
# Whether to render the runtime flags managed hibernation added to the substrate
# (`--braft_opnet_substrate_claim_name`) and to opnet-server
# (`--opnet-substrate-replica-node-targets`, `--opnet-substrate-replica-count`,
# `--opnet-hibernation-port`). Cluster Manager renders with its own copy of this
# module but deploys the images of the `stable` release, and an image older than
# a flag exits on it (gflags, argparse), so the flags are rendered only when the
# deploy sets this true: Cluster Manager's `--hibernation-runtime-flags`
# (`CM_HIBERNATION_RUNTIME_FLAGS`), once `stable` carries them. Absent, both
# binaries keep their defaults (no claim name, no replica targets), and the
# hibernation RPCs refuse with the targets not configured (substrate design
# section 5.3).
HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY = "hibernation.runtime_flags"
SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP = "bootstrap"
SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED = "dedicated"
SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME = "security-controller-wrapping-key"
SECURITY_CONTROLLER_WRAPPING_KEY_VOLUME_NAME = "security-controller-wrapping-key"
SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH = "/etc/lumesof/security-controller/wrapping-key"
# The health server listens on TCP, not on the binary's default UNIX socket: a
# Kubernetes gRPC probe can only address a port, and a probe is the only reason
# this port exists. Nothing else in the cluster dials it, so there is no Service.
SECURITY_CONTROLLER_HEALTH_PORT = 50075
# The token-exchange and admission API of Security Controller design §8.3, on a
# ClusterIP Service of its own. The binary does not listen on this port yet --
# PR 11 of the workload identity plan adds the server and, with it, a constant on
# the binary side this literal can be compared against. Until then the Service
# selects pods that will serve it, which is deliberate: the Service, its RBAC and
# its ingress policy are the posture PR 9's namespace creation depends on.
SECURITY_CONTROLLER_API_PORT = namespacePosture.SECURITY_CONTROLLER_API_PORT
SECURITY_CONTROLLER_API_PORT_NAME = "api"
SECURITY_CONTROLLER_SERVICE_NAME = namespacePosture.SECURITY_CONTROLLER_SERVICE_NAME
SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME = "security-controller"
SECURITY_CONTROLLER_CLUSTER_ROLE_NAME = "security-controller"
#: The namespaced Role that lets the Security Controller read the deploy's
#: image pull Secret, and nothing else, in the control namespace. Separate from
#: the ClusterRole on purpose: a cluster-wide `get` on Secrets is what would
#: turn the unrestricted `create secrets` into a way to harvest ServiceAccount
#: tokens from other namespaces (Security Controller design section 8.2).
SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME = "security-controller-pull-secret-reader"
#: The ConfigMap of image-pull connections, and the one ConfigMap the
#: Security Controller's control-namespace Role grants `get` on, by this name,
#: for the reader of Security Controller design section 8.3 (built by #7695,
#: plan PR 9; the binary does not read it yet). Cluster Manager writes it;
#: `lumectl` renders it in no mode (design section 8.7).
#: Must equal `CONFIGMAP_NAME` in
#: `//lumecode/platform/cluster_manager/control_plane/image_pull_configmap.py`;
#: not imported, because `cluster_manager` already depends on this package and
#: the reverse import would be a cycle.
IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME = "image-pull-connections"
SECURITY_CONTROLLER_INGRESS_NETWORK_POLICY_NAME = "security-controller-api-ingress"
# The public trust material of Security Controller design §8.6: the SIM issuer
# anchors, provisioned as a ConfigMap and mounted read-only. The capability
# verification keys are not here: the binary discovers them from the Capability
# Token Service named by `--cts-base-url` (CTS design §9). The mount path must
# equal the binary's `--trust-dir` default and the one key must equal the file
# name it reads, both of which `security_controller_interface_test` asserts
# against the binary's own constants -- a key the binary does not look for is a
# pod that starts, finds no trust material, and refuses to serve the workload
# API with nothing in the manifest naming the cause.
SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME = "security-controller-trust"
SECURITY_CONTROLLER_TRUST_VOLUME_NAME = "security-controller-trust"
SECURITY_CONTROLLER_TRUST_MOUNT_PATH = "/etc/lumesof/security-controller/trust"
# The rollout-forcing hash of the trust ConfigMap's contents, design §8.6.
# `trust.py` reads the anchors file once, at startup, so nothing in the process
# notices a rotated anchor; carrying a digest of the value in the pod template
# is what turns a rotation into a new pod. Beside the bootstrap hash, and for
# the same reason.
SECURITY_CONTROLLER_TRUST_HASH_ANNOTATION = "lumesof.dev/trust-hash"
SECURITY_CONTROLLER_SIM_ANCHORS_KEY = "sim-anchors.pem"

# The fixed cluster capability token of Security Controller design §8.7, and
# `fake` mode only. There is no Capability Token Service to mint a JWT there, so
# lumectl -- which acts as Cluster Manager in that mode -- generates one 32-byte
# token per cluster, keeps it across redeploys, and writes it as this Secret;
# this component only mounts it. The mount path and the key must equal the
# binary's `DEFAULT_FAKE_CAPABILITY_TOKEN_DIR` and
# `FAKE_CAPABILITY_TOKEN_FILE_NAME`, which `security_controller_interface_test`
# asserts against the binary's own constants: a Secret key projected under a
# name the binary does not read is a pod that comes up and refuses every
# submission on the cluster.
SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME = "fake-capability-token"
SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY = "token"
SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME = "fake-capability-token"
SECURITY_CONTROLLER_FAKE_TOKEN_MOUNT_PATH = (
    "/etc/lumesof/security-controller/fake-capability-token"
)

# The service identity authority knob of Security Controller design §8.7, and
# the fake authority a `fake`-mode cluster runs in its control namespace. The
# two values are the whole vocabulary: `lumesof` is the managed product, where
# the Service Identity Manager is reached over the network and jobs carry
# Capability Token Service tokens; `fake` is the self-hosted and
# local-development default, where one pod in the control namespace stands in
# for the Service Identity Manager and jobs are admitted with the cluster's
# fixed capability token (§8.7).
SERVICE_IDENTITY_AUTHORITY_FAKE = "fake"
SERVICE_IDENTITY_AUTHORITY_LUMESOF = "lumesof"
SERVICE_IDENTITY_AUTHORITIES = (
    SERVICE_IDENTITY_AUTHORITY_FAKE,
    SERVICE_IDENTITY_AUTHORITY_LUMESOF,
)
DEFAULT_SERVICE_IDENTITY_AUTHORITY = SERVICE_IDENTITY_AUTHORITY_FAKE
FAKE_IDENTITY_AUTHORITY_COMPONENT_ID = "fake-identity-authority"
#: The fake identity authority pod's resources: not a shape component, so its
#: own; `LocalProvisioner` counts its requests when it sizes a minikube node
#: (CLUSTER_SHAPES_DESIGN.md section 8).
FAKE_IDENTITY_AUTHORITY_RESOURCES = {
    "requests": {"cpu": "50m", "memory": "128Mi"},
    "limits": {"cpu": "500m", "memory": "256Mi"},
}
FAKE_IDENTITY_AUTHORITY_SERVICE_NAME = FAKE_IDENTITY_AUTHORITY_COMPONENT_ID
# The port the binary binds by default, and the only port it serves. It must
# equal `fake_authority_main.DEFAULT_BIND`'s port, which
# `fake_identity_authority_interface_test` asserts by parsing the rendered argv
# with the binary's own parser.
FAKE_IDENTITY_AUTHORITY_PORT = 50077
FAKE_IDENTITY_AUTHORITY_PORT_NAME = "http"
FAKE_IDENTITY_AUTHORITY_HEALTH_PATH = "/healthz"
# The one Ed25519 private key the authority signs with. It never generates it:
# `lumectl`, acting as Cluster Manager in `fake` mode, generates it at deploy
# and applies this Secret. This component only mounts it, which is the same
# shape as the Security Controller's bootstrap Secret and is why the mount is
# defined here rather than alongside the code that fills it.
FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME = "fake-identity-authority-keys"
FAKE_IDENTITY_AUTHORITY_KEYS_VOLUME_NAME = "fake-identity-authority-keys"
FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH = "/etc/lumesof/fake-identity-authority"
FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE = "root.key"
# The organization the fake authority registers its one cluster under when the
# deploy named none. A placeholder in exactly the sense `_DEFAULT_CLUSTER_ID`
# is: a dry render has no organization, and the binary's `--organization-id`
# only parses as a UUID, so rendering an empty value would produce a manifest
# whose pod dies in argparse. A real deploy is refused without one --
# `_validateSecurityControllerInputs` requires `organization_id` in `fake` mode.
DEFAULT_ORGANIZATION_ID = "22222222-2222-2222-2222-222222222222"


def fakeIdentityAuthorityBaseUrl(*, namespace: str) -> str:
    """The in-cluster URL of the fake authority's Service.

    One definition, read by the materializer -- which sets the Security
    Controller's `--sim-api-base-url` from it -- and by anything that has to
    recognize the same URL. A second spelling of this string is a Security
    Controller dialling an address no Service answers on.
    """
    return (
        f"http://{FAKE_IDENTITY_AUTHORITY_SERVICE_NAME}."
        f"{namespace.strip()}:{FAKE_IDENTITY_AUTHORITY_PORT}"
    )

_DEFAULT_NAMESPACE = "actgraph"
_EXECUTOR_TYPE_KUBERNETES = kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES


def _asBool(value: object) -> bool:
    """Coerce a cluster-config value to bool.

    Config arrives as strings from CLI flags and as real bools from Python
    callers, and bool("false") is True -- so string forms are matched
    explicitly rather than truth-tested.
    """
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _hibernationRuntimeFlags(ctx: BuildContext) -> bool:
    """`HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY`, false unless the deploy set it."""
    return _asBool(ctx.config.get(HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY, False))


def controlPoolNodeSelector() -> dict[str, str]:
    """The node selector every control-plane workload requires, on every provider.

    `lumesof.dev/control-pool: "true"` (CLUSTER_SHAPES_DESIGN.md section 6.1):
    GKE's control pool carries the label, `LocalProvisioner` gives it to
    minikube's first node, and a kubeconfig cluster's administrator gives it to
    the nodes they choose (section 8). A fresh dict per call, so no two pod
    specs share one object.
    """
    return {kubernetesExecutor.CONTROL_POOL_LABEL_KEY: kubernetesExecutor.CONTROL_POOL_LABEL_VALUE}


def requireControlPool(pod_spec: dict) -> dict:
    """Add the control-pool node selector to `pod_spec`, in place; returns it."""
    selector = dict(pod_spec.get("nodeSelector") or {})
    selector.update(controlPoolNodeSelector())
    pod_spec["nodeSelector"] = selector
    return pod_spec


def _deployRevisionAnnotations(ctx: BuildContext) -> dict[str, str]:
    """The pod-template annotation carrying this deploy's revision.

    See `DEPLOY_REVISION_ANNOTATION` for why every mutable-tag workload needs it.
    """
    revision = str(ctx.config.get(DEPLOY_REVISION_CONFIG_KEY, "")).strip()
    return {DEPLOY_REVISION_ANNOTATION: revision or DEPLOY_REVISION_UNSET}


#: The shape's per-pod resources travel to the components under one config key
#: each, `shape.resources.<component>`, where `<component>` is the shape's own
#: name for it (CLUSTER_SHAPES_DESIGN.md section 4.1). `materialize_cluster_manifests`
#: sets every one from the request's shape; a component never falls back to a
#: literal of its own.
SHAPE_RESOURCES_CONFIG_KEY_PREFIX = "shape.resources."
SHAPE_COMPONENT_NAMES = (
    "opnetSubstrate",
    "flowDb",
    "flowServer",
    "opnetManager",
    "clusterApiGateway",
    "executorControl",
    "configQuery",
    "securityController",
)


def shapeResourcesConfigKey(component: str) -> str:
    """The config key one shape component's resources travel under."""
    if component not in SHAPE_COMPONENT_NAMES:
        raise ValueError(f"{component!r} is not a shape component; the shape names {', '.join(SHAPE_COMPONENT_NAMES)}")
    return f"{SHAPE_RESOURCES_CONFIG_KEY_PREFIX}{component}"


def _shapeResources(ctx: BuildContext, component: str) -> dict[str, dict[str, str]]:
    """One pod's `resources` block, from the shape (section 5), as a fresh dict.

    Refused, never defaulted, when the render carries no shape: every number
    comes from the shape files.
    """
    value = ctx.config.get(shapeResourcesConfigKey(component))
    if not isinstance(value, Mapping):
        raise ValueError(
            f"no resources for the shape component {component!r}: every deploy renders "
            "from a cluster shape, and this render carries none"
        )
    return {
        "requests": {"cpu": str(value["requests"]["cpu"]), "memory": str(value["requests"]["memory"])},
        "limits": {"cpu": str(value["limits"]["cpu"]), "memory": str(value["limits"]["memory"])},
    }


def _logLevelEnvEntry() -> dict[str, object]:
    """Env entry resolving LUMESOF_LOG_LEVEL from the runtime ConfigMap.

    Containers that need only the log level take this rather than an envFrom
    of the whole ConfigMap, which would inject database URLs and gRPC targets
    they never read. optional keeps a ConfigMap without the key from wedging
    the pod in CreateContainerConfigError: every consumer already has its own
    built-in default.
    """
    return {
        "name": "LUMESOF_LOG_LEVEL",
        "valueFrom": {
            "configMapKeyRef": {
                "name": "lumeflow-runtime-config",
                "key": "LUMESOF_LOG_LEVEL",
                "optional": True,
            }
        },
    }


def _tokenEnvEntries(
    tokenEnv: object, *, names: tuple[str, ...] | None = None
) -> list[dict[str, object]]:
    """Container env entries for a token environment (unified design §4.5),
    by the `LUMESOF_*` names the rendered process reads with `readTokenEnv`,
    restricted to `names` when given. Nothing when the cluster config carries
    none: the process then stops at startup naming every variable it misses,
    rather than running with a value nobody configured."""
    if not isinstance(tokenEnv, TokenEnv):
        return []
    environment = tokenEnv.asEnvironment()
    return [
        {"name": name, "value": value}
        for name, value in environment.items()
        if names is None or name in names
    ]


#: The executor modes a cluster can be configured for.
#:
#: Kubernetes is the only one. `local` used to be a second value the
#: provisioners and the manifest materializer carried around, but it never named
#: a mode `executor_control_server_main` would start in: the local operator
#: backend is a development harness that `StandaloneGraphTestDriver` constructs
#: in-process, not a cluster backend. A manifest that rendered it materialized
#: cleanly, deployed cleanly, and then CrashLoopBackOffed on an argparse error
#: -- a failure that only showed up in a cluster. Refusing here is the honest
#: version: it fails where the configuration is written, and it names the key.
_SUPPORTED_EXECUTOR_TYPES = (_EXECUTOR_TYPE_KUBERNETES,)


def _normalizeExecutorType(*, raw_executor_type: object) -> str:
    normalized = str(raw_executor_type).strip().lower() if raw_executor_type is not None else ""
    if not normalized:
        return _EXECUTOR_TYPE_KUBERNETES
    if normalized not in _SUPPORTED_EXECUTOR_TYPES:
        raise ValueError(
            f"Unsupported executor type: {raw_executor_type}. "
            f"Supported executor types: {', '.join(_SUPPORTED_EXECUTOR_TYPES)}."
        )
    return normalized


_TLS_CA_VOLUME_NAME = "grpc-ca-bundle"
_TLS_SERVER_VOLUME_NAME = "grpc-server-tls"
_TLS_CA_MOUNT_PATH = "/etc/lumeflow/tls/ca"
_TLS_SERVER_MOUNT_PATH = "/etc/lumeflow/tls/server"
_TLS_CA_CERT_PATH = f"{_TLS_CA_MOUNT_PATH}/ca.crt"
_TLS_SERVER_CERT_PATH = f"{_TLS_SERVER_MOUNT_PATH}/tls.crt"
_TLS_SERVER_KEY_PATH = f"{_TLS_SERVER_MOUNT_PATH}/tls.key"


def _registryBase(ctx: BuildContext) -> str:
    registry_base = str(
        ctx.config.get("images.registry_base", DEFAULT_LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY)
    ).strip()
    return registry_base or DEFAULT_LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY


def _imageRef(ctx: BuildContext, *, image_path: str, image_tag: str = "PLACEHOLDER_IMAGE_TAG") -> str:
    return joinRegistryImage(
        registry_base=_registryBase(ctx),
        image_path=image_path,
        image_tag=image_tag,
    )


# opnet-server's main listener: the OpNet controller (and health), which
# operator Pods reach.
_OPNET_SERVER_GRPC_PORT = 50052
# opnet-server's `OpNetManagerService` listener: a port of its own so
# `opnet-server-ingress` can admit the control plane (Flow Server and the
# gateway) alone to it; its RPCs return node bind tokens and the controller
# node's connection IDs (substrate design section 16).
_OPNET_SERVER_MANAGER_PORT = 50053
# opnet-server's `OpNetHibernationService` listener: a port of its own so
# `opnet-server-ingress` can admit Flow Server alone to it (substrate design
# section 5.3).
_OPNET_SERVER_HIBERNATION_PORT = 50054
_FLOW_SERVER_GRPC_PORT = 50070
_CONFIG_QUERY_SERVER_GRPC_PORT = 50074


def _clusterIpServiceManifest(*, name: str, app: str, port: int) -> K8sResource:
    """An in-cluster `ClusterIP` Service on the `grpc` port: Flow Server's and
    Config Query Server's on every provider (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md
    section 13). Nothing outside the cluster reaches either; the gateway is
    their only external client's path."""
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": name},
        "spec": {
            "type": "ClusterIP",
            "selector": {"app": app},
            "ports": [{"name": "grpc", "port": port, "targetPort": "grpc"}],
        },
    }


def _fakeIdentityAuthorityServiceSpec() -> dict[str, object]:
    """The fake authority's Service spec: `ClusterIP`, in every profile.

    Nothing outside the cluster talks to the fake authority. The only client it
    has is the cluster's own Security Controller, which dials it by Service
    name from inside, and `lumectl` -- which used to mint every job's capability
    token against a node port here -- now submits the cluster's fixed token
    instead (design §8.7). A `NodePort` would publish an unauthenticated
    identity authority on every node for nobody's benefit.
    """
    spec: dict[str, object] = {
        "type": "ClusterIP",
        "selector": {"app": FAKE_IDENTITY_AUTHORITY_COMPONENT_ID},
        "ports": [
            {
                "name": FAKE_IDENTITY_AUTHORITY_PORT_NAME,
                "port": FAKE_IDENTITY_AUTHORITY_PORT,
                "targetPort": FAKE_IDENTITY_AUTHORITY_PORT,
                "protocol": "TCP",
            }
        ],
    }
    return spec


def buildClusterApiOriginServiceManifests(
    *,
    provider: "Provider",
    namespace: str = "actgraph",
) -> list[K8sResource]:
    """The `cluster-api-origin` `LoadBalancer` Service as the gateway renders it
    on a `public` cluster (`ClusterApiGatewayComponent`), for the deploy's
    load-balancer phase to apply before the plan, so the origin address is
    known when the deploy's targets are read (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md
    section 6.4: allocate the address, then deploy). It is the only Service
    that phase applies: every other cluster Service is internal (section 13).
    The plan's apply of the same Service changes nothing."""
    ctx = BuildContext(provider=provider, namespace=namespace)
    policied = provider.applyResourcePolicy(
        component_id=CLUSTER_API_COMPONENT_ID,
        resources=[ClusterApiGatewayComponent()._buildOriginService()],
        ctx=ctx,
    )
    for resource in policied:
        metadata = resource.setdefault("metadata", {})
        metadata.setdefault("namespace", namespace)
    return policied


def _tlsEnabled(ctx: BuildContext) -> bool:
    return bool(ctx.config.get("cluster.tls.enabled", False))


def _grpcScheme(ctx: BuildContext) -> str:
    return "tls" if _tlsEnabled(ctx) else "tcp"


def _opnetDeliveryLeaseMs(ctx: BuildContext) -> int:
    """The cluster's redelivery lease: the shape's when it sets one, else the default.

    Refused at render time when the OpNet server would refuse it at startup
    (lease < 3 x the substrate's raft election timeout), so a shape cannot
    render a cluster whose OpNet server never starts.
    """
    raw = str(ctx.config.get(OPNET_DELIVERY_LEASE_MS_CONFIG_KEY, "")).strip()
    leaseMs = int(raw) if raw else DEFAULT_OPNET_DELIVERY_LEASE_MS
    floorMs = _LEASE_ELECTION_TIMEOUT_MULTIPLE * DEFAULT_SUBSTRATE_RAFT_ELECTION_TIMEOUT_MS
    if leaseMs < floorMs:
        raise ValueError(
            f"{OPNET_DELIVERY_LEASE_MS_CONFIG_KEY}={leaseMs} must be at least "
            f"{_LEASE_ELECTION_TIMEOUT_MULTIPLE} x the substrate raft election timeout "
            f"({DEFAULT_SUBSTRATE_RAFT_ELECTION_TIMEOUT_MS} ms), {floorMs} ms."
        )
    return leaseMs


def _opnetReconnectAttemptDeadlineExports(ctx: BuildContext) -> list[ExportEntry]:
    """The shape's reconnect attempt deadline for the gateway's sync client.

    Exported only when the shape sets one: absent, the client keeps its
    built-in default, as the operator sidecar keeps its flag default.
    """
    raw = str(ctx.config.get(OPNET_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY, "")).strip()
    if not raw:
        return []
    return [
        ExportEntry(
            key="opnet.substrate.reconnect_attempt_deadline_ms",
            description=(
                "Milliseconds one attempt to open a data-plane stream to a substrate "
                "replica may take (connect, stream start, hello); the cluster "
                "shape's spec.opnet.timing.reconnectAttemptDeadline."
            ),
            owner_component="opnet-substrate",
            value_type="string",
            visibility="internal",
            value=raw,
        )
    ]


def _grpcTarget(ctx: BuildContext, *, host: str, port: int) -> str:
    return f"{_grpcScheme(ctx)}://{host}:{port}"


def _appendArgIfMissing(container: dict[str, object], arg: str) -> None:
    args = list(container.setdefault("args", []))
    if arg not in args:
        args.append(arg)
        container["args"] = args


def _appendVolumeMountIfMissing(
    container: dict[str, object],
    *,
    name: str,
    mountPath: str,
) -> None:
    mounts = list(container.setdefault("volumeMounts", []))
    if any(isinstance(mount, dict) and mount.get("name") == name for mount in mounts):
        return
    mounts.append({"name": name, "mountPath": mountPath, "readOnly": True})
    container["volumeMounts"] = mounts


def _appendVolumeIfMissing(
    podSpec: dict[str, object],
    *,
    name: str,
    secretName: str,
) -> None:
    volumes = list(podSpec.setdefault("volumes", []))
    if any(isinstance(volume, dict) and volume.get("name") == name for volume in volumes):
        return
    volumes.append({"name": name, "secret": {"secretName": secretName}})
    podSpec["volumes"] = volumes


def _tlsCaSecretName(ctx: BuildContext) -> str:
    configured = str(ctx.config.get("cluster.tls.trust_bundle_name", "")).strip()
    if configured:
        return configured
    return str(ctx.config.get("tls.ca_secret_name", "lumeflow-tls-trust"))


def _tlsServerSecretName(ctx: BuildContext, *, component_id: str) -> str:
    return str(ctx.config.get(f"tls.{component_id}.secret_name", f"{component_id}-tls"))


def _addClientTlsConfig(
    ctx: BuildContext,
    *,
    podSpec: dict[str, object],
    container: dict[str, object],
) -> None:
    if not _tlsEnabled(ctx):
        return
    _appendArgIfMissing(container, f"--tls-ca-cert-path={_TLS_CA_CERT_PATH}")
    _appendVolumeMountIfMissing(
        container,
        name=_TLS_CA_VOLUME_NAME,
        mountPath=_TLS_CA_MOUNT_PATH,
    )
    _appendVolumeIfMissing(
        podSpec,
        name=_TLS_CA_VOLUME_NAME,
        secretName=_tlsCaSecretName(ctx),
    )


def _addServerTlsConfig(
    ctx: BuildContext,
    *,
    podSpec: dict[str, object],
    container: dict[str, object],
    component_id: str,
    cert_arg_name: str = "--tls-cert-path",
    key_arg_name: str = "--tls-key-path",
) -> None:
    if not _tlsEnabled(ctx):
        return
    _appendArgIfMissing(container, f"{cert_arg_name}={_TLS_SERVER_CERT_PATH}")
    _appendArgIfMissing(container, f"{key_arg_name}={_TLS_SERVER_KEY_PATH}")
    _appendVolumeMountIfMissing(
        container,
        name=_TLS_SERVER_VOLUME_NAME,
        mountPath=_TLS_SERVER_MOUNT_PATH,
    )
    _appendVolumeIfMissing(
        podSpec,
        name=_TLS_SERVER_VOLUME_NAME,
        secretName=_tlsServerSecretName(ctx, component_id=component_id),
    )


def _isTlsEnabled(ctx: BuildContext) -> bool:
    return _tlsEnabled(ctx)


def _tlsVolumeMounts() -> list[dict[str, object]]:
    return [
        {
            "name": _TLS_SERVER_VOLUME_NAME,
            "mountPath": _TLS_SERVER_MOUNT_PATH,
            "readOnly": True,
        },
        {
            "name": _TLS_CA_VOLUME_NAME,
            "mountPath": _TLS_CA_MOUNT_PATH,
            "readOnly": True,
        },
    ]


def _tlsVolumes(*, secretName: str, trustBundleName: str) -> list[dict[str, object]]:
    return [
        {
            "name": _TLS_SERVER_VOLUME_NAME,
            "secret": {"secretName": secretName},
        },
        {
            "name": _TLS_CA_VOLUME_NAME,
            "secret": {"secretName": trustBundleName},
        },
    ]


def _tlsArgs() -> list[str]:
    return [
        f"--tls-cert-path={_TLS_SERVER_CERT_PATH}",
        f"--tls-key-path={_TLS_SERVER_KEY_PATH}",
        f"--tls-ca-cert-path={_TLS_CA_CERT_PATH}",
    ]


def _grpcProbes(*, port: int, tlsEnabled: bool) -> tuple[dict[str, object], dict[str, object]]:
    if tlsEnabled:
        probe = {"tcpSocket": {"port": port}}
        return (
            {
                **probe,
                "initialDelaySeconds": 5,
                "periodSeconds": 5,
            },
            {
                **probe,
                "initialDelaySeconds": 15,
                "periodSeconds": 10,
            },
        )
    return (
        {
            "grpc": {"port": port, "service": "readiness"},
            "initialDelaySeconds": 5,
            "periodSeconds": 5,
        },
        {
            "grpc": {"port": port, "service": "liveness"},
            "initialDelaySeconds": 15,
            "periodSeconds": 10,
        },
    )


@dataclass(frozen=True)
class NamespaceComponent:
    namespace_name: str = _DEFAULT_NAMESPACE

    def componentId(self) -> str:
        return "namespace"

    def dependencies(self) -> tuple[str, ...]:
        return ()

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        namespace_name = ctx.namespace.strip() if ctx.namespace.strip() else self.namespace_name
        return [
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": namespace_name},
            }
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


# --- Kubernetes operator executor -------------------------------------------
# No component here renders an *identity* namespace. Every admitted operator Pod
# runs in `<control-namespace>-id-<hash>`, which the Security Controller creates
# at the first admission that resolves an operator to that identity (Security
# Controller design §8.3, operator design §8.1). The manifest builder cannot
# pre-create those: which identities a cluster will use is not known at deploy
# time, and the cluster default's namespace is created by the same admission
# path as any other. The cluster-scoped RBAC they bind belongs to
# `ExecutorControlComponent`, whose ServiceAccount is the subject of every one
# of those bindings.
#
# The two components below render the *legacy* operator namespace,
# `<control-namespace>-operators`, which is where Flow Server places operator
# Pods while no Security Controller is configured -- the transitional bypass of
# Security Controller design §8.3. They are deleted by the PR that removes the
# bypass, along with the placement that names them.
# Names of the static resources the opt-in renders. Only this module and its
# tests reference them, so they are local names rather than design values.
OPERATOR_NAMESPACE_COMPONENT_ID = "kubernetes-operator-namespace"
OPERATOR_EXECUTOR_COMPONENT_ID = "kubernetes-operator-executor"
# The posture of an identity namespace -- its labels, its ServiceAccounts, the
# executor RoleBinding, and every NetworkPolicy -- has exactly one renderer,
# `namespace_posture`, because the Security Controller creates identity
# namespaces at run time from that same function (Security Controller design
# §8.2). These names are re-exported here so the components and their tests keep
# reading them from one place.
OPERATOR_SERVICE_ACCOUNT_NAME = namespacePosture.OPERATOR_SERVICE_ACCOUNT_NAME
OPERATOR_DEFAULT_SERVICE_ACCOUNT_NAME = namespacePosture.DEFAULT_SERVICE_ACCOUNT_NAME
EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME = (
    namespacePosture.EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME
)
EXECUTOR_CONTROL_OPERATOR_ROLE_NAME = (
    namespacePosture.EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
)
OPERATOR_DEFAULT_DENY_NETWORK_POLICY_NAME = (
    namespacePosture.OPERATOR_DEFAULT_DENY_NETWORK_POLICY_NAME
)
OPERATOR_EGRESS_NETWORK_POLICY_NAME = (
    namespacePosture.OPERATOR_EGRESS_NETWORK_POLICY_NAME
)
IDENTITY_NAMESPACE_LABEL_KEY = namespacePosture.IDENTITY_NAMESPACE_LABEL_KEY
IDENTITY_NAMESPACE_LABEL_VALUE = namespacePosture.IDENTITY_NAMESPACE_LABEL_VALUE
SERVICE_PRINCIPAL_ANNOTATION_KEY = namespacePosture.SERVICE_PRINCIPAL_ANNOTATION_KEY
# The legacy `<control-namespace>-operators` namespace predates per-identity
# namespaces and belongs to no workload identity, so its principal annotation is
# empty. The PR that removes the transitional bypass retires the namespace, once
# every operator Pod runs in an identity's own namespace.
LEGACY_OPERATOR_NAMESPACE_SERVICE_PRINCIPAL = ""

# The `dockerconfigjson` Secret the deploy orchestrator writes into the control
# namespace for a Google Artifact Registry cluster, and patches onto that
# namespace's `default` ServiceAccount. Identity namespaces get a copy from the
# Security Controller rather than from the deploy, because none of them exists
# when the deploy runs.
OPERATOR_IMAGE_PULL_SECRET_NAME = "gar-pull"


def _resolveControlNamespace(*, control_namespace: str, ctx: BuildContext) -> str:
    explicit = str(control_namespace).strip()
    if explicit:
        return explicit
    return ctx.namespace.strip() if ctx.namespace.strip() else _DEFAULT_NAMESPACE


def _namespaceSelector(namespace: str) -> dict[str, object]:
    return namespacePosture.namespaceSelector(namespace)


def _operatorImagePullSecrets(ctx: BuildContext) -> list[dict[str, str]]:
    name = _operatorImagePullSecretName(ctx)
    return [{"name": name}] if name else []


def _operatorImagePullSecretName(ctx: BuildContext) -> str:
    """The pull Secret control-plane images need, or empty on a public registry.

    Read only for the Executor Control and Security Controller ServiceAccounts'
    and Pods' `imagePullSecrets`, which carry the Secret directly because each
    names its own account and the deploy only patches the namespace `default`
    account, and for the legacy operator namespace. It stays on the `gcr`
    condition because the deploy writes `gar-pull` only then, so naming it on
    any other cluster names nothing.

    It does not govern the Security Controller's `--image-pull-secret-name`,
    its `secrets` grants or its control-namespace Role: those render on every
    cluster, because Cluster Manager attaches registries at run time to any
    cluster (Security Controller design section 8.2).
    """
    if str(ctx.config.get("oci_registry.type", "none")).strip() != "gcr":
        return ""
    return OPERATOR_IMAGE_PULL_SECRET_NAME


def _legacyOperatorNamespaceSpec(
    *, control_namespace: str, ctx: BuildContext
) -> namespacePosture.IdentityNamespaceSpec:
    """The spec for the legacy `<control-namespace>-operators` namespace.

    It is rendered through the same function the Security Controller calls for a
    per-identity namespace, which is the point: one renderer means an identity
    namespace created at run time cannot drift from the one deployed here.
    """
    resolved_control_namespace = _resolveControlNamespace(
        control_namespace=control_namespace, ctx=ctx
    )
    return namespacePosture.IdentityNamespaceSpec(
        namespace_name=kubernetesExecutor.buildOperatorNamespace(
            resolved_control_namespace
        ),
        control_namespace=resolved_control_namespace,
        # The namespace belongs to no workload identity. PR 17 of the workload
        # identity plan retires it in favour of the default identity's namespace.
        service_principal=LEGACY_OPERATOR_NAMESPACE_SERVICE_PRINCIPAL,
        # The account the executor's Deployment builder names on every operator
        # Pod, not this module's own default.
        service_account_name=OPERATOR_SERVICE_ACCOUNT_NAME,
        image_pull_secret_names=tuple(
            str(entry["name"]) for entry in _operatorImagePullSecrets(ctx)
        ),
    )


def _isNamespacedResource(resource: K8sResource) -> bool:
    metadata = resource.get("metadata", {})
    return bool(isinstance(metadata, dict) and str(metadata.get("namespace", "")).strip())


@dataclass(frozen=True)
class KubernetesOperatorNamespaceComponent:
    """The legacy operator namespace itself, as a step of its own.

    It is its own component so the namespace is a deployment-plan step of its
    own: everything else the opt-in renders lands *inside* it, and those
    manifests are applied with that namespace rather than the control one. This
    step therefore carries exactly the cluster-scoped objects of the rendered
    posture -- here, the Namespace -- and
    `KubernetesOperatorExecutorComponent` carries the namespaced remainder.

    The executor ClusterRole every identity namespace's RoleBinding references
    is *not* rendered here. It is rendered by `ExecutorControlComponent`,
    beside the ServiceAccount those bindings name, because the Security
    Controller creates identity namespaces at run time and their bindings need
    the ClusterRole to exist whether or not this component was rendered. A copy
    here would be a second object of the same name racing the first.

    The namespace this component renders is the transitional bypass of Security
    Controller design §8.3: while no Security Controller is configured, Flow
    Server places every operator Pod here. The PR that removes the bypass
    removes this component with it.
    """

    control_namespace: str = ""

    def componentId(self) -> str:
        return OPERATOR_NAMESPACE_COMPONENT_ID

    def dependencies(self) -> tuple[str, ...]:
        return ("namespace",)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def operatorNamespace(self, ctx: BuildContext) -> str:
        return kubernetesExecutor.buildOperatorNamespace(
            _resolveControlNamespace(control_namespace=self.control_namespace, ctx=ctx)
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        spec = _legacyOperatorNamespaceSpec(
            control_namespace=self.control_namespace, ctx=ctx
        )
        return [
            resource
            for resource in namespacePosture.renderIdentityNamespace(spec)
            if not _isNamespacedResource(resource)
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class KubernetesOperatorExecutorComponent:
    """ServiceAccounts, the RoleBinding, and the NetworkPolicies of the namespace.

    This component renders only *static* resources. The single-replica `Recreate`
    Deployment for one operator instance is the executor's runtime object, built
    per Launch by the Kubernetes executor's Deployment builder, and nothing here
    renders a per-job Deployment. What this component contributes to that shape
    is the provider-dependent part -- the runtime class, exported as cluster
    configuration by the export bundle -- plus the identity and the network
    posture the Deployment lands in.

    Every object it renders comes from `namespace_posture.renderIdentityNamespace`,
    the one renderer the Security Controller also calls when it creates an
    identity namespace at job admission. This component keeps the namespaced part
    of that output because its plan step is the one applied *with* the operator
    namespace; the cluster-scoped part belongs to the namespace component's step.

    Like that component, it exists only for the transitional bypass of Security
    Controller design §8.3 and is removed with it.

    `control_namespace` is carried on the component rather than read from the
    build context because `deployPolicy` has no context to read: the plan step
    has to name the operator namespace so the manifest is applied with it.
    """

    control_namespace: str = ""

    def componentId(self) -> str:
        return OPERATOR_EXECUTOR_COMPONENT_ID

    def dependencies(self) -> tuple[str, ...]:
        return (OPERATOR_NAMESPACE_COMPONENT_ID,)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        # Applied with the operator namespace, not the cluster's control one.
        # `ComponentDeployPolicy.namespace` exists for exactly this: kubectl
        # refuses an object whose metadata.namespace disagrees with an explicit
        # --namespace instead of quietly retargeting it.
        return ComponentDeployPolicy(
            namespace=kubernetesExecutor.buildOperatorNamespace(
                str(self.control_namespace).strip() or _DEFAULT_NAMESPACE
            )
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        spec = _legacyOperatorNamespaceSpec(
            control_namespace=self.control_namespace, ctx=ctx
        )
        return [
            resource
            for resource in namespacePosture.renderIdentityNamespace(spec)
            if _isNamespacedResource(resource)
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class RuntimeConfigComponent:
    def componentId(self) -> str:
        return "runtime-config"

    def dependencies(self) -> tuple[str, ...]:
        return ("namespace",)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        cluster_id = ctx.cluster_id.strip() if ctx.cluster_id.strip() else _DEFAULT_CLUSTER_ID
        cluster_name = ctx.cluster_name.strip() if ctx.cluster_name.strip() else _DEFAULT_CLUSTER_NAME
        data = {
            "CLUSTER_ID": cluster_id,
            "CLUSTER_NAME": cluster_name,
            "DATABASE_URL": str(
                ctx.config.get(
                    "DATABASE_URL",
                    f"postgresql+asyncpg://{FLOW_DB_USER}@{FLOW_DB_SERVICE_NAME}:"
                    f"{FLOW_DB_PORT}/{FLOW_DB_NAME}",
                )
            ),
            "DATABASE_URL_BOOTSTRAP": str(
                ctx.config.get(
                    "DATABASE_URL_BOOTSTRAP",
                    f"postgres://{FLOW_DB_USER}@{FLOW_DB_SERVICE_NAME}:"
                    f"{FLOW_DB_PORT}/{FLOW_DB_NAME}?sslmode=disable",
                )
            ),
            "SECURITY_DATABASE_URL": str(
                ctx.config.get(
                    "SECURITY_DATABASE_URL",
                    f"postgresql+asyncpg://{FLOW_DB_USER}@{FLOW_DB_SERVICE_NAME}:"
                    f"{FLOW_DB_PORT}/{SECURITY_DB_NAME}",
                )
            ),
            "SECURITY_DATABASE_URL_BOOTSTRAP": str(
                ctx.config.get(
                    "SECURITY_DATABASE_URL_BOOTSTRAP",
                    f"postgres://{FLOW_DB_USER}@{FLOW_DB_SERVICE_NAME}:"
                    f"{FLOW_DB_PORT}/{SECURITY_DB_NAME}?sslmode=disable",
                )
            ),
            "OPNET_MANAGER_TARGET": str(
                ctx.config.get(
                    "OPNET_MANAGER_TARGET",
                    _grpcTarget(ctx, host="opnet-server", port=_OPNET_SERVER_MANAGER_PORT),
                )
            ),
            "OPNET_SUBSTRATE_MANAGER_TARGET": str(
                ctx.config.get(
                    "OPNET_SUBSTRATE_MANAGER_TARGET",
                    _grpcTarget(ctx, host="opnet-substrate-manager", port=50061),
                )
            ),
            "OPNET_SUBSTRATE_NODE_TARGET": str(
                ctx.config.get(
                    "OPNET_SUBSTRATE_NODE_TARGET",
                    _grpcTarget(ctx, host="opnet-substrate-node", port=50062),
                )
            ),
            "OPNET_SUBSTRATE_RAFT_GROUP_ID": str(
                ctx.config.get("OPNET_SUBSTRATE_RAFT_GROUP_ID", "opnet-substrate")
            ),
            "OPNET_SUBSTRATE_QUORUM": str(ctx.config.get("OPNET_SUBSTRATE_QUORUM", "2/3")),
            "EXECUTOR_CONTROL_TARGET": str(
                ctx.config.get(
                    "EXECUTOR_CONTROL_TARGET",
                    _grpcTarget(ctx, host="executor-control", port=50071),
                )
            ),
            "LUMESOF_LOG_LEVEL": str(ctx.config.get("LUMESOF_LOG_LEVEL", _DEFAULT_LOG_LEVEL)),
            # Not a deploy setting: the lease is part of the delivery contract
            # between the substrate and every operator SDK.
            _OPNET_DELIVERY_LEASE_MS_KEY: str(_opnetDeliveryLeaseMs(ctx)),
            # The service principal an operator runs as when neither it nor its
            # graph names one (identity design §6.1). Published here as well as
            # on Flow Server's argv because it is a property of the cluster --
            # fixed at creation, read back by anyone inspecting the cluster --
            # rather than a flag one workload happens to take.
            "CLUSTER_DEFAULT_WORKLOAD_IDENTITY": str(
                ctx.config.get("cluster.default_workload_identity", "")
            ),
            # Which identity authority this cluster was deployed with (§8.7).
            # Published here because it is a property of the cluster, fixed at
            # creation, and because `lumectl` reads it back to decide which
            # capability token a submission carries: the cluster's fixed token
            # it stored at deploy in `fake` mode, or a Capability Token Service
            # token in `lumesof` mode.
            "SERVICE_IDENTITY_AUTHORITY": str(
                ctx.config.get(
                    "cluster.service_identity_authority",
                    DEFAULT_SERVICE_IDENTITY_AUTHORITY,
                )
            ),
        }
        return [
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "lumeflow-runtime-config"},
                "data": data,
            }
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class FlowDbComponent:
    """Durable PostgreSQL for the flow schema.

    A StatefulSet, not a Deployment: the PersistentVolumeClaim is
    ReadWriteOnce, and a RollingUpdate Deployment would deadlock with two pods
    contending for one volume. StatefulSet replaces pods in order.

    This tier deliberately ships no backups. A lost volume is unrecoverable,
    which is why it suits a cluster kept up for testing rather than one serving
    production traffic; WAL archiving and point-in-time recovery live in the
    high-availability profile.
    """

    # "single" is one StatefulSet with a volume, intended for clusters kept up
    # for testing. "durable" is the same single StatefulSet on a volume the
    # provider replicates across failure domains, so losing a zone loses no
    # data but does interrupt service (CLUSTER_SHAPE_SCHEMA_DESIGN.md section 4.4). "ha"
    # is a CloudNativePG cluster with synchronous replication and point-in-time
    # recovery, intended for production traffic. All run in the customer's own
    # cloud account, so the choice is about the guarantees they need rather
    # than what they cost us.
    ha_profile: str = FLOW_DB_PROFILE_SINGLE
    # Per replica: the single StatefulSet's claim, or each `ha` instance's
    # volume (schema design section 4.5).
    storage_size: str = "20Gi"
    # Roughly a quarter of the memory limit, the conventional starting point.
    shared_buffers: str = "512MB"
    ha_instances: int = 3
    wal_archive_uri: str = ""
    # Whether the plan carries the `cnpg-operator` step, which `buildCluster`
    # adds only under `ha` on a provider declaring the capability. The operator
    # must be ready before the `Cluster` is applied (CLUSTER_SHAPES_DESIGN.md
    # §3.4), so flow-db depends on the step wherever it is planned; a plan
    # without it (every `single` deploy) never names it.
    cnpg_operator_planned: bool = False

    def componentId(self) -> str:
        return "flow-db"

    def dependencies(self) -> tuple[str, ...]:
        # No Config Query Server edge: Postgres reads no Config Query value,
        # so the database starts alongside the export bundle.
        base = ("runtime-config",)
        if self._isHighlyAvailable() and self.cnpg_operator_planned:
            return base + (CNPG_OPERATOR_COMPONENT_ID,)
        return base

    def _isHighlyAvailable(self) -> bool:
        return self.ha_profile.strip().lower() == FLOW_DB_PROFILE_HA

    def _isDurable(self) -> bool:
        return self.ha_profile.strip().lower() == FLOW_DB_PROFILE_DURABLE

    def _durableStorageClass(self, ctx: BuildContext) -> K8sResource:
        """The provider's replicated class.

        Every way of failing refuses: a weaker volume under the `durable` name
        is exactly what the profile promises not to be (schema design sections
        4.4 and 9.3).
        """
        if self.cnpg_operator_planned:
            raise ValueError(
                f"flow-db profile {FLOW_DB_PROFILE_DURABLE!r} is one StatefulSet and "
                "never plans the CloudNativePG operator; cnpg_operator_planned is "
                f"only for the {FLOW_DB_PROFILE_HA!r} profile."
            )
        storage_class = ctx.provider.replicatedStorageClass()
        if storage_class is None:
            raise ValueError(
                f"flow-db profile {FLOW_DB_PROFILE_DURABLE!r} is not supported on provider "
                f"{ctx.provider.providerId()!r}: it has no replicated storage class, and "
                "the durable profile is refused rather than rendered on unreplicated storage."
            )
        return storage_class

    def _validateHaShape(self) -> None:
        """Reject instance counts that make synchronous replication harmful.

        The quorum below is ANY 1, so with two instances the single standby is
        the only acknowledger: if it is slow, restarting, or draining, every
        write blocks. That makes write availability worse than a single pod
        while still calling itself highly available. Three instances let one
        be absent and still commit at RPO 0.
        """
        if int(self.ha_instances) < 3:
            raise ValueError(
                f"flow-db ha_instances must be at least 3, got {self.ha_instances}. "
                "With synchronous replication, two instances make writes depend "
                "on one standby being healthy, which is worse than a single "
                "instance. Use the single profile if you want one pod."
            )

    def requiredCapabilities(self) -> tuple[str, ...]:
        if self._isHighlyAvailable():
            return ("stateful-storage", "cnpg-operator")
        return ("stateful-storage",)

    def deployPolicy(self) -> ComponentDeployPolicy:
        if self._isHighlyAvailable():
            # CloudNativePG owns the underlying StatefulSet, so readiness is
            # observed through the read-write Service it publishes.
            return ComponentDeployPolicy(
                wait_rules=(
                    ComponentWaitRule(
                        wait_type="service_available",
                        resource_kind="Service",
                        resource_name=FLOW_DB_SERVICE_NAME,
                        timeout_seconds=900,
                    ),
                ),
                stabilization_seconds=15,
            )
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="statefulset_rollout",
                    resource_kind="StatefulSet",
                    resource_name=FLOW_DB_SERVICE_NAME,
                    timeout_seconds=600,
                ),
            ),
            stabilization_seconds=10,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        if self._isHighlyAvailable():
            return self._buildHaResources(ctx)
        if self._isDurable():
            return self._buildDurableResources(ctx)
        return self._buildSingleResources(ctx)

    def _buildDurableResources(self, ctx: BuildContext) -> list[K8sResource]:
        """The single profile's resources on the provider's replicated class.

        Only storage differs. The claim names the class explicitly, so the
        provider's per-workload-class default leaves it alone. Placement is the
        single profile's: the regional volume's own node affinity keeps a
        rescheduled pod in one of the disk's two zones. That is durable storage,
        not service HA (schema design section 4.4).
        """
        storage_class = self._durableStorageClass(ctx)
        resources = self._buildSingleResources(ctx)
        stateful_set = resources[0]
        stateful_set["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"] = (
            storage_class["metadata"]["name"]
        )
        return [storage_class, *resources]

    def _buildSingleResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(ctx.config.get("images.flow_db", _POSTGRES_IMAGE))
        return [
            {
                "apiVersion": "apps/v1",
                "kind": "StatefulSet",
                "metadata": {
                    "name": FLOW_DB_SERVICE_NAME,
                    # Resolved by the provider into its per-cloud storage class.
                    "labels": {"workload-class": "database"},
                },
                "spec": {
                    "serviceName": FLOW_DB_SERVICE_NAME,
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": FLOW_DB_SERVICE_NAME}},
                    "template": {
                        "metadata": {"labels": {"app": FLOW_DB_SERVICE_NAME}},
                        "spec": {
                            "nodeSelector": controlPoolNodeSelector(),
                            # Kubernetes defaults these to 300s, tuned for
                            # stateless pods where a needless eviction is cheap.
                            # A database on an unreachable node is already down,
                            # so waiting five minutes to start recovering helps
                            # nobody. 120s stays well clear of transient
                            # control-plane blips: the node is only marked
                            # unreachable ~40s after its last heartbeat, so this
                            # is ~160s of genuine silence before eviction.
                            "tolerations": [
                                {
                                    "key": "node.kubernetes.io/unreachable",
                                    "operator": "Exists",
                                    "effect": "NoExecute",
                                    "tolerationSeconds": FLOW_DB_EVICTION_TOLERATION_SECONDS,
                                },
                                {
                                    "key": "node.kubernetes.io/not-ready",
                                    "operator": "Exists",
                                    "effect": "NoExecute",
                                    "tolerationSeconds": FLOW_DB_EVICTION_TOLERATION_SECONDS,
                                },
                            ],
                            "containers": [
                                {
                                    "name": FLOW_DB_SERVICE_NAME,
                                    "image": image,
                                    "imagePullPolicy": "IfNotPresent",
                                    "args": [
                                        "-c", f"shared_buffers={self.shared_buffers}",
                                        "-c", "max_connections=200",
                                    ],
                                    "env": [
                                        {"name": "POSTGRES_USER", "value": FLOW_DB_USER},
                                        {"name": "POSTGRES_DB", "value": FLOW_DB_NAME},
                                        # No password: the database is reachable
                                        # only from inside the cluster network,
                                        # matching what the CockroachDB fixture
                                        # it replaces did.
                                        {"name": "POSTGRES_HOST_AUTH_METHOD", "value": "trust"},
                                        # The mount root is owned by the volume,
                                        # so initdb needs its own subdirectory.
                                        {"name": "PGDATA", "value": "/var/lib/postgresql/data/pgdata"},
                                    ],
                                    "ports": [
                                        {"name": "sql", "containerPort": FLOW_DB_PORT}
                                    ],
                                    "readinessProbe": {
                                        "tcpSocket": {"port": "sql"},
                                        "initialDelaySeconds": 5,
                                        "periodSeconds": 3,
                                        "failureThreshold": 40,
                                    },
                                    "resources": _shapeResources(ctx, "flowDb"),
                                    "volumeMounts": [
                                        {
                                            "name": "data",
                                            "mountPath": "/var/lib/postgresql/data",
                                        }
                                    ],
                                }
                            ]
                        },
                    },
                    "volumeClaimTemplates": [
                        {
                            "metadata": {"name": "data"},
                            "spec": {
                                "accessModes": ["ReadWriteOnce"],
                                "resources": {
                                    "requests": {"storage": self.storage_size}
                                },
                            },
                        }
                    ],
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                # Named for the read-write endpoint the high-availability
                # profile publishes, so enabling it later is not a migration
                # for every existing cluster.
                "metadata": {"name": FLOW_DB_SERVICE_NAME},
                "spec": {
                    "selector": {"app": FLOW_DB_SERVICE_NAME},
                    "ports": [
                        {"name": "sql", "port": FLOW_DB_PORT, "targetPort": "sql"}
                    ],
                },
            },
            {
                "apiVersion": "policy/v1",
                "kind": "PodDisruptionBudget",
                "metadata": {"name": f"{FLOW_DB_SERVICE_NAME}-pdb"},
                "spec": {
                    # Without this, node auto-upgrade drains the database
                    # whenever it likes.
                    "minAvailable": 1,
                    "selector": {"matchLabels": {"app": FLOW_DB_SERVICE_NAME}},
                },
            },
        ]

    def _buildHaResources(self, ctx: BuildContext) -> list[K8sResource]:
        """A CloudNativePG cluster: synchronous replication and PITR.

        Three instances rather than two. With two, synchronous replication
        stalls every write whenever the single standby lags; with three and a
        quorum of ANY 1 the cluster tolerates one slow or absent replica while
        still guaranteeing RPO 0.

        Failover is the operator's job. A hand-rolled promotion script is where
        split-brain and fencing bugs live, and this ships into customer
        clusters.
        """
        image = str(ctx.config.get("images.flow_db_ha", FLOW_DB_HA_DEFAULT_IMAGE))
        archive_uri = str(
            ctx.config.get("flow_db.wal_archive_uri", self.wal_archive_uri)
        ).strip()

        self._validateHaShape()

        spec: dict = {
            "instances": int(self.ha_instances),
            "imageName": image,
            "primaryUpdateStrategy": "unsupervised",
            # Per instance, from the shape, as the single profile. Without
            # these the operator's defaults apply, which leaves scheduling and
            # the customer's bill unpredictable across three pods.
            "resources": _shapeResources(ctx, "flowDb"),
            "postgresql": {
                "parameters": {
                    "shared_buffers": self.shared_buffers,
                    "max_connections": "200",
                },
                # RPO 0 without letting one lagging replica stall writes.
                "synchronous": {"method": "any", "number": 1},
                # Every Flow DB client (the migrate and bootstrap Jobs, the
                # security database Jobs, Flow Server, the Security
                # Controller) connects as `postgres` with no password, as it
                # does to the single profile's `POSTGRES_HOST_AUTH_METHOD=trust`
                # server. CloudNativePG places this rule ahead of its default
                # password rule; without it every client is refused
                # ("password authentication failed for user postgres") and a
                # `standard` cluster never deploys. Reachability is what the
                # control namespace's NetworkPolicy allows, as on the single
                # profile; real credentials are the control-plane hardening
                # design's.
                "pg_hba": [_FLOW_DB_HA_TRUST_RULE],
            },
            "bootstrap": {
                "initdb": {"database": FLOW_DB_NAME, "owner": FLOW_DB_USER}
            },
            "storage": {"size": self.storage_size},
            "affinity": {
                # Replicas on one node buy nothing.
                "topologyKey": "topology.kubernetes.io/zone",
                "enablePodAntiAffinity": True,
                # A control-plane workload: its instances run on control nodes.
                "nodeSelector": controlPoolNodeSelector(),
            },
        }

        if archive_uri:
            # Point-in-time recovery exists only in this profile; the single
            # profile is explicitly disposable.
            spec["backup"] = {
                "barmanObjectStore": {
                    "destinationPath": archive_uri,
                    "wal": {"compression": "gzip"},
                },
                "retentionPolicy": "30d",
            }

        return [
            {
                "apiVersion": "postgresql.cnpg.io/v1",
                "kind": "Cluster",
                "metadata": {
                    "name": _CNPG_CLUSTER_NAME,
                    "labels": {"workload-class": "database"},
                },
                "spec": spec,
            }
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@functools.cache
def _vendoredCnpgOperatorDocuments() -> tuple[str, ...]:
    """The vendored CloudNativePG manifest's objects, each as canonical JSON.

    Parsed once per process (the file is over a megabyte) and handed out as
    JSON text so every caller gets its own fresh objects to patch. Read through
    runfiles, never a path relative to the working directory.

    PyYAML is imported here rather than at module scope: the render path's
    import graph is otherwise standard library only, and many targets import
    this module without ever rendering an `ha` cluster, so they need no PyPI
    at all. A target that renders an `ha` cluster on a provider declaring the
    `cnpg-operator` capability needs PyYAML in its own lock;
    `cluster_manifest_builder_requirements.txt` carries it for those locks.
    """
    import yaml

    runfiles = Runfiles.Create()
    path = runfiles.Rlocation(CNPG_OPERATOR_MANIFEST_RUNFILES_PATH) if runfiles is not None else None
    if not path:
        raise FileNotFoundError(
            f"{CNPG_OPERATOR_MANIFEST_RUNFILES_PATH} is not in the runfiles; "
            "depend on //lumecode/actgraph/cluster:cluster_manifest_builder_lib"
        )
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    with open(path, encoding="utf-8") as handle:
        documents = [document for document in yaml.load_all(handle, Loader=loader) if document]
    for document in documents:
        if not isinstance(document, dict) or not document.get("kind"):
            raise ValueError(f"{path}: every document must be a Kubernetes object, got {document!r}")
    return tuple(json.dumps(document, sort_keys=True) for document in documents)


def loadVendoredCnpgOperatorManifest() -> list[K8sResource]:
    """The vendored CloudNativePG manifest exactly as published, as objects."""
    return [json.loads(document) for document in _vendoredCnpgOperatorDocuments()]


def cnpgOperatorDeploymentPatch(
    deployment: K8sResource, *, image: str = CNPG_OPERATOR_IMAGE_DIGEST_REF
) -> None:
    """Edit the operator Deployment in place: the one place it is changed.

    Runs the operator (and bootstraps its instance Pods) from `image`, by
    default the digest the vendored tag resolved to, pulled only when absent,
    and on control nodes:
    it is a control-plane workload the core installs, so it requires the
    control-pool node selector (CLUSTER_SHAPES_DESIGN.md sections 3.4 and 6.1).
    """
    pod_spec = deployment["spec"]["template"]["spec"]
    requireControlPool(pod_spec)
    containers = [
        container
        for container in pod_spec.get("containers", [])
        if container.get("name") == _CNPG_OPERATOR_CONTAINER_NAME
    ]
    if len(containers) != 1:
        raise ValueError(
            f"deployment/{CNPG_OPERATOR_DEPLOYMENT_NAME} must have one container named "
            f"{_CNPG_OPERATOR_CONTAINER_NAME!r}; the vendored manifest changed shape"
        )
    container = containers[0]
    if container.get("image") != CNPG_OPERATOR_IMAGE_TAG_REF:
        raise ValueError(
            f"deployment/{CNPG_OPERATOR_DEPLOYMENT_NAME} runs {container.get('image')!r}, "
            f"not {CNPG_OPERATOR_IMAGE_TAG_REF!r}; update the pinned digest with the manifest"
        )
    container["image"] = image
    container["imagePullPolicy"] = "IfNotPresent"
    for env in container.get("env", []):
        if env.get("name") == _CNPG_OPERATOR_IMAGE_ENV and env.get("value") == CNPG_OPERATOR_IMAGE_TAG_REF:
            env["value"] = image


@dataclass(frozen=True)
class CnpgOperatorComponent:
    """The CloudNativePG operator, installed as a deploy-plan step (shapes §3.4).

    Renders CloudNativePG's upstream release manifest, checked in under
    `third_party_manifests/cnpg/`, with only `cnpgOperatorDeploymentPatch`'s
    edits. Applied into `cnpg-system` with server-side apply, because the
    CloudNativePG CRDs exceed the `last-applied-configuration` annotation
    client-side apply writes; ready when the operator Deployment has rolled
    out. Its webhooks are `failurePolicy: Fail`; until the API server can call
    them, applying `flow-db`'s `Cluster` fails with `failed calling webhook`,
    which the plan executor retries (`DeploymentPlanExecutor`,
    `webhook_wait_seconds`).
    """

    def componentId(self) -> str:
        return CNPG_OPERATOR_COMPONENT_ID

    def dependencies(self) -> tuple[str, ...]:
        return ()

    def requiredCapabilities(self) -> tuple[str, ...]:
        return (CNPG_OPERATOR_CAPABILITY,)

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name=CNPG_OPERATOR_DEPLOYMENT_NAME,
                    timeout_seconds=300,
                    resource_namespace=_CNPG_OPERATOR_NAMESPACE,
                ),
            ),
            namespace=_CNPG_OPERATOR_NAMESPACE,
            server_side_apply=True,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(ctx.config.get("images.cnpg_operator", CNPG_OPERATOR_IMAGE_DIGEST_REF))
        resources = loadVendoredCnpgOperatorManifest()
        deployments = [
            resource
            for resource in resources
            if resource.get("kind") == "Deployment"
            and resource.get("metadata", {}).get("name") == CNPG_OPERATOR_DEPLOYMENT_NAME
        ]
        if len(deployments) != 1:
            raise ValueError(
                f"the vendored CloudNativePG manifest must hold one deployment/{CNPG_OPERATOR_DEPLOYMENT_NAME}"
            )
        cnpgOperatorDeploymentPatch(deployments[0], image=image)
        return resources

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class FlowDbMigrationComponent:
    """Apply flow's migrations to the running PostgreSQL StatefulSet.

    A one-shot Job from an image carrying atlas and the migration directory --
    no database engine. Atlas' revision table makes this idempotent, which a
    persistent volume requires: migrations must be safe to re-apply on every
    upgrade, not only at first boot.
    """

    def componentId(self) -> str:
        return "flow-db-migrate"

    def dependencies(self) -> tuple[str, ...]:
        return ("flow-db", "runtime-config")

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="job_complete",
                    resource_kind="Job",
                    resource_name="flow-db-migrate",
                    timeout_seconds=600,
                ),
            )
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(
            ctx.config.get(
                "images.flow_db_migration_runner",
                _imageRef(
                    ctx,
                    image_path="lumecode-crdb-schemas-flow-flow_migration_runner_oci_image",
                ),
            )
        )
        return [
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": "flow-db-migrate"},
                "spec": {
                    "backoffLimit": 10,
                    "template": {
                        "metadata": {"labels": {"app": "flow-db-migrate"}},
                        "spec": {
                            "nodeSelector": controlPoolNodeSelector(),
                            "restartPolicy": "OnFailure",
                            "containers": [
                                {
                                    "name": "migrate",
                                    "image": image,
                                    "imagePullPolicy": "Always",
                                    # Reads DATABASE_URL_BOOTSTRAP.
                                    "envFrom": [
                                        {"configMapRef": {"name": "lumeflow-runtime-config"}}
                                    ],
                                }
                            ],
                        },
                    },
                },
            }
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class FlowDbBootstrapComponent:
    def componentId(self) -> str:
        return "flow-db-bootstrap"

    def dependencies(self) -> tuple[str, ...]:
        # After migrations: the row it inserts needs tab_clusters to exist.
        return ("flow-db-migrate", "runtime-config")

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="job_complete",
                    resource_kind="Job",
                    resource_name="flow-db-bootstrap-cluster",
                    timeout_seconds=300,
                ),
            )
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        cluster_id = ctx.cluster_id.strip() if ctx.cluster_id.strip() else _DEFAULT_CLUSTER_ID
        cluster_name = ctx.cluster_name.strip() if ctx.cluster_name.strip() else _DEFAULT_CLUSTER_NAME
        command = "\n".join(
            [
                "set -eu",
                "",
                "ready=0",
                "for i in $(seq 1 120); do",
                "  if psql \"${DATABASE_URL_BOOTSTRAP}\" -v ON_ERROR_STOP=1 -c \"SELECT 1;\" >/dev/null 2>&1; then",
                "    ready=1",
                "    break",
                "  fi",
                "  echo \"waiting for SQL readiness... attempt ${i}/120\"",
                "  sleep 1",
                "done",
                "if [ \"${ready}\" -ne 1 ]; then",
                "  echo \"database never became ready\"",
                "  exit 1",
                "fi",
                "",
                "psql \"${DATABASE_URL_BOOTSTRAP}\" -v ON_ERROR_STOP=1 -c \\",
                f"  \"INSERT INTO tab_clusters (id, name) VALUES ('{cluster_id}', '{cluster_name}') ON CONFLICT (id) DO NOTHING;\"",
                "",
                "psql \"${DATABASE_URL_BOOTSTRAP}\" -v ON_ERROR_STOP=1 -c \\",
                f"  \"SELECT id, name FROM tab_clusters WHERE id = '{cluster_id}';\"",
            ]
        )
        return [
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": "flow-db-bootstrap-cluster"},
                "spec": {
                    "backoffLimit": 10,
                    "template": {
                        "metadata": {"labels": {"app": "flow-db-bootstrap-cluster"}},
                        "spec": {
                            "nodeSelector": controlPoolNodeSelector(),
                            "restartPolicy": "OnFailure",
                            "containers": [
                                {
                                    "name": "bootstrap-cluster",
                                    "image": str(ctx.config.get("images.flow_db", _POSTGRES_IMAGE)),
                                    "imagePullPolicy": "Always",
                                    "envFrom": [{"configMapRef": {"name": "lumeflow-runtime-config"}}],
                                    "command": ["/bin/sh", "-c", command],
                                }
                            ],
                        },
                    },
                },
            }
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class SecurityDbCreateComponent:
    """Create the Security Controller's database on the flow PostgreSQL instance.

    `CREATE DATABASE` cannot run inside a transaction and has no `IF NOT
    EXISTS`, so the Job checks `pg_database` first. That makes it idempotent,
    which matters because the deploy path recreates and re-runs every Job on
    every deploy.

    Identical on both flow-db profiles: the plain StatefulSet and the
    CloudNativePG cluster both answer on `flow-db-rw:5432` as the `postgres`
    superuser once `flow-db` is ready.
    """

    def componentId(self) -> str:
        return SECURITY_DB_CREATE_JOB_NAME

    def dependencies(self) -> tuple[str, ...]:
        # The flow database only has to be *serving*; this Job creates a
        # separate database and does not touch flow's schema, so it does not
        # wait on flow-db-migrate.
        return ("flow-db", "runtime-config")

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="job_complete",
                    resource_kind="Job",
                    resource_name=SECURITY_DB_CREATE_JOB_NAME,
                    timeout_seconds=300,
                ),
            )
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        _ = ctx
        command = "\n".join(
            [
                "set -eu",
                "",
                "ready=0",
                "for i in $(seq 1 120); do",
                "  if psql \"${DATABASE_URL_BOOTSTRAP}\" -v ON_ERROR_STOP=1 -c \"SELECT 1;\" >/dev/null 2>&1; then",
                "    ready=1",
                "    break",
                "  fi",
                "  echo \"waiting for SQL readiness... attempt ${i}/120\"",
                "  sleep 1",
                "done",
                "if [ \"${ready}\" -ne 1 ]; then",
                "  echo \"database never became ready\"",
                "  exit 1",
                "fi",
                "",
                # The connection URL is flow's on purpose: the server is up
                # when flow answers, and the database being created does not
                # exist yet to connect to.
                "psql \"${DATABASE_URL_BOOTSTRAP}\" -v ON_ERROR_STOP=1 -tAc \\",
                f"  \"SELECT 1 FROM pg_database WHERE datname = '{SECURITY_DB_NAME}'\" | grep -q 1 \\",
                "  || psql \"${DATABASE_URL_BOOTSTRAP}\" -v ON_ERROR_STOP=1 -c \\",
                f"  'CREATE DATABASE {SECURITY_DB_NAME};'",
            ]
        )
        return [
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": SECURITY_DB_CREATE_JOB_NAME},
                "spec": {
                    "backoffLimit": 10,
                    "template": {
                        "metadata": {"labels": {"app": SECURITY_DB_CREATE_JOB_NAME}},
                        "spec": {
                            "nodeSelector": controlPoolNodeSelector(),
                            "restartPolicy": "OnFailure",
                            "containers": [
                                {
                                    "name": "create-security-db",
                                    "image": str(ctx.config.get("images.flow_db", _POSTGRES_IMAGE)),
                                    "imagePullPolicy": "Always",
                                    "envFrom": [{"configMapRef": {"name": "lumeflow-runtime-config"}}],
                                    "command": ["/bin/sh", "-c", command],
                                }
                            ],
                        },
                    },
                },
            }
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class SecurityDbMigrationComponent:
    """Apply the security schema's migrations to the Security database.

    The same one-shot atlas image pattern as flow's migration Job; only the
    schema and the URL environment variable differ. Atlas' revision table makes
    re-application on every deploy a no-op.
    """

    def componentId(self) -> str:
        return SECURITY_DB_MIGRATE_JOB_NAME

    def dependencies(self) -> tuple[str, ...]:
        return (SECURITY_DB_CREATE_JOB_NAME, "runtime-config")

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="job_complete",
                    resource_kind="Job",
                    resource_name=SECURITY_DB_MIGRATE_JOB_NAME,
                    timeout_seconds=600,
                ),
            )
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(
            ctx.config.get(
                "images.security_db_migration_runner",
                _imageRef(
                    ctx,
                    image_path=(
                        "lumecode-crdb-schemas-security_controller-"
                        "security_controller_migration_runner_oci_image"
                    ),
                ),
            )
        )
        return [
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": SECURITY_DB_MIGRATE_JOB_NAME},
                "spec": {
                    "backoffLimit": 10,
                    "template": {
                        "metadata": {"labels": {"app": SECURITY_DB_MIGRATE_JOB_NAME}},
                        "spec": {
                            "nodeSelector": controlPoolNodeSelector(),
                            "restartPolicy": "OnFailure",
                            "containers": [
                                {
                                    "name": "migrate",
                                    "image": image,
                                    "imagePullPolicy": "Always",
                                    # Reads SECURITY_DATABASE_URL_BOOTSTRAP,
                                    # the url_env the runner image was built
                                    # with.
                                    "envFrom": [
                                        {"configMapRef": {"name": "lumeflow-runtime-config"}}
                                    ],
                                }
                            ],
                        },
                    },
                },
            }
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


def _trustMaterialHash(trustConfigMap: K8sResource) -> str:
    """A digest of the trust ConfigMap's value, for the pod-template annotation.

    Taken over the rendered ConfigMap's one key, `sim-anchors.pem`, so it
    changes exactly when the anchors do. Length-framed per key, and over the
    keys in a fixed order, so the framing stays sound should a key ever be
    added. Public material only -- an issuer's public keys -- so the digest
    reveals nothing that the ConfigMap does not already.
    """
    data = dict(trustConfigMap.get("data", {}))
    digest = hashlib.sha256()
    for key in (SECURITY_CONTROLLER_SIM_ANCHORS_KEY,):
        value = str(data.get(key, "")).encode("utf-8")
        digest.update(f"{key}:{len(value)}:".encode("utf-8"))
        digest.update(value)
    return digest.hexdigest()


@dataclass(frozen=True)
class FakeIdentityAuthorityComponent:
    """The fake identity authority pod. Security Controller design §8.7.

    In a `fake`-mode cluster this one Deployment stands in for the one identity
    backend the Security Controller calls: the Service Identity Manager
    frontend it enrolls against. It mints no capability tokens -- `fake`-mode
    jobs are admitted with the fixed per-cluster token `lumectl` provisions at
    deploy (Security Controller design §8.7). It is the default because a
    self-hosted or local cluster has no such backend to call, and the honest
    alternative -- a Security Controller pointed at nothing -- is a cluster
    that deploys and then admits no job.

    It holds no state worth keeping (enrollment idempotency and the
    bootstrap-scope rule, in memory) and so runs as a single replica with
    `Recreate`: two of them would answer enrollment from two different
    memories, and the Security Controller re-enrolls after a restart anyway.
    Its *identity* is not in memory -- its one signing key, `root.key`, is a
    file from the `fake-identity-authority-keys` Secret, so a restarted pod
    still verifies against the anchors the cluster pinned at deploy.

    Its NetworkPolicy is not rendered here. The control namespace is
    default-deny for ingress, and `ControlNamespaceNetworkPolicyComponent`
    renders both `control-default-deny-ingress` and this Deployment's
    `fake-identity-authority-ingress`, which admits only the Security
    Controller.
    """

    def componentId(self) -> str:
        return FAKE_IDENTITY_AUTHORITY_COMPONENT_ID

    def dependencies(self) -> tuple[str, ...]:
        return ("runtime-config",)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name=FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,
                    timeout_seconds=300,
                ),
            ),
            stabilization_seconds=5,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(
            ctx.config.get(
                "images.fake_identity_authority",
                _imageRef(ctx, image_path=FAKE_IDENTITY_AUTHORITY_IMAGE_PATH),
            )
        )
        cluster_id = ctx.cluster_id.strip() or _DEFAULT_CLUSTER_ID
        organization_id = (
            str(ctx.config.get("cluster.organization_id", "")).strip()
            or DEFAULT_ORGANIZATION_ID
        )
        probe = {
            "httpGet": {
                "path": FAKE_IDENTITY_AUTHORITY_HEALTH_PATH,
                "port": FAKE_IDENTITY_AUTHORITY_PORT,
            }
        }
        args = [
            f"--bind=tcp://0.0.0.0:{FAKE_IDENTITY_AUTHORITY_PORT}",
            f"--root-key-path={FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH}/"
            f"{FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE}",
            f"--cluster-id={cluster_id}",
            f"--organization-id={organization_id}",
        ]
        # The constant, not configuration: `buildCluster` resolves the
        # Security Controller's token environment to this same fake set in
        # `fake` mode, so the Security Controller rendered beside this pod
        # mints the one `iss` and `aud` it accepts (SIM design §5; SC design
        # §8.7; unified design §4.5). The authority reads these three.
        tokenEnvEntries = _tokenEnvEntries(
            FAKE_TOKEN_ENV,
            names=(SIM_ISSUER_ENV, ORDINARY_AUDIENCE_ENV, SERVICES_AUDIENCE_ENV),
        )
        return [
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": FAKE_IDENTITY_AUTHORITY_COMPONENT_ID},
                "spec": {
                    "replicas": 1,
                    "strategy": {"type": "Recreate"},
                    "selector": {
                        "matchLabels": {"app": FAKE_IDENTITY_AUTHORITY_COMPONENT_ID}
                    },
                    "template": {
                        "metadata": {
                            "labels": {"app": FAKE_IDENTITY_AUTHORITY_COMPONENT_ID},
                            "annotations": _deployRevisionAnnotations(ctx),
                        },
                        "spec": {
                            "nodeSelector": controlPoolNodeSelector(),
                            "containers": [
                                {
                                    "name": FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,
                                    "image": image,
                                    "imagePullPolicy": "Always",
                                    "env": [_logLevelEnvEntry(), *tokenEnvEntries],
                                    "args": args,
                                    "ports": [
                                        {
                                            "name": FAKE_IDENTITY_AUTHORITY_PORT_NAME,
                                            "containerPort": FAKE_IDENTITY_AUTHORITY_PORT,
                                        }
                                    ],
                                    "readinessProbe": {
                                        **probe,
                                        "initialDelaySeconds": 5,
                                        "periodSeconds": 5,
                                    },
                                    "livenessProbe": {
                                        **probe,
                                        "initialDelaySeconds": 15,
                                        "periodSeconds": 10,
                                    },
                                    "volumeMounts": [
                                        {
                                            "name": FAKE_IDENTITY_AUTHORITY_KEYS_VOLUME_NAME,
                                            "mountPath": FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH,
                                            "readOnly": True,
                                        }
                                    ],
                                    "resources": {
                                        "requests": dict(FAKE_IDENTITY_AUTHORITY_RESOURCES["requests"]),
                                        "limits": dict(FAKE_IDENTITY_AUTHORITY_RESOURCES["limits"]),
                                    },
                                }
                            ],
                            "volumes": [
                                {
                                    "name": FAKE_IDENTITY_AUTHORITY_KEYS_VOLUME_NAME,
                                    "secret": {
                                        "secretName": FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME
                                    },
                                }
                            ],
                        },
                    },
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": FAKE_IDENTITY_AUTHORITY_SERVICE_NAME},
                "spec": _fakeIdentityAuthorityServiceSpec(),
            },
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class SecurityControllerComponent:
    """The Security Controller Deployment. Security Controller design §3, §8.1.

    It holds the cluster's own operational identity: on start it generates an
    operational key, enrolls with the Service Identity Manager using the
    bootstrap token from the mounted Secret, and stores the returned
    certificate in the Security database. It serves health and nothing else
    today, so it gets no Service.

    The pod template carries a hash of the bootstrap token as an annotation.
    That is what makes a replaced Secret reach a running process: the Secret
    itself is applied out of band by the deploy orchestrator, and a Deployment
    whose template never changes would keep the old token mounted in the
    running pod indefinitely. The hash is not a secret and the token itself
    never appears here -- this manifest is written to disk.
    """

    #: Which identity authority this cluster was deployed with (§8.7). It
    #: changes exactly one thing here -- whether the fake authority is a
    #: dependency -- because nothing else about this component differs between
    #: the modes; only the endpoint and the anchors do, and both arrive as
    #: configuration. The default is `lumesof` rather than the cluster-level
    #: default of `fake`: a bare `SecurityControllerComponent()` must not
    #: declare a dependency on a component the caller never registered.
    service_identity_authority: str = SERVICE_IDENTITY_AUTHORITY_LUMESOF

    def componentId(self) -> str:
        return SECURITY_CONTROLLER_COMPONENT_ID

    def dependencies(self) -> tuple[str, ...]:
        base = (SECURITY_DB_MIGRATE_JOB_NAME, "runtime-config")
        if self.service_identity_authority == SERVICE_IDENTITY_AUTHORITY_FAKE:
            # So the deployment plan starts the authority before the process
            # that enrolls against it. Enrollment retries, so this is not
            # correctness -- it is the difference between a deploy that comes up
            # and one that spends its rollout window failing to connect.
            return base + (FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,)
        return base

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name=SECURITY_CONTROLLER_COMPONENT_ID,
                    timeout_seconds=600,
                ),
            ),
            stabilization_seconds=10,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(
            ctx.config.get(
                "images.security_controller",
                _imageRef(
                    ctx,
                    image_path=(
                        "lumecode-lumeflow-security_controller-"
                        "security_controller_oci_image"
                    ),
                ),
            )
        )
        # TLS is never negotiated on this port: it carries health checks from
        # the kubelet only, and a gRPC probe cannot present a client
        # certificate. `_grpcProbes` in its non-TLS form is what produces
        # `grpc:` probes rather than a bare TCP connect.
        readinessProbe, livenessProbe = _grpcProbes(
            port=SECURITY_CONTROLLER_HEALTH_PORT, tlsEnabled=False
        )
        bootstrapHash = str(ctx.config.get("security_controller.bootstrap_hash", ""))
        trustConfigMap = self._buildTrustConfigMap(ctx)
        # Hashed from the rendered ConfigMap rather than from the config keys,
        # so the digest is of exactly the bytes the pod will mount. Reading the
        # keys a second time here would let the two drift.
        trustHash = _trustMaterialHash(trustConfigMap)
        # The name is fixed on every cluster, and with it the flag, the
        # ClusterRole `secrets` rules and the control-namespace Role: Cluster
        # Manager attaches registries at run time to any cluster, so the pull
        # Secret the controller composes must be writable whatever registry
        # the cluster was deployed from (design §8.2). Only the control-plane
        # accounts' own `imagePullSecrets` keep the `gcr` condition, because
        # the deploy writes `gar-pull` only then.
        imagePullSecretName = OPERATOR_IMAGE_PULL_SECRET_NAME
        imagePullSecrets = _operatorImagePullSecrets(ctx)
        args = [
            f"--cluster-id={ctx.cluster_id}",
            "--sim-api-base-url="
            f"{str(ctx.config.get('sim_api.base_url', ''))}",
            "--health-bind="
            f"tcp://0.0.0.0:{SECURITY_CONTROLLER_HEALTH_PORT}",
            f"--trust-dir={SECURITY_CONTROLLER_TRUST_MOUNT_PATH}",
            # Explicit, and not the downward API. The binary defaults this to
            # `POD_NAMESPACE` and then to the literal "actgraph", and a deploy
            # may render into any namespace -- so it once read the pull Secret
            # from a namespace it was not deployed into, a 403 on every copy
            # and every admission ending in objects that never go ready. The
            # value is known here, at render time, so passing it as a flag both
            # fixes that and makes it assertable off the rendered argv: the
            # interface test parses these args and compares the result with the
            # namespace of the objects rendered beside them.
            f"--control-namespace="
            f"{_resolveControlNamespace(control_namespace='', ctx=ctx)}",
        ]
        args.append(f"--image-pull-secret-name={imagePullSecretName}")
        # Where the Security Controller pulls the origin certificate from
        # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 7). Only when set: the
        # binary learns the flag in #7977, and an unknown flag
        # stops it in argparse.
        clusterManagerApiBaseUrl = str(ctx.config.get("cluster_manager_api.base_url", "")).strip()
        if clusterManagerApiBaseUrl:
            args.append(f"--cluster-manager-api-base-url={clusterManagerApiBaseUrl}")
        # The environment domain the origin hostname is derived under (design
        # section 6.1); with it the Security Controller starts its origin
        # certificate pull, without it the pull stays off. Only when set, as
        # the base URL above: Cluster Manager renders its own value for every
        # cluster, private ones included, whose pull then gets the definitive
        # refusal and keeps the origin Secret empty (design section 6.4).
        originEnvironmentDomain = str(ctx.config.get(ORIGIN_ENVIRONMENT_DOMAIN_CONFIG_KEY, "")).strip()
        if originEnvironmentDomain:
            args.append(f"--origin-environment-domain={originEnvironmentDomain}")
        # The LORe entry's key in the pull Secret the controller composes
        # (design §8.3 "The LORe entry"). Set at deploy: in `fake` mode
        # `lumectl` renders it from `oci_registry.lore_host` (design §8.7), in
        # `lumesof` mode Cluster Manager supplies the same key through the
        # deploy config. Empty means no LORe entry, and the flag is omitted.
        loreRegistryHost = str(ctx.config.get("oci_registry.lore_host", "")).strip()
        if loreRegistryHost:
            args.append(f"--lore-registry-host={loreRegistryHost}")
        # The capability key source, the one thing about this component that
        # differs between the modes beyond its dependency, and exactly one of
        # two flags (design §8.6, §8.7; the binary refuses both and neither).
        # In `lumesof` mode the binary discovers the Capability Token
        # Service's verification keys from `--cts-base-url`, and neither the
        # fixed-token mount nor its flag is rendered, so it accepts no fixed
        # token there whatever is present in the namespace. In `fake` mode
        # there is no Capability Token Service to verify a JWT against, so
        # admission runs off the fixed cluster token this Secret carries, and
        # no `--cts-base-url` is rendered.
        fakeCapabilityToken = (
            self.service_identity_authority == SERVICE_IDENTITY_AUTHORITY_FAKE
        )
        extraVolumes: list[dict] = []
        extraMounts: list[dict] = []
        # The wrapping key's source (design §5.1). Rendered only for
        # `dedicated`, as `--cluster-manager-api-base-url` is only when set: an
        # image older than the flag exits in argparse on it, and Cluster
        # Manager renders against whatever release a cluster runs. Its absence
        # means `bootstrap`, the binary's fixed default, never inferred from
        # which Secrets exist. `dedicated` mounts the immutable Secret the
        # deploy created before this Deployment, here and in no other container.
        wrappingKeySource = str(
            ctx.config.get(
                SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY,
                SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP,
            )
        ).strip()
        if wrappingKeySource not in (
            SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP,
            SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED,
        ):
            raise ValueError(
                f"{SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY} must be "
                f"{SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED!r} or "
                f"{SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP!r}; got {wrappingKeySource!r}"
            )
        if wrappingKeySource == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED:
            args.append(f"--wrapping-key-source={wrappingKeySource}")
            args.append(f"--wrapping-key-secret-dir={SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH}")
            extraMounts.append(
                {
                    "name": SECURITY_CONTROLLER_WRAPPING_KEY_VOLUME_NAME,
                    "mountPath": SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH,
                    "readOnly": True,
                }
            )
            extraVolumes.append(
                {
                    "name": SECURITY_CONTROLLER_WRAPPING_KEY_VOLUME_NAME,
                    "secret": {"secretName": SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME},
                }
            )
        if not fakeCapabilityToken:
            args.append(
                f"--cts-base-url={str(ctx.config.get('cts_api.base_url', ''))}"
            )
        if fakeCapabilityToken:
            args.append(
                f"--fake-capability-token-path="
                f"{SECURITY_CONTROLLER_FAKE_TOKEN_MOUNT_PATH}/"
                f"{SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY}"
            )
            extraMounts.append(
                {
                    "name": SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME,
                    "mountPath": SECURITY_CONTROLLER_FAKE_TOKEN_MOUNT_PATH,
                    "readOnly": True,
                }
            )
            extraVolumes.append(
                {
                    "name": SECURITY_CONTROLLER_FAKE_TOKEN_VOLUME_NAME,
                    "secret": {
                        "secretName": SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME
                    },
                }
            )
        return [
            # First in the list, and therefore first in the applied manifest: a
            # Deployment whose ConfigMap volume names an object that does not
            # exist yet leaves the pod stuck in ContainerCreating.
            trustConfigMap,
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": SECURITY_CONTROLLER_COMPONENT_ID},
                "spec": {
                    "replicas": 1,
                    # Recreate, not the RollingUpdate default. Enrollment and
                    # certificate renewal are single-writer state machines over
                    # the Security database: a rolling update starts the new pod
                    # before the old one exits, and for that window two
                    # processes drive the same rows. `replicas: 1` alone does
                    # not prevent it -- the surge replica is what the default
                    # strategy adds.
                    "strategy": {"type": "Recreate"},
                    "selector": {
                        "matchLabels": {"app": SECURITY_CONTROLLER_COMPONENT_ID}
                    },
                    "template": {
                        "metadata": {
                            "labels": {"app": SECURITY_CONTROLLER_COMPONENT_ID},
                            "annotations": {
                                SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION: bootstrapHash,
                                SECURITY_CONTROLLER_TRUST_HASH_ANNOTATION: trustHash,
                                **_deployRevisionAnnotations(ctx),
                            },
                        },
                        "spec": {
                            "nodeSelector": controlPoolNodeSelector(),
                            # Unlike an operator Pod, the Security Controller
                            # must call the Kubernetes API -- it creates identity
                            # namespaces, ServiceAccounts, RoleBindings and
                            # NetworkPolicies, and reviews projected tokens -- so
                            # it names an account of its own with the token
                            # mounted rather than running as a hardened default.
                            "serviceAccountName": SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
                            # The account this Pod names is its own, so the
                            # `default` account the deploy patches with the pull
                            # Secret does not cover it. Both carry it, as
                            # Executor Control's do.
                            **(
                                {
                                    "imagePullSecrets": [
                                        dict(entry) for entry in imagePullSecrets
                                    ]
                                }
                                if imagePullSecrets
                                else {}
                            ),
                            "containers": [
                                {
                                    "name": SECURITY_CONTROLLER_COMPONENT_ID,
                                    "image": image,
                                    "imagePullPolicy": "Always",
                                    # SECURITY_DATABASE_URL comes from here.
                                    "envFrom": [
                                        {
                                            "configMapRef": {
                                                "name": "lumeflow-runtime-config"
                                            }
                                        }
                                    ],
                                    # The token environment (unified design
                                    # §4.5; design §8.6 "Token configuration"):
                                    # SIM's and CTS's issuers and the three
                                    # audiences, the deploying environment's in
                                    # `lumesof` mode and the fake set in `fake`
                                    # mode, as `buildCluster` resolved them.
                                    "env": [
                                        _logLevelEnvEntry(),
                                        *_tokenEnvEntries(ctx.config.get(TOKEN_ENV_CONFIG_KEY)),
                                    ],
                                    "args": args,
                                    "ports": [
                                        {
                                            "name": "health",
                                            "containerPort": SECURITY_CONTROLLER_HEALTH_PORT,
                                        },
                                        # The API of §8.3. Declared on the
                                        # container so the Service's named
                                        # targetPort resolves; PR 11 makes the
                                        # process listen on it.
                                        {
                                            "name": SECURITY_CONTROLLER_API_PORT_NAME,
                                            "containerPort": SECURITY_CONTROLLER_API_PORT,
                                        },
                                    ],
                                    "readinessProbe": readinessProbe,
                                    "livenessProbe": livenessProbe,
                                    "volumeMounts": [
                                        {
                                            "name": SECURITY_CONTROLLER_BOOTSTRAP_VOLUME_NAME,
                                            "mountPath": SECURITY_CONTROLLER_BOOTSTRAP_MOUNT_PATH,
                                            "readOnly": True,
                                        },
                                        {
                                            "name": SECURITY_CONTROLLER_TRUST_VOLUME_NAME,
                                            "mountPath": SECURITY_CONTROLLER_TRUST_MOUNT_PATH,
                                            "readOnly": True,
                                        },
                                        *extraMounts,
                                    ],
                                    "resources": _shapeResources(ctx, "securityController"),
                                }
                            ],
                            "volumes": [
                                {
                                    "name": SECURITY_CONTROLLER_BOOTSTRAP_VOLUME_NAME,
                                    "secret": {
                                        "secretName": SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME
                                    },
                                },
                                {
                                    "name": SECURITY_CONTROLLER_TRUST_VOLUME_NAME,
                                    "configMap": {
                                        "name": SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME
                                    },
                                },
                                *extraVolumes,
                            ],
                        },
                    },
                },
            },
            self._buildServiceAccount(image_pull_secrets=imagePullSecrets),
            self._buildClusterRole(image_pull_secret_name=imagePullSecretName),
            self._buildClusterRoleBinding(ctx),
            *self._buildPullSecretReaderRole(
                ctx, image_pull_secret_name=imagePullSecretName
            ),
            self._buildService(),
            self._buildApiIngressPolicy(ctx),
        ]

    def _buildTrustConfigMap(self, ctx: BuildContext) -> K8sResource:
        """The `security-controller-trust` ConfigMap of design §8.6.

        One key and no others, `sim-anchors.pem`, named exactly as the
        binary's `trust.py` reads it, because a ConfigMap volume projects each
        key as a file of that name. The value is public verification material
        -- an issuer's public keys -- which is why it may render to disk here
        at all, unlike the bootstrap token the orchestrator pipes through
        stdin. The capability verification keys are discovered at runtime from
        the Capability Token Service, not provisioned here.

        The value is written verbatim. A PEM block is parsed byte for byte at
        the other end, and this manifest is the last place it could be
        reshaped without anyone noticing.
        """
        return {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME},
            "data": {
                SECURITY_CONTROLLER_SIM_ANCHORS_KEY: str(
                    ctx.config.get("security_controller.trust.sim_anchors_pem", "")
                ),
            },
        }

    def _buildServiceAccount(
        self, *, image_pull_secrets: list[dict[str, str]] | None = None
    ) -> K8sResource:
        account: K8sResource = {
            "apiVersion": "v1",
            "kind": "ServiceAccount",
            "metadata": {"name": SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME},
            # The one account in the cluster that is *meant* to hold a Kubernetes
            # API token: without it every namespace creation and every
            # TokenReview is a 401.
            "automountServiceAccountToken": True,
        }
        # Only when the deploy renders the Secret: it writes `gar-pull` only on
        # a `gcr` cluster, so naming it elsewhere names nothing.
        if image_pull_secrets:
            account["imagePullSecrets"] = [dict(entry) for entry in image_pull_secrets]
        return account

    def _buildClusterRole(self, *, image_pull_secret_name: str) -> K8sResource:
        """Exactly the rules of Security Controller design §8.2, and no others.

        A ClusterRole because identity namespaces do not exist when it is
        rendered, so the grant cannot be namespace-scoped. Every rule is here for
        one named call in §8.3, and the file's test asserts the rule set as a set
        so a widened verb cannot be added without the assertion changing.

        The `secrets` rules render on every cluster, whatever its registry:
        Cluster Manager attaches registries at run time to any cluster, and the
        controller writes the pull Secret it composes into each identity
        namespace (design section 8.2).

        **No cluster-wide `get` on Secrets is granted, ever.** Reading the
        deploy's source Secret is a namespaced Role in the control namespace
        (`_buildPullSecretReaderRole`), because cluster-wide
        `get secrets/<name>` next to the unrestricted `create secrets` this
        copy needs is an escalation: the controller could create a
        `kubernetes.io/service-account-token` Secret at that name in any
        namespace, annotated for any ServiceAccount, and read back the token
        the token controller populates it with. Design section 8.2 states what
        the remaining grant does and does not allow.
        """
        rules: list[dict[str, object]] = [
            {
                "apiGroups": [""],
                "resources": ["namespaces"],
                "verbs": ["get", "list", "create", "delete"],
            },
            {
                "apiGroups": [""],
                "resources": ["serviceaccounts"],
                # `patch` is here for one call, on every cluster: the pull
                # posture repair, which sets `imagePullSecrets` on an account
                # created before the cluster's pull Secret existed *and*
                # `automountServiceAccountToken: false` on the `default`
                # account Kubernetes creates with the flag unset. The second
                # half has nothing to do with a registry, so this verb is
                # needed on a public-registry cluster too. `update` would do it
                # and is strictly broader on the wire -- it replaces the whole
                # object, including the `secrets` list the token controller
                # maintains -- so the narrower verb is the one granted.
                "verbs": ["get", "list", "create", "patch", "delete"],
            },
            {
                "apiGroups": ["rbac.authorization.k8s.io"],
                "resources": ["rolebindings"],
                "verbs": ["get", "list", "create", "delete"],
            },
            {
                "apiGroups": ["networking.k8s.io"],
                "resources": ["networkpolicies"],
                "verbs": ["get", "list", "create", "delete"],
            },
            # The idle check of §8.3: removal of an identity is refused while
            # its namespace still holds a Deployment or a Pod. Reading them is
            # all it needs, and it holds no verb that could remove one.
            {
                "apiGroups": [""],
                "resources": ["pods"],
                "verbs": ["list"],
            },
            {
                "apiGroups": ["apps"],
                "resources": ["deployments"],
                "verbs": ["list"],
            },
            # Validating a pod's projected token, which is what the exchange
            # authenticates on.
            {
                "apiGroups": ["authentication.k8s.io"],
                "resources": ["tokenreviews"],
                "verbs": ["create"],
            },
            # Kubernetes refuses to create a RoleBinding unless the creator
            # either holds every permission the binding grants or holds `bind`
            # on the referenced role. The Security Controller deliberately
            # holds none of the executor's pod and deployment verbs, so it
            # takes `bind` -- restricted by name to the one role it binds, so
            # the grant cannot be turned on an arbitrary ClusterRole.
            {
                "apiGroups": ["rbac.authorization.k8s.io"],
                "resources": ["clusterroles"],
                "verbs": ["bind"],
                "resourceNames": [EXECUTOR_CONTROL_OPERATOR_ROLE_NAME],
            },
        ]
        rules.extend(
            [
                # Keeping the copy in an identity namespace in step with
                # the source. Name-scoped, so the controller cannot
                # overwrite a Secret at any other name. There is no `get`
                # and no `patch`: the copy is never read back (the
                # controller compares against a digest of the source it
                # last wrote), and `createOrReplaceSecret` replaces rather
                # than merges, which is `update`.
                {
                    "apiGroups": [""],
                    "resources": ["secrets"],
                    "verbs": ["update"],
                    "resourceNames": [image_pull_secret_name],
                },
                # `create` cannot be restricted by `resourceNames`:
                # Kubernetes evaluates that field against the name in the
                # request URL, and a create has none, so a name-scoped
                # create rule matches nothing and the copy would 403. It is
                # therefore a separate, unrestricted rule, and it is the
                # one grant here that is genuinely broader than the job:
                # the controller can create a Secret of any name and type
                # in any namespace. What it cannot do is read one back --
                # no rule above grants `get` on Secrets outside the control
                # namespace -- so planting a service-account-token Secret
                # harvests nothing. Design section 8.2 records the residual
                # risk and section 11 the hardening that would remove it.
                {
                    "apiGroups": [""],
                    "resources": ["secrets"],
                    "verbs": ["create"],
                },
            ]
        )
        return {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "ClusterRole",
            "metadata": {"name": SECURITY_CONTROLLER_CLUSTER_ROLE_NAME},
            "rules": rules,
        }

    def _buildPullSecretReaderRole(
        self, ctx: BuildContext, *, image_pull_secret_name: str
    ) -> list[K8sResource]:
        """A Role + RoleBinding for the two name-scoped reads in the control namespace.

        It grants `get` on the deploy's image pull Secret, which the binary
        reads by name in the control namespace, and `get` on the
        `image-pull-connections` ConfigMap, for the Security Controller's
        reader of it (built by #7695, plan PR 9; the binary does not read it
        yet), and nothing else: no `list`, no `watch`. The ConfigMap carries
        no secret material.

        The Security Controller has to read the deploy's image pull Secret to
        copy it into each identity namespace. That read is namespaced here
        rather than granted in the ClusterRole because the two grants together
        would be an escalation: with cluster-wide `get secrets/<name>` and the
        unrestricted `create secrets` the copy needs, the controller could
        create a `kubernetes.io/service-account-token` Secret at that name in
        any namespace, annotated for any ServiceAccount, and read the token the
        token controller writes into it. Namespaced, the read reaches only the
        control namespace, whose Secrets the controller's own bootstrap token
        already sits among.
        """
        controlNamespace = _resolveControlNamespace(control_namespace="", ctx=ctx)
        return [
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "Role",
                "metadata": {
                    "name": SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
                    "namespace": controlNamespace,
                },
                "rules": [
                    {
                        "apiGroups": [""],
                        "resources": ["secrets"],
                        "verbs": ["get"],
                        "resourceNames": [image_pull_secret_name],
                    },
                    {
                        "apiGroups": [""],
                        "resources": ["configmaps"],
                        "verbs": ["get"],
                        "resourceNames": [IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME],
                    },
                ],
            },
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "RoleBinding",
                "metadata": {
                    "name": SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
                    "namespace": controlNamespace,
                },
                "roleRef": {
                    "apiGroup": "rbac.authorization.k8s.io",
                    "kind": "Role",
                    "name": SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
                },
                "subjects": [
                    {
                        "kind": "ServiceAccount",
                        "name": SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
                        "namespace": controlNamespace,
                    }
                ],
            },
        ]

    def _buildClusterRoleBinding(self, ctx: BuildContext) -> K8sResource:
        return {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "ClusterRoleBinding",
            "metadata": {"name": SECURITY_CONTROLLER_CLUSTER_ROLE_NAME},
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "ClusterRole",
                "name": SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
            },
            "subjects": [
                {
                    "kind": "ServiceAccount",
                    "name": SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
                    "namespace": _resolveControlNamespace(control_namespace="", ctx=ctx),
                }
            ],
        }

    def _buildService(self) -> K8sResource:
        return {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": SECURITY_CONTROLLER_SERVICE_NAME},
            "spec": {
                # In-cluster only. Operator pods and Flow Server dial it by name
                # qualified with the control namespace; nothing outside the
                # cluster reaches it.
                "type": "ClusterIP",
                "selector": {"app": SECURITY_CONTROLLER_COMPONENT_ID},
                # The health port of §8.4 stays unexposed: it exists for the
                # kubelet's probe and a Service in front of it would be one more
                # way to reach the process.
                "ports": [
                    {
                        "name": SECURITY_CONTROLLER_API_PORT_NAME,
                        "port": SECURITY_CONTROLLER_API_PORT,
                        "targetPort": SECURITY_CONTROLLER_API_PORT,
                        "protocol": "TCP",
                    }
                ],
            },
        }

    def _buildApiIngressPolicy(self, ctx: BuildContext) -> K8sResource:
        control_namespace = _resolveControlNamespace(control_namespace="", ctx=ctx)
        return {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {"name": SECURITY_CONTROLLER_INGRESS_NETWORK_POLICY_NAME},
            "spec": {
                "podSelector": {"matchLabels": {"app": SECURITY_CONTROLLER_COMPONENT_ID}},
                "policyTypes": ["Ingress"],
                # Two peers and nothing else (§8.2): pods in identity namespaces,
                # which call the exchange, and Flow Server's pods in the control
                # namespace, which call admission. Both peers are selected by
                # labels rather than addresses, because a policy peer selects
                # pods; the identity peer names the namespace family label so a
                # namespace the Security Controller creates later is admitted
                # without editing this policy.
                "ingress": [
                    {
                        "from": [
                            {
                                "namespaceSelector": (
                                    namespacePosture.identityNamespaceSelector()
                                )
                            },
                            {
                                "namespaceSelector": namespacePosture.namespaceSelector(
                                    control_namespace
                                ),
                                "podSelector": {"matchLabels": {"app": "flow-server"}},
                            },
                        ],
                        "ports": [
                            {
                                "protocol": "TCP",
                                "port": SECURITY_CONTROLLER_API_PORT,
                            }
                        ],
                    }
                ],
            },
        }

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


@dataclass(frozen=True)
class _BraftSubstrateReplica:
    index: int
    deployment_name: str
    service_name: str
    node_id: str
    raft_peer: str


def _substrateClaimName(replica: _BraftSubstrateReplica) -> str:
    """The replica's PersistentVolumeClaim, `<deployment_name>-data`: the
    claim it mounts and the name its `--braft_opnet_substrate_claim_name`
    reports (substrate design section 5.3)."""
    return f"{replica.deployment_name}-data"


@dataclass(frozen=True)
class BraftOpnetSubstrateComponent:
    quorum_profile: str = "2/3"
    raft_group_id: str = "opnet-substrate"
    manager_port: int = 50061
    node_port: int = 50062
    raft_port: int = 50063

    def componentId(self) -> str:
        return "opnet-substrate"

    def dependencies(self) -> tuple[str, ...]:
        # No Config Query Server edge: the substrate takes its targets as
        # flags and has no Config Query client, so it starts alongside the
        # export bundle. Its Config Query readers (opnet-server, flow-server)
        # keep their own edge.
        return ("runtime-config",)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        replicas = self._buildReplicaTopology()
        return ComponentDeployPolicy(
            wait_rules=tuple(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name=replica.deployment_name,
                    timeout_seconds=300,
                )
                for replica in replicas
            ),
            stabilization_seconds=10,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        replicas = self._buildReplicaTopology()
        provider_id = ctx.provider.providerId()
        resolved_zones = sortZonesDeterministically(tuple(ctx.config.get("topology.resolved_zones", ())))
        # Strict over the shape's zones on GKE, relaxed elsewhere; decided by
        # the provider, never by a deploy input (CLUSTER_SHAPES_DESIGN.md section 9).
        zone_spread_policy = zoneSpreadPolicyForProvider(provider_id)
        if resolved_zones:
            validateStrictPlacementCapacity(
                replicaCount=len(replicas),
                resolvedZones=resolved_zones,
                zoneSpreadPolicy=zone_spread_policy,
            )
        raft_peers = ",".join(replica.raft_peer for replica in replicas)
        redirect_group_1_targets = [
            _grpcTarget(ctx, host=replica.service_name, port=self.manager_port) for replica in replicas
        ]
        # Group 2 is the in-cluster redirect group for callers that dial the node
        # Service: operator sidecars, OpNet Manager and the cluster API gateway.
        # The targets are namespace-qualified because an operator Pod lives in an
        # identity namespace, `<control-namespace>-id-<hash>`, and a bare
        # Service name is NXDOMAIN from there. A qualified name resolves from inside the control namespace
        # too, so qualifying costs in-namespace callers nothing.
        control_namespace = _resolveControlNamespace(control_namespace="", ctx=ctx)
        redirect_group_2_targets = [
            _grpcTarget(
                ctx,
                host=kubernetesIdentity.qualifyInClusterServiceHost(
                    serviceHost=replica.service_name,
                    namespace=control_namespace,
                ),
                port=self.node_port,
            )
            for replica in replicas
        ]
        # Group 3 is the bare per-replica node target, for a caller inside the
        # control namespace that dials one replica's node port by its Service
        # name. It used to hold the addresses a client outside the cluster
        # dialed -- the internal load balancers' VIPs on GKE, the public host
        # and the replicas' NodePorts elsewhere -- and both are gone: nothing
        # outside the cluster reaches the substrate
        # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13). The substrate
        # requires all three groups, one target per raft peer, and no group-3
        # target is a hint of group 1 (the manager port) or group 2 (qualified
        # names), so a dialed address still selects exactly one view.
        redirect_group_3_targets = [
            _grpcTarget(ctx, host=replica.service_name, port=self.node_port)
            for replica in replicas
        ]
        manager_service_target = _grpcTarget(ctx, host="opnet-substrate-manager", port=self.manager_port)
        node_service_target = _grpcTarget(ctx, host="opnet-substrate-node", port=self.node_port)
        redirect_group_1_peers = ",".join(redirect_group_1_targets)
        redirect_group_2_peers = ",".join(redirect_group_2_targets)
        redirect_group_3_peers = ",".join(redirect_group_3_targets)
        redirect_group_1_hints = ",".join([manager_service_target, *redirect_group_1_targets])
        # Hints are matched against the address a caller actually dialed, as a
        # string, to decide which redirect view it belongs to. Both spellings of
        # the aggregate Service are listed: control-plane services in this
        # namespace dial the bare name, and an operator Pod in an identity
        # namespace must dial the qualified one. Listing
        # only one spelling makes the other caller's dequeue fail redirect
        # resolution with INVALID_ARGUMENT rather than being redirected to the
        # leader.
        node_service_qualified_target = _grpcTarget(
            ctx,
            host=kubernetesIdentity.qualifyInClusterServiceHost(
                serviceHost="opnet-substrate-node",
                namespace=control_namespace,
            ),
            port=self.node_port,
        )
        redirect_group_2_hints = ",".join(
            [node_service_target, node_service_qualified_target, *redirect_group_2_targets]
        )
        redirect_group_3_hints = ",".join(redirect_group_3_targets)
        image = str(
            ctx.config.get(
                "images.opnet_substrate",
                _imageRef(
                    ctx,
                    image_path="lumecode-lumeflow-runtime-v1-opnet-braft_opnet-braft_substrate_main_oci_image",
                ),
            )
        )
        diagnostics_enabled = bool(
            ctx.config.get(
                "opnet.substrate.enable_periodic_diagnostics",
                provider_id == "local",
            )
        )
        diagnostics_interval_millis = int(
            ctx.config.get("opnet.substrate.periodic_diagnostics_interval_millis", 10000)
        )
        disk_type = str(ctx.config.get("opnet.substrate.disk_type", _DEFAULT_SUBSTRATE_DISK_TYPE))
        disk_size = str(ctx.config.get("opnet.substrate.disk_size", _DEFAULT_SUBSTRATE_DISK_SIZE))
        raft_fsync = _asBool(ctx.config.get("opnet.substrate.fsync", _DEFAULT_SUBSTRATE_FSYNC))
        raw_max_delivery_attempts = ctx.config.get(
            "opnet.substrate.max_delivery_attempts", DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS
        )
        try:
            max_delivery_attempts = int(raw_max_delivery_attempts)
        except ValueError:
            raise ValueError(
                "opnet.substrate.max_delivery_attempts must be an integer, "
                f"got {raw_max_delivery_attempts!r}"
            ) from None
        if not 0 <= max_delivery_attempts <= 2147483647:
            raise ValueError(
                "opnet.substrate.max_delivery_attempts must be between 0 and 2147483647, "
                f"got {max_delivery_attempts}"
            )
        storage_class = ctx.provider.storageClassForDiskType(disk_type)
        # Refused here, before any replica is built, when the render carries no shape.
        _shapeResources(ctx, "opnetSubstrate")
        resources: list[K8sResource] = []
        spread_when_unsatisfiable = "DoNotSchedule" if zone_spread_policy == ZONE_SPREAD_STRICT else "ScheduleAnyway"
        zone_constraint = {
            "maxSkew": 1,
            "topologyKey": "topology.kubernetes.io/zone",
            "whenUnsatisfiable": spread_when_unsatisfiable,
            "labelSelector": {
                "matchLabels": {"opnet-substrate-cluster": "opnet-substrate"}
            },
        }
        hostname_constraint = {
            "maxSkew": 1,
            "topologyKey": "kubernetes.io/hostname",
            "whenUnsatisfiable": spread_when_unsatisfiable,
            "labelSelector": {
                "matchLabels": {"opnet-substrate-cluster": "opnet-substrate"}
            },
        }
        for replica in replicas:
            pod_spec = {
                "containers": [
                    {
                        "name": "opnet-substrate",
                        "image": image,
                        "imagePullPolicy": "Always",
                        "args": [
                            f"--opnet_substrate_replica_count={len(replicas)}",
                            f"--opnet_substrate_node_id={replica.node_id}",
                            f"--opnet_substrate_raft_peers={raft_peers}",
                            f"--opnet_substrate_manager_target={_grpcTarget(ctx, host='0.0.0.0', port=self.manager_port)}",
                            f"--opnet_substrate_node_target={_grpcTarget(ctx, host='0.0.0.0', port=self.node_port)}",
                            f"--opnet_substrate_redirect_group_1_peers={redirect_group_1_peers}",
                            f"--opnet_substrate_redirect_group_2_peers={redirect_group_2_peers}",
                            f"--opnet_substrate_redirect_group_3_peers={redirect_group_3_peers}",
                            f"--opnet_substrate_redirect_group_1_hints={redirect_group_1_hints}",
                            f"--opnet_substrate_redirect_group_2_hints={redirect_group_2_hints}",
                            f"--opnet_substrate_redirect_group_3_hints={redirect_group_3_hints}",
                            f"--braft_opnet_substrate_raft_group_id={self.raft_group_id}",
                            f"--braft_opnet_substrate_raft_peer_id={replica.raft_peer}",
                            f"--braft_opnet_substrate_raft_election_timeout_ms={DEFAULT_SUBSTRATE_RAFT_ELECTION_TIMEOUT_MS}",
                            "--braft_opnet_substrate_raft_log_uri=local:///var/lib/opnet-substrate/log",
                            "--braft_opnet_substrate_raft_meta_uri=local:///var/lib/opnet-substrate/raft_meta",
                            "--braft_opnet_substrate_raft_snapshot_uri=local:///var/lib/opnet-substrate/snapshot",
                            # Two flags, not one. braft computes meta sync as
                            # (raft_sync || raft_sync_meta), so disabling log
                            # fsync would silently disable term/vote fsync too
                            # -- and a node that forgets its vote can vote
                            # twice in a term. Meta writes happen on term
                            # change, not per message, so syncing them is
                            # free relative to the per-hop log append.
                            f"--raft_sync={'true' if raft_fsync else 'false'}",
                            "--raft_sync_meta=true",
                            f"--opnet_substrate_periodic_diagnostics_interval_millis={diagnostics_interval_millis}",
                            f"--braft_opnet_state_machine_max_delivery_attempts={max_delivery_attempts}",
                            # The claim the replica's raft directories live on,
                            # which GetReplicaStatus reports for the
                            # hibernation checkpoint (substrate design
                            # section 5.3). Gated by
                            # `HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY`: Cluster
                            # Manager renders this with its own copy of this
                            # module against the `stable` substrate image, and
                            # a substrate older than the flag exits in gflags
                            # on it. A provider that swaps the claim for an
                            # emptyDir drops the flag with it
                            # (`_stripLocalSubstrateClaimStorage`).
                            *(
                                [f"--braft_opnet_substrate_claim_name={_substrateClaimName(replica)}"]
                                if _hibernationRuntimeFlags(ctx)
                                else []
                            ),
                        ],
                        # No OTLP endpoint: the substrate writes one-line JSON
                        # to stderr and the node's log agent collects it, so the
                        # level is the only logging setting left to inject.
                        "env": [
                            _logLevelEnvEntry(),
                        ],
                        "ports": [
                            {"name": "manager", "containerPort": self.manager_port},
                            {"name": "node", "containerPort": self.node_port},
                            {"name": "raft", "containerPort": self.raft_port},
                        ],
                        "readinessProbe": {
                            "tcpSocket": {"port": "manager"},
                            "initialDelaySeconds": 5,
                            "periodSeconds": 5,
                            "failureThreshold": 30,
                        },
                        "livenessProbe": {
                            "tcpSocket": {"port": "manager"},
                            "initialDelaySeconds": 15,
                            "periodSeconds": 10,
                            "failureThreshold": 10,
                        },
                        # Per replica, from the shape; `standard`'s requests
                        # equal its limits with a whole number of CPUs, so the
                        # pod is Guaranteed and the static CPU Manager gives
                        # this, its one container, exclusive cores (section 6.5).
                        "resources": _shapeResources(ctx, "opnetSubstrate"),
                        "volumeMounts": [
                            {
                                "name": "substrate-data",
                                "mountPath": "/var/lib/opnet-substrate",
                            }
                        ],
                    }
                ],
                "volumes": [
                    {
                        "name": "substrate-data",
                        # A per-replica claim, not an emptyDir. An emptyDir is
                        # destroyed when the pod leaves the node, so a
                        # reschedule forced a full snapshot transfer from the
                        # leader -- affordable for a 6Mi smoke-test FSM,
                        # not for the multi-GB state a real workload builds.
                        # Each replica is its own Deployment with
                        # strategy Recreate, so a ReadWriteOnce claim cannot
                        # deadlock the way a RollingUpdate would.
                        "persistentVolumeClaim": {"claimName": _substrateClaimName(replica)},
                    }
                ],
            }
            _addServerTlsConfig(
                ctx,
                podSpec=pod_spec,
                container=pod_spec["containers"][0],
                component_id="opnet-substrate",
                cert_arg_name="--opnet_substrate_tls_cert_path",
                key_arg_name="--opnet_substrate_tls_key_path",
            )
            if diagnostics_enabled:
                pod_spec["containers"][0]["args"].append(
                    "--opnet_substrate_enable_periodic_diagnostics=true"
                )
            pod_spec["securityContext"] = {"fsGroup": _SUBSTRATE_FS_GROUP}
            pod_spec["topologySpreadConstraints"] = [zone_constraint, hostname_constraint]
            if resolved_zones:
                pod_spec["affinity"] = {
                    "nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [
                                {
                                    "matchExpressions": [
                                        {
                                            "key": "topology.kubernetes.io/zone",
                                            "operator": "In",
                                            "values": list(resolved_zones),
                                        }
                                    ]
                                }
                            ]
                        }
                    }
                }
            claim_spec: dict[str, object] = {
                "accessModes": ["ReadWriteOnce"],
                "resources": {"requests": {"storage": disk_size}},
            }
            # None means the provider draws no distinction between disk tiers;
            # omitting the field then falls through to the cluster default
            # class rather than pinning a name that may not exist.
            if storage_class is not None:
                claim_spec["storageClassName"] = storage_class
            resources.append(
                {
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": {
                        "name": _substrateClaimName(replica),
                        "labels": {"workload-class": "stateful"},
                    },
                    "spec": claim_spec,
                }
            )
            # Deliberately NOT stamped with `DEPLOY_REVISION_ANNOTATION`. Every
            # replica Deployment lands in this one manifest and one
            # `kubectl apply`, each with strategy Recreate, so a revision that
            # changes on every deploy would recreate every raft replica at once:
            # quorum lost on every deploy, and on the local and ephemeral
            # profiles -- where `_stripLocalSubstrateClaimStorage` puts the raft
            # directory on an emptyDir -- the whole group's state wiped. Rolling
            # the replicas one at a time is the recorded follow-up (#6981); until then
            # the substrate rolls only when its own template changes.
            resources.append(
                {
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "metadata": {"name": replica.deployment_name},
                    "spec": {
                        "replicas": 1,
                        "strategy": {"type": "Recreate"},
                        "selector": {"matchLabels": {"app": replica.deployment_name}},
                        "template": {
                            "metadata": {
                                "labels": {
                                    "app": replica.deployment_name,
                                    "opnet-substrate-cluster": "opnet-substrate",
                                }
                            },
                            "spec": requireControlPool(pod_spec),
                        },
                    },
                }
            )
            resources.append(
                {
                    "apiVersion": "v1",
                    "kind": "Service",
                    "metadata": {"name": replica.service_name},
                    "spec": {
                        # A stable per-replica VIP is the numeric peer identity
                        # retained by braft across backing pod replacements.
                        "type": "ClusterIP",
                        "selector": {"app": replica.deployment_name},
                        "ports": [
                            {"name": "manager", "port": self.manager_port, "targetPort": "manager"},
                            {"name": "node", "port": self.node_port, "targetPort": "node"},
                            {"name": "raft", "port": self.raft_port, "targetPort": "raft"},
                        ],
                    },
                }
            )
        resources.append(
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "opnet-substrate-manager"},
                "spec": {
                    "selector": {"opnet-substrate-cluster": "opnet-substrate"},
                    "ports": [
                        {
                            "name": "manager",
                            "port": self.manager_port,
                            "targetPort": "manager",
                        }
                    ],
                },
            }
        )
        resources.append(
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "opnet-substrate-node"},
                "spec": {
                    "selector": {"opnet-substrate-cluster": "opnet-substrate"},
                    "ports": [
                        {
                            "name": "node",
                            "port": self.node_port,
                            "targetPort": "node",
                        }
                    ],
                },
            }
        )
        return resources

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        replicas = self._buildReplicaTopology()
        replica_count = len(replicas)
        manager_target = str(
            ctx.config.get(
                "opnet.substrate.manager_target",
                _grpcTarget(ctx, host="opnet-substrate-manager", port=self.manager_port),
            )
        )
        node_target = str(
            ctx.config.get(
                "opnet.substrate.node_target",
                _grpcTarget(ctx, host="opnet-substrate-node", port=self.node_port),
            )
        )
        # The node Service by its namespace-qualified name: the address every
        # in-cluster client of the data plane dials -- an operator sidecar in an
        # identity namespace, and the gateway's sync sessions in the control
        # namespace (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13). It is a
        # redirect group 2 hint, so a redirect answers the qualified replica
        # name, which both resolve. No address outside the cluster is exported.
        in_cluster_node_target = _grpcTarget(
            ctx,
            host=kubernetesIdentity.qualifyInClusterServiceHost(
                serviceHost="opnet-substrate-node",
                namespace=_resolveControlNamespace(control_namespace="", ctx=ctx),
            ),
            port=self.node_port,
        )
        node_control_target = str(
            ctx.config.get("opnet.substrate.node_control_target", in_cluster_node_target)
        )
        data_plane_target = str(
            ctx.config.get("opnet.substrate.data_plane_target", in_cluster_node_target)
        )
        raft_group_id = str(ctx.config.get("opnet.substrate.raft_group_id", self.raft_group_id))
        quorum_profile = self._normalizeQuorumProfile()
        exports = [
            ExportEntry(
                key="opnet.substrate.manager_target",
                description="OpNet substrate manager endpoint.",
                owner_component="opnet-substrate",
                value_type="string",
                visibility="internal",
                value=manager_target,
            ),
            ExportEntry(
                key="opnet.substrate.node_target",
                description="OpNet substrate node endpoint.",
                owner_component="opnet-substrate",
                value_type="string",
                visibility="internal",
                value=node_target,
            ),
            ExportEntry(
                key="opnet.substrate.node_control_target",
                description="Braft sidecar node-control endpoint target.",
                owner_component="opnet-substrate",
                value_type="string",
                visibility="public",
                value=node_control_target,
            ),
            ExportEntry(
                key="opnet.substrate.data_plane_target",
                description="Braft sidecar data-plane endpoint target.",
                owner_component="opnet-substrate",
                value_type="string",
                visibility="public",
                value=data_plane_target,
            ),
            ExportEntry(
                key="opnet.substrate.delivery_lease_ms",
                description=(
                    "The substrate's redelivery lease in ms: how long a delivery "
                    "is held without a renewal before it is redelivered."
                ),
                owner_component="opnet-substrate",
                value_type="string",
                visibility="internal",
                value=str(_opnetDeliveryLeaseMs(ctx)),
            ),
            *_opnetReconnectAttemptDeadlineExports(ctx),
            ExportEntry(
                key="opnet.substrate.raft_group_id",
                description="Raft group id used by OpNet substrate.",
                owner_component="opnet-substrate",
                value_type="string",
                visibility="internal",
                value=raft_group_id,
            ),
            ExportEntry(
                key="opnet.substrate.quorum",
                description="Configured substrate quorum profile.",
                owner_component="opnet-substrate",
                value_type="string",
                visibility="public",
                value=quorum_profile,
            ),
            ExportEntry(
                key="opnet.substrate.replica_count",
                description="Configured substrate replica count.",
                owner_component="opnet-substrate",
                value_type="number",
                visibility="public",
                value=float(replica_count),
            ),
            # Each voting replica's own node target, in replica order: the
            # targets OpNet Manager's hibernation RPCs call one by one
            # (substrate design section 5.3). Never empty: every quorum
            # profile has at least one replica.
            ExportEntry(
                key="opnet.substrate.replica_node_targets",
                description="Ordered per-replica node targets of every voting substrate replica.",
                owner_component="opnet-substrate",
                value_type="list",
                visibility="internal",
                value=self.replicaNodeTargets(ctx),
            ),
        ]
        # No `opnet.substrate.data_plane_targets` failover list: it held the
        # internal load balancers' or the replicas' NodePort addresses, and the
        # consumer falls back to the single data-plane target when the key
        # returns no entry. An empty list would fail export-registry
        # validation, so the key is omitted rather than exported empty.
        return exports

    def tlsServerRequirements(self, ctx: BuildContext) -> tuple[TlsServerRequirement, ...]:
        _ = ctx
        replica_service_names = tuple(
            replica.service_name
            for replica in self._buildReplicaTopology()
        )
        return (
            TlsServerRequirement(
                component_id=self.componentId(),
                requirement_id="grpc",
                secret_name="opnet-substrate-tls",
                service_names=(
                    "opnet-substrate-manager",
                    "opnet-substrate-node",
                    *replica_service_names,
                ),
                include_external_hosts=True,
                include_internal_hosts=True,
                port=self.manager_port,
            ),
        )

    def replicaNodeTargets(self, ctx: BuildContext) -> list[str]:
        """Each voting replica's node port behind its own `opnet-substrate-replica<i>`
        Service, in replica order: redirect group 3's targets, which the TLS
        SANs already name. OpNet Manager calls each one for the hibernation
        checkpoint, where the load-balanced `opnet-substrate-node` Service would
        reach an arbitrary replica (substrate design section 5.3)."""
        return [
            _grpcTarget(ctx, host=replica.service_name, port=self.node_port)
            for replica in self._buildReplicaTopology()
        ]

    def _normalizeQuorumProfile(self) -> str:
        cleaned = self.quorum_profile.strip()
        if cleaned not in ("1/1", "2/3", "3/5"):
            raise ValueError("Braft quorum profile must be one of: 1/1, 2/3, 3/5.")
        return cleaned

    def _resolveReplicaCount(self) -> int:
        quorum_profile = self._normalizeQuorumProfile()
        if quorum_profile == "1/1":
            return 1
        if quorum_profile == "2/3":
            return 3
        return 5

    def _buildReplicaTopology(self) -> list[_BraftSubstrateReplica]:
        replica_count = self._resolveReplicaCount()
        replicas: list[_BraftSubstrateReplica] = []
        for index in range(replica_count):
            service_name = f"opnet-substrate-replica{index}"
            replicas.append(
                _BraftSubstrateReplica(
                    index=index,
                    deployment_name=service_name,
                    service_name=service_name,
                    node_id=f"30000000-0000-4000-8000-{index + 1:012d}",
                    raft_peer=f"{service_name}:{self.raft_port}",
                )
            )
        return replicas

@dataclass(frozen=True)
class ConfigQueryExportBundleComponent:
    def componentId(self) -> str:
        return "config-query-export-bundle"

    def dependencies(self) -> tuple[str, ...]:
        return ("runtime-config",)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        _ = ctx
        return []

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        cluster_id = ctx.cluster_id.strip() if ctx.cluster_id.strip() else _DEFAULT_CLUSTER_ID
        executor_type = _normalizeExecutorType(raw_executor_type=ctx.config.get("executor.type", _EXECUTOR_TYPE_KUBERNETES))
        exports: list[ExportEntry] = [
            ExportEntry(
                key="cluster.id",
                description="Stable cluster UUID.",
                owner_component="cluster-manager",
                value_type="string",
                visibility="public",
                value=cluster_id,
            ),
            ExportEntry(
                key=kubernetesIdentity.CONTROL_NAMESPACE_CONFIG_KEY,
                description=(
                    "Namespace the cluster's control-plane Services are rendered "
                    "into. Read by Flow Server to namespace-qualify the OpNet "
                    "Service names it hands operator sidecars, which run in the "
                    "operator namespace where a bare Service name is NXDOMAIN."
                ),
                owner_component="cluster-manager",
                value_type="string",
                visibility="public",
                value=_resolveControlNamespace(control_namespace="", ctx=ctx),
            ),
            ExportEntry(
                key="cluster.config_service.url",
                description="Stable config service URL.",
                owner_component="cluster-manager",
                value_type="string",
                visibility="public",
                # In-cluster, namespace-qualified: Config Query Server has no
                # address outside the cluster (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md
                # section 13).
                value=str(
                    ctx.config.get(
                        "cluster.config_service.url",
                        _grpcTarget(
                            ctx,
                            host=kubernetesIdentity.qualifyInClusterServiceHost(
                                serviceHost="config-query-server",
                                namespace=_resolveControlNamespace(control_namespace="", ctx=ctx),
                            ),
                            port=_CONFIG_QUERY_SERVER_GRPC_PORT,
                        ),
                    )
                ),
            ),
            ExportEntry(
                key="oci_registry.type",
                description=(
                    "OCI registry type for operator image pulls (none, gcr). "
                    "Selects whether operator Pods are rendered with the "
                    "`gar-pull` imagePullSecret."
                ),
                owner_component="cluster-manager",
                value_type="string",
                visibility="public",
                value=str(ctx.config.get("oci_registry.type", "none")),
            ),
            ExportEntry(
                key="otel.operator_log_level",
                description="Log level used by launched operator sidecars.",
                owner_component="cluster-manager",
                value_type="string",
                visibility="internal",
                value=str(ctx.config.get("otel.operator_log_level", "INFO")),
            ),
            ExportEntry(
                key="opnet.operator_target",
                description="Operator-facing OpNet target.",
                owner_component="cluster-manager",
                value_type="string",
                visibility="public",
                value=str(
                    ctx.config.get(
                        "opnet.operator_target",
                        _grpcTarget(ctx, host="opnet-server", port=50052),
                    )
                ),
            ),
            ExportEntry(
                key="executor.type",
                description="Cluster-wide executor mode used by executor-control.",
                owner_component="cluster-manager",
                value_type="string",
                visibility="public",
                value=executor_type,
            ),
        ]
        if executor_type == _EXECUTOR_TYPE_KUBERNETES:
            exports.extend(self._buildKubernetesExecutorExports(ctx))
        return exports

    def _buildKubernetesExecutorExports(self, ctx: BuildContext) -> list[ExportEntry]:
        """The cluster settings Flow Server's Kubernetes launch path reads.

        Every key name comes from the executor's concrete-values module, which is
        also where Flow Server reads them from. That is not tidiness: the launch
        path has no fallback, so an absent key yields an empty value and then a
        FAILED_PRECONDITION that fails every Kubernetes job. A name spelled
        differently on the two sides is a total outage of the executor, not a
        degraded mode, and both sides would still pass their own tests.

        The four operator resource keys are always exported: they are the
        shape's default operator resources (CLUSTER_SHAPES_DESIGN.md section
        6.3), which every render carries. The four sidecar keys are exported only
        when the cluster overrides them: unset lets the executor apply the
        design's documented sidecar defaults, which this renderer deliberately
        does not restate. The sidecar verbosity key is exported on the same terms,
        because it is a per-cluster debugging opt-in rather than a setting every
        cluster carries.
        """
        exports: list[ExportEntry] = [
            ExportEntry(
                key=kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY,
                description="Digest-pinned braft OpNet sidecar image for operator Pods.",
                owner_component="cluster-manager",
                value_type="string",
                visibility="internal",
                value=str(ctx.config.get(kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY, "")),
            ),
            ExportEntry(
                key=kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY,
                description=(
                    "Runtime class for operator Pods: gvisor on GKE, unset on Minikube."
                ),
                owner_component="cluster-manager",
                value_type="string",
                visibility="internal",
                value=str(ctx.config.get(kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY, "")),
            ),
        ]
        for config_key in kubernetesIdentity.REQUIRED_OPERATOR_RESOURCE_CONFIG_KEYS:
            exports.append(
                ExportEntry(
                    key=config_key,
                    description="Required operator container resource setting.",
                    owner_component="cluster-manager",
                    value_type="string",
                    visibility="internal",
                    value=str(ctx.config.get(config_key, "")),
                )
            )
        for config_key in kubernetesIdentity.OPTIONAL_SIDECAR_RESOURCE_CONFIG_KEYS:
            configured_value = str(ctx.config.get(config_key, "")).strip()
            if not configured_value:
                continue
            exports.append(
                ExportEntry(
                    key=config_key,
                    description="Optional sidecar container resource override.",
                    owner_component="cluster-manager",
                    value_type="string",
                    visibility="internal",
                    value=configured_value,
                )
            )
        # Exported only when the cluster asks for it, like the sidecar resource
        # overrides above and for the same reason: unset must reach the launch
        # path as a normal unset, which renders no `-v` flag at all rather than a
        # `-v=0` that changes every Pod's argv to no effect.
        sidecar_vlog_level = str(
            ctx.config.get(kubernetesIdentity.SIDECAR_VLOG_LEVEL_CONFIG_KEY, "")
        ).strip()
        if sidecar_vlog_level:
            exports.append(
                ExportEntry(
                    key=kubernetesIdentity.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
                    description=(
                        "Optional sidecar ABSL verbosity level (-v). Unset or 0 "
                        "leaves the flag off; a positive value turns on the "
                        "sidecar's VLOG tracing, which no log-severity setting "
                        "can reach."
                    ),
                    owner_component="cluster-manager",
                    value_type="string",
                    visibility="internal",
                    value=sidecar_vlog_level,
                )
            )
        # The shape's sidecar reconnect attempt deadline, exported only when the
        # shape sets one: unset reaches the launch path as no flag at all, so the
        # sidecar keeps its built-in default.
        reconnect_deadline_ms = str(
            ctx.config.get(
                kubernetesIdentity.SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY, ""
            )
        ).strip()
        if reconnect_deadline_ms:
            exports.append(
                ExportEntry(
                    key=kubernetesIdentity.SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY,
                    description=(
                        "Milliseconds one operator sidecar reconnect attempt to a "
                        "substrate replica may take (connect, stream start, hello); "
                        "the cluster shape's spec.opnet.timing.reconnectAttemptDeadline."
                    ),
                    owner_component="cluster-manager",
                    value_type="string",
                    visibility="internal",
                    value=reconnect_deadline_ms,
                )
            )
        # The provisioned Pod range name, readback only: nothing in the launch
        # path consults it. Then provider placement, a launch setting: Flow
        # Server copies both keys into every operator workload. Every provider
        # exports the class (`operator`) and the anti-affinity (`true` or
        # `false`).
        for config_key, description in (
            (
                "executor.kubernetes.operator_pod_range_name",
                "Dedicated operator Pod secondary range this cluster was provisioned with.",
            ),
            (
                kubernetesIdentity.OPERATOR_NODE_CLASS_CONFIG_KEY,
                "Operator node class operator Pods are placed by (`operator`).",
            ),
            (
                kubernetesIdentity.IDENTITY_ANTI_AFFINITY_CONFIG_KEY,
                "Whether operator Pods carry the required identity "
                "anti-affinity (`true`/`false`).",
            ),
        ):
            configured_value = str(ctx.config.get(config_key, "")).strip()
            if not configured_value:
                continue
            exports.append(
                ExportEntry(
                    key=config_key,
                    description=description,
                    owner_component="cluster-manager",
                    value_type="string",
                    visibility="internal",
                    value=configured_value,
                )
            )
        return exports


@dataclass(frozen=True)
class ConfigQueryServerComponent:
    def componentId(self) -> str:
        return "config-query-server"

    def dependencies(self) -> tuple[str, ...]:
        return ("config-query-export-bundle",)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name="config-query-server",
                    timeout_seconds=300,
                ),
            ),
            stabilization_seconds=10,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        config_query_image = str(
            ctx.config.get(
                "images.config_query_server",
                _imageRef(
                    ctx,
                    image_path="lumecode-lumeflow-runtime-v1-config_query_server-config_query_server_oci_image",
                ),
            )
        )
        tlsEnabled = _tlsEnabled(ctx)
        readinessProbe, livenessProbe = _grpcProbes(port=50074, tlsEnabled=tlsEnabled)
        pod_spec: dict[str, object] = {
            "containers": [
                {
                    "name": "config-query-server",
                    "image": config_query_image,
                    "imagePullPolicy": "Always",
                    "args": [
                        f"--bind={_grpcTarget(ctx, host='0.0.0.0', port=50074)}",
                        "--manifest-bundle-path=/etc/lumeflow/config-query-server/manifest-bundle.yaml",
                    ],
                    "env": [_logLevelEnvEntry()],
                    "ports": [{"name": "grpc", "containerPort": 50074}],
                    "readinessProbe": readinessProbe,
                    "livenessProbe": livenessProbe,
                    "resources": _shapeResources(ctx, "configQuery"),
                    "volumeMounts": [
                        {
                            "name": "manifest-bundle",
                            "mountPath": "/etc/lumeflow/config-query-server/manifest-bundle.yaml",
                            "subPath": "manifest-bundle.yaml",
                        }
                    ],
                }
            ],
            "volumes": [
                {
                    "name": "manifest-bundle",
                    "configMap": {"name": "config-query-server-manifest-bundle"},
                }
            ],
        }
        _addServerTlsConfig(
            ctx,
            podSpec=pod_spec,
            container=pod_spec["containers"][0],
            component_id="config-query-server",
        )
        return [
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "config-query-server"},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "config-query-server"}},
                    "template": {
                        "metadata": {
                            "labels": {"app": "config-query-server"},
                            "annotations": _deployRevisionAnnotations(ctx),
                        },
                        "spec": requireControlPool(pod_spec),
                    },
                },
            },
            _clusterIpServiceManifest(
                name="config-query-server",
                app="config-query-server",
                port=_CONFIG_QUERY_SERVER_GRPC_PORT,
            ),
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []

    def tlsServerRequirements(self, ctx: BuildContext) -> tuple[TlsServerRequirement, ...]:
        _ = ctx
        return (
            TlsServerRequirement(
                component_id=self.componentId(),
                requirement_id="grpc",
                secret_name="config-query-server-tls",
                service_names=("config-query-server",),
                include_external_hosts=True,
                include_internal_hosts=True,
                port=50074,
            ),
        )


@dataclass(frozen=True)
class OpnetServerComponent:
    # The substrate this Manager fronts, the same instance `buildCluster` adds,
    # so the per-replica targets it renders are the replicas that substrate
    # renders. Required: a default would render another cluster's replicas.
    substrate: BraftOpnetSubstrateComponent

    def componentId(self) -> str:
        return "opnet-server"

    def dependencies(self) -> tuple[str, ...]:
        return ("runtime-config", "config-query-server", "flow-db", "opnet-substrate")

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name="opnet-server",
                    timeout_seconds=300,
                ),
            )
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(
            ctx.config.get(
                "images.opnet_server",
                _imageRef(
                    ctx,
                    image_path="lumecode-lumeflow-runtime-v1-opnet-opnet_server_substrate_oci_image",
                ),
            )
        )
        tlsEnabled = _tlsEnabled(ctx)
        readinessProbe, livenessProbe = _grpcProbes(port=50052, tlsEnabled=tlsEnabled)
        pod_spec: dict[str, object] = {
            "containers": [
                {
                    "name": "opnet-server",
                    "image": image,
                    "imagePullPolicy": "Always",
                    "envFrom": [{"configMapRef": {"name": "lumeflow-runtime-config"}}],
                    "args": [
                        f"--bind={_grpcTarget(ctx, host='0.0.0.0', port=50052)}",
                        f"--config-service-target={_grpcTarget(ctx, host='config-query-server', port=50074)}",
                        "--cluster-id=$(CLUSTER_ID)",
                        "--opnet-substrate-manager-target=$(OPNET_SUBSTRATE_MANAGER_TARGET)",
                        "--opnet-substrate-node-target=$(OPNET_SUBSTRATE_NODE_TARGET)",
                        "--opnet-substrate-raft-group-id=$(OPNET_SUBSTRATE_RAFT_GROUP_ID)",
                        f"--opnet-manager-port={_OPNET_SERVER_MANAGER_PORT}",
                        f"--pending-ack-max-duration-millis=$({_OPNET_DELIVERY_LEASE_MS_KEY})",
                        f"--opnet-substrate-raft-election-timeout-millis={DEFAULT_SUBSTRATE_RAFT_ELECTION_TIMEOUT_MS}",
                        *self._hibernationArgs(ctx),
                    ],
                    "ports": [
                        {"name": "grpc", "containerPort": 50052},
                        # The control plane only (`opnet-server-ingress`).
                        {"name": "manager", "containerPort": _OPNET_SERVER_MANAGER_PORT},
                        # Flow Server only (`opnet-server-ingress`).
                        {"name": "hibernation", "containerPort": _OPNET_SERVER_HIBERNATION_PORT},
                    ],
                    "readinessProbe": readinessProbe,
                    "livenessProbe": livenessProbe,
                    "resources": _shapeResources(ctx, "opnetManager"),
                }
            ]
        }
        _addServerTlsConfig(
            ctx,
            podSpec=pod_spec,
            container=pod_spec["containers"][0],
            component_id="opnet-server",
        )
        _addClientTlsConfig(
            ctx,
            podSpec=pod_spec,
            container=pod_spec["containers"][0],
        )
        return [
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "opnet-server"},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "opnet-server"}},
                    "template": {
                        "metadata": {
                            "labels": {"app": "opnet-server"},
                            "annotations": _deployRevisionAnnotations(ctx),
                        },
                        "spec": requireControlPool(pod_spec),
                    },
                },
            },
            # `ClusterIP` on every provider (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md
            # section 13): its clients are Flow Server, the gateway and the
            # operator sidecars, all inside the cluster.
            self._serviceManifest(),
        ]

    def _hibernationArgs(self, ctx: BuildContext) -> list[str]:
        """The hibernation flags, gated by `HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY`:
        Cluster Manager renders this with its own copy of this module against
        the `stable` opnet-server image, and an image older than these flags
        exits in argparse on them. Without them the Manager has no voting
        replica targets and refuses the hibernation RPCs, and serves its
        hibernation listener on the default port, which the port below names."""
        if not _hibernationRuntimeFlags(ctx):
            return []
        return [
            # Every voting replica by its own Service, for the hibernation
            # checkpoint (substrate design section 5.3).
            "--opnet-substrate-replica-node-targets="
            + ",".join(self.substrate.replicaNodeTargets(ctx)),
            # The count `opnet.substrate.replica_count` exports; the Manager
            # refuses the hibernation RPCs on a mismatch.
            f"--opnet-substrate-replica-count={self.substrate._resolveReplicaCount()}",
            f"--opnet-hibernation-port={_OPNET_SERVER_HIBERNATION_PORT}",
        ]

    @staticmethod
    def _serviceManifest() -> K8sResource:
        """The `grpc` port, the control-plane-only `manager` port and the
        Flow-Server-only `hibernation` port."""
        service = _clusterIpServiceManifest(
            name="opnet-server",
            app="opnet-server",
            port=_OPNET_SERVER_GRPC_PORT,
        )
        service["spec"]["ports"].append(
            {
                "name": "manager",
                "port": _OPNET_SERVER_MANAGER_PORT,
                "targetPort": "manager",
            }
        )
        service["spec"]["ports"].append(
            {
                "name": "hibernation",
                "port": _OPNET_SERVER_HIBERNATION_PORT,
                "targetPort": "hibernation",
            }
        )
        return service

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []

    def tlsServerRequirements(self, ctx: BuildContext) -> tuple[TlsServerRequirement, ...]:
        _ = ctx
        return (
            TlsServerRequirement(
                component_id=self.componentId(),
                requirement_id="grpc",
                secret_name="opnet-server-tls",
                service_names=("opnet-server",),
                include_external_hosts=True,
                include_internal_hosts=True,
                port=50052,
            ),
        )


@dataclass(frozen=True)
class ExecutorControlComponent:
    executor_type: str = _EXECUTOR_TYPE_KUBERNETES

    def componentId(self) -> str:
        return "executor-control"

    def dependencies(self) -> tuple[str, ...]:
        executor_type = _normalizeExecutorType(raw_executor_type=self.executor_type)
        if executor_type == _EXECUTOR_TYPE_KUBERNETES:
            # Identity namespaces and their RoleBindings are created by the
            # Security Controller at admission, not by any component here, and
            # the ClusterRole those bindings reference is rendered by this
            # component itself, in the same manifest as the ServiceAccount they
            # name. The legacy operator namespace is different: it is rendered
            # at deploy time, and its Role and RoleBinding must exist before
            # Executor Control starts serving, because it begins creating
            # operator Deployments there as soon as a job arrives and a Launch
            # that raced the RoleBinding is a Forbidden the caller cannot
            # distinguish from a misconfigured cluster. This ordering goes away
            # with the transitional bypass.
            return (
                "runtime-config",
                "config-query-server",
                "flow-db",
                OPERATOR_EXECUTOR_COMPONENT_ID,
            )
        # Unreachable: `_normalizeExecutorType` admits only `kubernetes`, which
        # is handled above. Kept as an explicit fall-back rather than deleted so
        # the function still returns a tuple on every path if a second executor
        # type is ever added and the branch for it is forgotten -- an over-broad
        # dependency set fails loudly at ordering, an implicit `None` fails
        # obscurely.
        return ("runtime-config", "config-query-server", "flow-db")

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name="executor-control",
                    timeout_seconds=300,
                ),
            ),
            stabilization_seconds=10,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        executor_type = _normalizeExecutorType(raw_executor_type=self.executor_type)
        image = str(
            ctx.config.get(
                "images.executor_control",
                _imageRef(
                    ctx,
                    image_path="lumecode-lumeflow-runtime-v1-executor-executor_control_oci_image",
                ),
            )
        )
        tlsEnabled = _tlsEnabled(ctx)
        readinessProbe, livenessProbe = _grpcProbes(port=50071, tlsEnabled=tlsEnabled)
        pod_spec: dict[str, object] = {
            "containers": [
                {
                    "name": "executor-control",
                    "image": image,
                    "imagePullPolicy": "Always",
                    "envFrom": [{"configMapRef": {"name": "lumeflow-runtime-config"}}],
                    "args": [
                        f"--bind={_grpcTarget(ctx, host='0.0.0.0', port=50071)}",
                        f"--config-service-target={_grpcTarget(ctx, host='config-query-server', port=50074)}",
                    ],
                    "ports": [{"name": "grpc", "containerPort": 50071}],
                    "readinessProbe": readinessProbe,
                    "livenessProbe": livenessProbe,
                    "resources": _shapeResources(ctx, "executorControl"),
                }
            ]
        }
        resources: list[K8sResource] = []
        container = pod_spec["containers"][0]
        if executor_type == _EXECUTOR_TYPE_KUBERNETES:
            # `--kubernetes-namespace` no longer places anything. Every
            # operator Deployment is created in the namespace the workload
            # states -- an identity's, or the legacy operator namespace while
            # the bypass is in effect -- and the launch path carries it per
            # call. This value survives only as the namespace the executor reads
            # a status back from when a row holds none, and it names the control
            # namespace, which exists in every posture. The flag is still
            # required by the binary.
            fallback_namespace = _resolveControlNamespace(control_namespace="", ctx=ctx)
            # A dedicated ServiceAccount, because it is the subject every
            # identity namespace's RoleBinding names. Running on `default` would
            # either leave those bindings pointing at nothing or hand every
            # workload in the control namespace their authority.
            service_account_metadata: dict[str, object] = {
                "name": EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
            }
            kubernetes_service_account: K8sResource = {
                "apiVersion": "v1",
                "kind": "ServiceAccount",
                "metadata": service_account_metadata,
            }
            pull_secrets = _operatorImagePullSecrets(ctx)
            if pull_secrets:
                kubernetes_service_account["imagePullSecrets"] = [
                    dict(entry) for entry in pull_secrets
                ]
                pod_spec["imagePullSecrets"] = [dict(entry) for entry in pull_secrets]
            resources.append(kubernetes_service_account)
            # The cluster-scoped executor RBAC. It lives here, with the
            # ServiceAccount it is bound to, because the namespaces that bind it
            # are created later and elsewhere: the Security Controller renders a
            # RoleBinding to this ClusterRole in every identity namespace it
            # creates, and Kubernetes accepts a RoleBinding whose ClusterRole
            # does not exist yet only to leave the grant silently empty. It is
            # never bound cluster-wide; no ClusterRoleBinding for it exists
            # anywhere (operator design §17.4).
            resources.append(namespacePosture.renderExecutorClusterRole())
            pod_spec["serviceAccountName"] = (
                EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME
            )
            container["args"].append(f"--kubernetes-namespace={fallback_namespace}")
        _addServerTlsConfig(
            ctx,
            podSpec=pod_spec,
            container=container,
            component_id="executor-control",
        )
        _addClientTlsConfig(
            ctx,
            podSpec=pod_spec,
            container=container,
        )
        resources.extend(
            [
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "executor-control"},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "executor-control"}},
                    "template": {
                        "metadata": {
                            "labels": {"app": "executor-control"},
                            "annotations": _deployRevisionAnnotations(ctx),
                        },
                        "spec": requireControlPool(pod_spec),
                    },
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "executor-control"},
                "spec": {
                    "selector": {"app": "executor-control"},
                    "ports": [{"name": "grpc", "port": 50071, "targetPort": "grpc"}],
                },
            },
            ]
        )
        return resources

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []

    def tlsServerRequirements(self, ctx: BuildContext) -> tuple[TlsServerRequirement, ...]:
        _ = ctx
        return (
            TlsServerRequirement(
                component_id=self.componentId(),
                requirement_id="grpc",
                secret_name="executor-control-tls",
                service_names=("executor-control",),
                port=50071,
            ),
        )


@dataclass(frozen=True)
class FlowServerComponent:
    def componentId(self) -> str:
        return "flow-server"

    def dependencies(self) -> tuple[str, ...]:
        return (
            "runtime-config",
            "flow-db-bootstrap",
            "config-query-server",
            "opnet-server",
            "executor-control",
        )

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name="flow-server",
                    timeout_seconds=300,
                ),
            ),
            stabilization_seconds=10,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(
            ctx.config.get(
                "images.flow_server",
                _imageRef(
                    ctx,
                    image_path="lumecode-lumeflow-runtime-v1-flow_server-flow_server_oci_image",
                ),
            )
        )
        tlsEnabled = _isTlsEnabled(ctx)
        readinessProbe, livenessProbe = _grpcProbes(port=50070, tlsEnabled=tlsEnabled)
        args = [
            f"--bind={_grpcTarget(ctx, host='0.0.0.0', port=50070)}",
            f"--config-service-target={_grpcTarget(ctx, host='config-query-server', port=50074)}",
            "--cluster-id=$(CLUSTER_ID)",
            "--opnet-manager-target=$(OPNET_MANAGER_TARGET)",
            "--executor-control-target=$(EXECUTOR_CONTROL_TARGET)",
            f"--operator-delivery-lease-ms=$({_OPNET_DELIVERY_LEASE_MS_KEY})",
        ]
        # The sidecar's OpNet targets as materialization resolved them: the
        # namespace-qualified in-cluster Services on every provider
        # (materialize_cluster_manifests), since every sidecar runs in a Pod in
        # the cluster.
        sidecar_opnet_controller_target = str(
            ctx.config.get("opnet.operator_target", "")
        ).strip()
        if sidecar_opnet_controller_target:
            args.append(
                f"--opnet-controller-target={sidecar_opnet_controller_target}"
            )
        sidecar_braft_substrate_target = str(
            ctx.config.get("opnet.substrate.node_control_target", "")
        ).strip()
        if sidecar_braft_substrate_target:
            args.append(
                f"--sidecar-braft-substrate-target={sidecar_braft_substrate_target}"
            )
        # Admission, and the identity an unannotated operator resolves to. Both
        # flags or neither: Flow Server refuses to start with an admission
        # target and no default identity, and an admission target pointing at a
        # Service that was never rendered is worse than no admission at all.
        # `buildCluster` renders the Security Controller unconditionally now --
        # the `service_identity_authority` knob chooses which authority backs
        # it, not whether it exists -- and always sets `sim_api.base_url`, so
        # this condition holds on every rendered cluster. It is kept as a guard
        # rather than dropped because a ConfigMap assembled by anything other
        # than `buildCluster` would otherwise render a target for a Service
        # that is not there.
        if str(ctx.config.get("sim_api.base_url", "")).strip():
            control_namespace = _resolveControlNamespace(control_namespace="", ctx=ctx)
            args.append(
                "--security-controller-target=tcp://"
                f"{kubernetesIdentity.qualifyInClusterServiceHost(serviceHost=SECURITY_CONTROLLER_SERVICE_NAME, namespace=control_namespace)}"
                f":{SECURITY_CONTROLLER_API_PORT}"
            )
            args.append(
                "--cluster-default-workload-identity="
                f"{str(ctx.config.get('cluster.default_workload_identity', ''))}"
            )
        pod_spec: dict[str, object] = {
            "containers": [
                {
                    "name": "flow-server",
                    "image": image,
                    "imagePullPolicy": "Always",
                    "envFrom": [{"configMapRef": {"name": "lumeflow-runtime-config"}}],
                    "args": args,
                    "ports": [{"name": "grpc", "containerPort": 50070}],
                    "readinessProbe": readinessProbe,
                    "livenessProbe": livenessProbe,
                    "resources": _shapeResources(ctx, "flowServer"),
                }
            ]
        }
        # Flow Server obtains its own Lumesof credential from the Security
        # Controller's exchange with a projected ServiceAccount token, exactly as
        # an operator pod does (operator design §17.3, Security Controller design
        # §8.3). The ambient Kubernetes API token setting is untouched: this is an
        # additional, audience-scoped credential, not a relaxation.
        flow_server_container = pod_spec["containers"][0]
        pod_spec["volumes"] = [
            *list(pod_spec.get("volumes", [])),
            namespacePosture.identityTokenVolume(),
        ]
        flow_server_container["volumeMounts"] = [
            *list(flow_server_container.get("volumeMounts", [])),
            namespacePosture.identityTokenVolumeMount(),
        ]
        _addServerTlsConfig(
            ctx,
            podSpec=pod_spec,
            container=pod_spec["containers"][0],
            component_id="flow-server",
        )
        _addClientTlsConfig(
            ctx,
            podSpec=pod_spec,
            container=pod_spec["containers"][0],
        )
        resources: list[K8sResource] = []
        # The Security Controller admits the Flow Server by this ServiceAccount
        # name in the control namespace, on every provider. A Pod left on
        # `default` is refused at the token exchange.
        service_account_metadata: dict[str, object] = {
            "name": namespacePosture.FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        }
        flow_server_service_account: K8sResource = {
            "apiVersion": "v1",
            "kind": "ServiceAccount",
            "metadata": service_account_metadata,
        }
        pull_secrets = _operatorImagePullSecrets(ctx)
        if pull_secrets:
            flow_server_service_account["imagePullSecrets"] = [
                dict(entry) for entry in pull_secrets
            ]
            pod_spec["imagePullSecrets"] = [dict(entry) for entry in pull_secrets]
        resources.append(flow_server_service_account)
        pod_spec["serviceAccountName"] = namespacePosture.FLOW_SERVER_SERVICE_ACCOUNT_NAME
        return [
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "flow-server"},
                "spec": {
                    "replicas": 1,
                    # Recreate, not the RollingUpdate default, for the same
                    # reason the Security Controller has it: Flow Server is a
                    # single-writer process. Its per-job launch gate, which
                    # serializes operator launches against that job's release,
                    # is in-process state, and a rolling update starts the new
                    # pod before the old one exits -- for that window two Flow
                    # Servers hold two independent gates over the same jobs and
                    # neither one's release stops the other's launches.
                    # `replicas: 1` alone does not prevent it: the surge
                    # replica is what the default strategy adds.
                    "strategy": {"type": "Recreate"},
                    "selector": {"matchLabels": {"app": "flow-server"}},
                    "template": {
                        "metadata": {
                            "labels": {"app": "flow-server"},
                            "annotations": _deployRevisionAnnotations(ctx),
                        },
                        "spec": requireControlPool(pod_spec),
                    },
                },
            },
            *resources,
            _clusterIpServiceManifest(
                name="flow-server", app="flow-server", port=_FLOW_SERVER_GRPC_PORT
            ),
        ]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []

    def tlsServerRequirements(self, ctx: BuildContext) -> tuple[TlsServerRequirement, ...]:
        _ = ctx
        return (
            TlsServerRequirement(
                component_id=self.componentId(),
                requirement_id="grpc",
                secret_name="flow-server-tls",
                service_names=("flow-server",),
                include_external_hosts=True,
                include_internal_hosts=True,
                port=50070,
            ),
        )


#: The managed cluster API gateway (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md §8).
CLUSTER_API_COMPONENT_ID = "cluster-api"
CLUSTER_API_SERVICE_NAME = "cluster-api"
CLUSTER_API_HTTP_PORT = 8080
CLUSTER_API_HTTP_PORT_NAME = "http"
CLUSTER_API_SERVICE_PORT = 80
CLUSTER_API_MIN_SDK_VERSION_CONFIG_KEY = "cluster_api.min_sdk_version"
_CLUSTER_API_DEFAULT_MIN_SDK_VERSION = "0"
#: The public origin listener (design §7): TLS with a required client
#: certificate, terminated in the gateway pod.
CLUSTER_API_ORIGIN_PORT = 8443
CLUSTER_API_ORIGIN_PORT_NAME = "origin"
CLUSTER_API_ORIGIN_SERVICE_NAME = "cluster-api-origin"
CLUSTER_API_ORIGIN_SERVICE_PORT = 443
#: The origin Secret the Security Controller writes and the gateway mounts.
CLUSTER_API_ORIGIN_SECRET_NAME = "cluster-api-origin"
CLUSTER_API_ORIGIN_SECRET_VOLUME_NAME = "cluster-api-origin"
CLUSTER_API_ORIGIN_SECRET_MOUNT_PATH = "/etc/lumeflow/origin"
CLUSTER_API_ORIGIN_WRITER_ROLE_NAME = "cluster-api-origin-writer"
#: `private` (the default) or `public`: whether the cluster renders the origin's
#: `LoadBalancer` Service. Cluster Manager sets it from its cluster row.
CLUSTER_API_REACHABILITY_CONFIG_KEY = "cluster_api.reachability"
#: The origin environment domain the Security Controller derives its origin
#: hostname under (`--origin-environment-domain`); Cluster Manager sets it.
ORIGIN_ENVIRONMENT_DOMAIN_CONFIG_KEY = "origin.environment_domain"
#: The Security Controller's token environment, a `TokenEnv` (unified design
#: §4.5), rendered as its container environment; `buildCluster` sets it.
TOKEN_ENV_CONFIG_KEY = "security_controller.token_env"
CLUSTER_API_REACHABILITY_PRIVATE = "private"
CLUSTER_API_REACHABILITY_PUBLIC = "public"
#: Comma-separated browser origins the gateway answers CORS for (design §9,
#: "Browser access"); empty or unset renders none. Cluster Manager sets it.
CLUSTER_API_CORS_ORIGINS_CONFIG_KEY = "cluster_api.cors_origins"
#: The gateway's own ServiceAccount, and the namespaced Role and RoleBinding
#: that let it read pods in the control namespace for `GET /v1/podhealth`.
CLUSTER_API_SERVICE_ACCOUNT_NAME = "cluster-api"
CLUSTER_API_POD_READER_ROLE_NAME = "cluster-api-pod-reader"
# The origin Secret mounts `0400`, owned by root; the gateway runs as appuser
# (gid 1001, see `_SUBSTRATE_FS_GROUP`). With `fsGroup` the kubelet gives the
# Secret's files that group and adds group read, so only the gateway's process
# reads them.
_CLUSTER_API_FS_GROUP = 1001


@dataclass(frozen=True)
class ClusterApiGatewayComponent:
    """`cluster-api`, the FastAPI gateway in front of the cluster's services.

    A StatefulSet with one replica, never two pods (design §11.1): the gateway
    owns the cluster's synchronous invocation sessions, and two processes
    polling one return-consumer handle ack each other's unknown traces. A
    StatefulSet keeps at most one pod per identity: it creates `cluster-api-0`'s
    replacement only after the old pod is gone from the API, whether the pod
    was rolled, deleted, evicted or its node drained. A Deployment with the
    `Recreate` strategy ordered termination before creation for a rollout
    only; on a delete, an eviction or a drain its ReplicaSet created the
    replacement at once, while the old pod was still Terminating. The residual
    is a force delete (`--grace-period=0 --force`) of the pod, or the deletion
    of the Node object of a partitioned node: the API forgets the pod while its
    process may still run, and the StatefulSet then starts a second one.

    The `cluster-api` Service is `ClusterIP` on every provider: the in-cluster
    path, plain HTTP, which the probes and in-cluster clients use on every
    cluster.

    The public origin (§7, §13) is a second listener in the same container,
    `--origin-bind` on port 8443 (`origin`): TLS terminated in the pod.
    Clients connect directly and present no certificate: the origin requests
    none. Its material is the origin Secret `cluster-api-origin` in the
    control namespace, mounted at `/etc/lumeflow/origin`
    (`--origin-secret-dir`), whose two keys the gateway reads are the
    contract with the Security Controller: `tls.crt` (the chain, PEM, leaf
    first) and `tls.key` (PKCS#8 PEM), the only keys the Security Controller
    writes. A retired `client-ca-bundle.crt` key an earlier Security Controller
    image wrote is ignored, present or not. The
    Secret is rendered on every cluster, reachable or private, as
    `Opaque` with no data, so a deploy creates it and a redeploy (client-side
    `kubectl apply`) keeps what the Security Controller wrote; the gateway
    treats it empty as no certificate and leaves the origin unbound. The Role
    `cluster-api-origin-writer` grants the Security Controller's
    ServiceAccount `get` and `update` on that one Secret, by name, and
    nothing else. The listener, the mount and the Secret are rendered on
    every cluster; only a `public` cluster (`cluster_api.reachability`,
    `private` by default) also renders the `LoadBalancer` Service
    `cluster-api-origin`: IPv4 single-stack (§6.3), port 443 to the origin
    port.

    The internal targets are the Service addresses the cluster's own clients
    already dial: Flow Server and Config Query Server by Service name, as Flow
    Server dials Config Query, and OpNet Manager through the
    `OPNET_MANAGER_TARGET` value the runtime ConfigMap publishes. With internal
    TLS on they are `tls://`, and the gateway's Flow Server client trusts the
    cluster CA mounted the way `_addClientTlsConfig` mounts it for Flow Server;
    the gateway's own listener stays plain HTTP.

    The mounted `grpc-ca-bundle` CA is passed to the Flow Server client as
    `--flow-server-ca-cert` and to the OpNet Manager client (async inject) as
    `--opnet-manager-ca-cert`. `--config-query-target` also renders as
    `tls://` under internal TLS, and so do the substrate data-plane targets
    Config Query exports; every one of those servers' certificates is issued
    by the same cluster-internal CA (`_provisionClusterTlsSecrets` issues every
    `TlsServerRequirement` from one chain), so the gateway's sync sessions
    trust them with the CA it is passed as `--flow-server-ca-cert`, and Config
    Query needs no flag of its own.

    The reusable cluster capability (design §10.2) follows the cluster's
    service identity authority, decided exactly as `SecurityControllerComponent`
    decides `fake`: from this component's `service_identity_authority`, which
    `buildCluster` sets from `cluster.service_identity_authority`. The env
    `CLUSTER_API_SERVICE_IDENTITY_AUTHORITY` carries it on every cluster (the
    binary refuses to start without it), and on `lumesof` only
    `CLUSTER_API_CTS_BASE_URL` carries `cts_api.base_url`, the frontend whose
    `GET /v1/jwks` the protected routes verify against. `LUMESOF_CTS_ISSUER`,
    the one `iss` those tokens may carry (unified design §4.5), comes from the
    token environment `buildCluster` resolved for the Security Controller
    (`TOKEN_ENV_CONFIG_KEY`): the deploying environment's in `lumesof` mode, the
    fake set's in `fake` mode, where the binary does not read it. `fake` renders
    no CTS URL. `CLUSTER_API_ALLOWED_ORIGINS` carries `cluster_api.cors_origins` when
    it is set, and `CLUSTER_API_CONTROL_NAMESPACE` the control namespace.

    `GET /v1/podhealth` reads pods through the Kubernetes API (design §9, §13),
    so the gateway runs as its own ServiceAccount `cluster-api`, with its token
    mounted, bound by the Role `cluster-api-pod-reader` to `get` and `list` on
    pods in the control namespace and nothing else.
    """

    #: The cluster's identity authority (Security Controller design §8.7). The
    #: default is `lumesof`, as `SecurityControllerComponent`'s is: a bare
    #: component verifies capabilities rather than leaving its routes open.
    service_identity_authority: str = SERVICE_IDENTITY_AUTHORITY_LUMESOF

    def componentId(self) -> str:
        return CLUSTER_API_COMPONENT_ID

    def dependencies(self) -> tuple[str, ...]:
        return ("runtime-config", "config-query-server", "opnet-server", "flow-server")

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        return ComponentDeployPolicy(
            wait_rules=(
                ComponentWaitRule(
                    wait_type="statefulset_rollout",
                    resource_kind="StatefulSet",
                    resource_name=CLUSTER_API_COMPONENT_ID,
                    timeout_seconds=300,
                ),
            ),
            stabilization_seconds=10,
        )

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        image = str(
            ctx.config.get(
                "images.cluster_api",
                _imageRef(ctx, image_path=releaseImageByKey("cluster_api").image_path),
            )
        )
        cluster_id = ctx.cluster_id.strip() or _DEFAULT_CLUSTER_ID
        min_sdk_version = (
            str(
                ctx.config.get(
                    CLUSTER_API_MIN_SDK_VERSION_CONFIG_KEY, _CLUSTER_API_DEFAULT_MIN_SDK_VERSION
                )
            ).strip()
            or _CLUSTER_API_DEFAULT_MIN_SDK_VERSION
        )
        opnet_manager_target = str(
            ctx.config.get(
                "OPNET_MANAGER_TARGET",
                _grpcTarget(ctx, host="opnet-server", port=_OPNET_SERVER_MANAGER_PORT),
            )
        )
        container: dict[str, object] = {
            "name": CLUSTER_API_COMPONENT_ID,
            "image": image,
            "imagePullPolicy": "Always",
            "args": [
                f"--bind=tcp://0.0.0.0:{CLUSTER_API_HTTP_PORT}",
                f"--cluster-id={cluster_id}",
                "--flow-server-target="
                f"{_grpcTarget(ctx, host='flow-server', port=_FLOW_SERVER_GRPC_PORT)}",
                "--config-query-target="
                f"{_grpcTarget(ctx, host='config-query-server', port=_CONFIG_QUERY_SERVER_GRPC_PORT)}",
                f"--opnet-manager-target={opnet_manager_target}",
                f"--min-sdk-version={min_sdk_version}",
                f"--origin-bind=tcp://0.0.0.0:{CLUSTER_API_ORIGIN_PORT}",
                f"--origin-secret-dir={CLUSTER_API_ORIGIN_SECRET_MOUNT_PATH}",
            ],
            "env": [_logLevelEnvEntry(), *self._capabilityEnv(ctx)],
            "ports": [
                {"name": CLUSTER_API_HTTP_PORT_NAME, "containerPort": CLUSTER_API_HTTP_PORT},
                {"name": CLUSTER_API_ORIGIN_PORT_NAME, "containerPort": CLUSTER_API_ORIGIN_PORT},
            ],
            # Readiness fails while Flow Server is unreachable: the gateway
            # then has nothing to serve, and the Service stops sending to it.
            "readinessProbe": {
                "httpGet": {"path": "/readyz", "port": CLUSTER_API_HTTP_PORT_NAME},
                "initialDelaySeconds": 5,
                "periodSeconds": 5,
            },
            "livenessProbe": {
                "httpGet": {"path": "/livez", "port": CLUSTER_API_HTTP_PORT_NAME},
                "initialDelaySeconds": 15,
                "periodSeconds": 10,
            },
            # From the shape. Its memory limit must hold the gateway's 64 MiB
            # default request body limit: one inject or invoke at the limit
            # peaks at about four copies of the body (the cached body, the
            # decoded JSON string, the payload bytes, the protobuf message and
            # its serialization), on top of the interpreter's own baseline.
            "resources": _shapeResources(ctx, "clusterApiGateway"),
        }
        reachability = _clusterApiReachability(ctx)
        _appendVolumeMountIfMissing(
            container,
            name=CLUSTER_API_ORIGIN_SECRET_VOLUME_NAME,
            mountPath=CLUSTER_API_ORIGIN_SECRET_MOUNT_PATH,
        )
        pod_spec: dict[str, object] = {
            "securityContext": {"fsGroup": _CLUSTER_API_FS_GROUP},
            # Its own account, whose token `GET /v1/podhealth` presents to the
            # Kubernetes API; mounted explicitly whatever the account says.
            "serviceAccountName": CLUSTER_API_SERVICE_ACCOUNT_NAME,
            "automountServiceAccountToken": True,
            "containers": [container],
            "volumes": [
                {
                    "name": CLUSTER_API_ORIGIN_SECRET_VOLUME_NAME,
                    "secret": {
                        "secretName": CLUSTER_API_ORIGIN_SECRET_NAME,
                        "defaultMode": 0o400,
                        "optional": False,
                    },
                }
            ],
        }
        if _tlsEnabled(ctx):
            # `_addClientTlsConfig`'s mount, under the gateway's own flag names:
            # the gateway takes one CA flag per client it dials, not
            # `--tls-ca-cert-path`. Config Query and the substrate are trusted
            # through `--flow-server-ca-cert`: the same CA signs them.
            _appendArgIfMissing(container, f"--flow-server-ca-cert={_TLS_CA_CERT_PATH}")
            _appendArgIfMissing(container, f"--opnet-manager-ca-cert={_TLS_CA_CERT_PATH}")
            _appendVolumeMountIfMissing(
                container, name=_TLS_CA_VOLUME_NAME, mountPath=_TLS_CA_MOUNT_PATH
            )
            _appendVolumeIfMissing(
                pod_spec, name=_TLS_CA_VOLUME_NAME, secretName=_tlsCaSecretName(ctx)
            )
        # The pod leaves the namespace `default` account the deploy patches with
        # the pull Secret, so it carries the Secret itself, as Flow Server does.
        pull_secrets = _operatorImagePullSecrets(ctx)
        if pull_secrets:
            pod_spec["imagePullSecrets"] = [dict(entry) for entry in pull_secrets]
        return [
            *self._buildPodReaderAccount(ctx, pull_secrets=pull_secrets),
            {
                "apiVersion": "apps/v1",
                "kind": "StatefulSet",
                "metadata": {"name": CLUSTER_API_COMPONENT_ID},
                "spec": {
                    # A StatefulSet, not a Deployment: see the class docstring.
                    # One identity, so at most one pod, on a rollout and on a
                    # delete, an eviction or a drain alike.
                    "serviceName": CLUSTER_API_SERVICE_NAME,
                    "replicas": 1,
                    # Parallel: OrderedReady never updates a pod that runs but
                    # never became Ready, so a fixed image could not replace it.
                    "podManagementPolicy": "Parallel",
                    "updateStrategy": {"type": "RollingUpdate"},
                    "selector": {"matchLabels": {"app": CLUSTER_API_COMPONENT_ID}},
                    "template": {
                        "metadata": {
                            "labels": {"app": CLUSTER_API_COMPONENT_ID},
                            "annotations": _deployRevisionAnnotations(ctx),
                        },
                        "spec": requireControlPool(pod_spec),
                    },
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {
                    "name": CLUSTER_API_SERVICE_NAME,
                    "labels": {"service-role": "internal"},
                },
                "spec": {
                    "type": "ClusterIP",
                    "selector": {"app": CLUSTER_API_COMPONENT_ID},
                    "ports": [
                        {
                            "name": CLUSTER_API_HTTP_PORT_NAME,
                            "port": CLUSTER_API_SERVICE_PORT,
                            "targetPort": CLUSTER_API_HTTP_PORT_NAME,
                            "protocol": "TCP",
                        }
                    ],
                },
            },
            *self._buildOriginSecretAndWriterRole(ctx),
            *(
                [self._buildOriginService()]
                if reachability == CLUSTER_API_REACHABILITY_PUBLIC
                else []
            ),
        ]

    def _capabilityEnv(self, ctx: BuildContext) -> list[dict[str, object]]:
        """The authority, CTS URL (`lumesof` only), CTS issuer, CORS origins
        (when set) and control namespace, as the binary's `CLUSTER_API_*`
        variables and `LUMESOF_CTS_ISSUER`."""
        env: list[dict[str, object]] = [
            {
                "name": "CLUSTER_API_SERVICE_IDENTITY_AUTHORITY",
                "value": self.service_identity_authority,
            }
        ]
        if self.service_identity_authority != SERVICE_IDENTITY_AUTHORITY_FAKE:
            env.append(
                {
                    "name": "CLUSTER_API_CTS_BASE_URL",
                    "value": str(ctx.config.get("cts_api.base_url", "")).strip(),
                }
            )
        # Nothing when the config carries no token environment: a `lumesof`
        # gateway then stops at startup naming the variable it misses.
        env.extend(
            _tokenEnvEntries(ctx.config.get(TOKEN_ENV_CONFIG_KEY), names=(CTS_ISSUER_ENV,))
        )
        cors_origins = str(ctx.config.get(CLUSTER_API_CORS_ORIGINS_CONFIG_KEY, "") or "").strip()
        if cors_origins:
            env.append({"name": "CLUSTER_API_ALLOWED_ORIGINS", "value": cors_origins})
        env.append(
            {
                "name": "CLUSTER_API_CONTROL_NAMESPACE",
                "value": _resolveControlNamespace(control_namespace="", ctx=ctx),
            }
        )
        return env

    def _buildPodReaderAccount(
        self, ctx: BuildContext, *, pull_secrets: list[dict[str, str]]
    ) -> list[K8sResource]:
        """The gateway's ServiceAccount and its pod-reading Role and RoleBinding.

        `get` and `list` on pods in the control namespace, no `resourceNames`
        (the pods' names change with every rollout), no `watch`, and nothing
        else (design §13).
        """
        controlNamespace = _resolveControlNamespace(control_namespace="", ctx=ctx)
        account: K8sResource = {
            "apiVersion": "v1",
            "kind": "ServiceAccount",
            "metadata": {"name": CLUSTER_API_SERVICE_ACCOUNT_NAME},
            "automountServiceAccountToken": True,
        }
        if pull_secrets:
            account["imagePullSecrets"] = [dict(entry) for entry in pull_secrets]
        return [
            account,
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "Role",
                "metadata": {
                    "name": CLUSTER_API_POD_READER_ROLE_NAME,
                    "namespace": controlNamespace,
                },
                "rules": [
                    {"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list"]}
                ],
            },
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "RoleBinding",
                "metadata": {
                    "name": CLUSTER_API_POD_READER_ROLE_NAME,
                    "namespace": controlNamespace,
                },
                "roleRef": {
                    "apiGroup": "rbac.authorization.k8s.io",
                    "kind": "Role",
                    "name": CLUSTER_API_POD_READER_ROLE_NAME,
                },
                "subjects": [
                    {
                        "kind": "ServiceAccount",
                        "name": CLUSTER_API_SERVICE_ACCOUNT_NAME,
                        "namespace": controlNamespace,
                    }
                ],
            },
        ]

    def _buildOriginSecretAndWriterRole(self, ctx: BuildContext) -> list[K8sResource]:
        """The empty origin Secret and the Security Controller's grant on it.

        No `data`: the Security Controller fills it, and client-side
        `kubectl apply` leaves data the manifest never named. `get` and
        `update` by `resourceNames` only, as `SecurityControllerComponent`
        grants its pull-Secret read: no `create` or `delete`, so the name
        stays occupied and the controller cannot free it for a Secret of
        another type (Security Controller design §6.1).
        """
        controlNamespace = _resolveControlNamespace(control_namespace="", ctx=ctx)
        return [
            {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": CLUSTER_API_ORIGIN_SECRET_NAME},
                "type": "Opaque",
            },
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "Role",
                "metadata": {
                    "name": CLUSTER_API_ORIGIN_WRITER_ROLE_NAME,
                    "namespace": controlNamespace,
                },
                "rules": [
                    {
                        "apiGroups": [""],
                        "resources": ["secrets"],
                        "verbs": ["get", "update"],
                        "resourceNames": [CLUSTER_API_ORIGIN_SECRET_NAME],
                    }
                ],
            },
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "RoleBinding",
                "metadata": {
                    "name": CLUSTER_API_ORIGIN_WRITER_ROLE_NAME,
                    "namespace": controlNamespace,
                },
                "roleRef": {
                    "apiGroup": "rbac.authorization.k8s.io",
                    "kind": "Role",
                    "name": CLUSTER_API_ORIGIN_WRITER_ROLE_NAME,
                },
                "subjects": [
                    {
                        "kind": "ServiceAccount",
                        "name": SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
                        "namespace": controlNamespace,
                    }
                ],
            },
        ]

    def _buildOriginService(self) -> K8sResource:
        """The origin's public `LoadBalancer` Service: IPv4 only (§6.3; IPv6 is §21 O10).

        L4 passthrough: TLS terminates in the pod. `externalTrafficPolicy:
        Local` keeps the client's source address, which the gateway's
        per-IP rate limit keys on (§9 "Origin limits"); with one replica,
        only the gateway's node passes the load balancer's health check.
        Restricting sources is defence in depth, not here. Cluster Manager
        renders no limit settings: the gateway's defaults apply.
        """
        return {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {
                "name": CLUSTER_API_ORIGIN_SERVICE_NAME,
                "labels": {"service-role": "public-origin"},
            },
            "spec": {
                "type": "LoadBalancer",
                "externalTrafficPolicy": "Local",
                "ipFamilyPolicy": "SingleStack",
                "ipFamilies": ["IPv4"],
                "selector": {"app": CLUSTER_API_COMPONENT_ID},
                "ports": [
                    {
                        "name": CLUSTER_API_ORIGIN_PORT_NAME,
                        "port": CLUSTER_API_ORIGIN_SERVICE_PORT,
                        "targetPort": CLUSTER_API_ORIGIN_PORT_NAME,
                        "protocol": "TCP",
                    }
                ],
            },
        }

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


def _clusterApiReachability(ctx: BuildContext) -> str:
    """`cluster_api.reachability`, `private` when unset; `ValueError` on any other value."""
    return clusterApiReachabilityFromConfig(ctx.config)


def clusterApiReachabilityFromConfig(config: Mapping[str, object]) -> str:
    """`cluster_api.reachability` of `config`, `private` when unset; `ValueError`
    on any other value. The one reading of the key: the gateway's render and the
    deploy's load-balancer phase both go through it."""
    raw = config.get(CLUSTER_API_REACHABILITY_CONFIG_KEY, CLUSTER_API_REACHABILITY_PRIVATE)
    reachability = str(raw).strip().lower() or CLUSTER_API_REACHABILITY_PRIVATE
    if reachability not in (CLUSTER_API_REACHABILITY_PRIVATE, CLUSTER_API_REACHABILITY_PUBLIC):
        raise ValueError(
            f"{CLUSTER_API_REACHABILITY_CONFIG_KEY} must be "
            f"{CLUSTER_API_REACHABILITY_PRIVATE!r} or {CLUSTER_API_REACHABILITY_PUBLIC!r}, "
            f"got {raw!r}"
        )
    return reachability


#: The control namespace's NetworkPolicies (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md
#: section 13): default-deny ingress, then one allowance per server for exactly
#: the clients that dial it.
CONTROL_NETWORK_POLICY_COMPONENT_ID = "control-network-policy"
CONTROL_DEFAULT_DENY_INGRESS_POLICY_NAME = "control-default-deny-ingress"
CLUSTER_API_EGRESS_POLICY_NAME = "cluster-api-egress"
#: The cluster's `default/kubernetes` Endpoints, as a list of
#: `{"ip": str, "port": int}`: the addresses and port the gateway's API-server
#: egress admits (`ControlNamespaceNetworkPolicyComponent`). The deploy reads
#: them just before it renders; absent or empty renders no API-server rule.
CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY = "cluster_api.kube_api_endpoints"
#: The Capability Token Service's port, the gateway's only public egress, on
#: `lumesof` clusters only (`GET /v1/jwks`, design §10.2).
CLUSTER_API_CTS_EGRESS_PORT = 443
_EXECUTOR_CONTROL_GRPC_PORT = 50071
_FLOW_DB_HA_POD_SELECTOR = {"cnpg.io/cluster": _CNPG_CLUSTER_NAME}


@dataclass(frozen=True)
class ControlNamespaceNetworkPolicyComponent:
    """The NetworkPolicies of the control namespace's internal call graph.

    Design §13: the gateway is the only component anything outside the cluster
    reaches, and the rest of the graph is what the cluster's own clients dial.
    `control-default-deny-ingress` isolates every Pod in the namespace for
    ingress; each policy after it admits one server's clients on its ports:

    | Server | Clients |
    | :- | :- |
    | `cluster-api` | anyone on the origin port (the `cluster-api-origin` load balancer); the control namespace on the HTTP port |
    | Flow Server | the gateway |
    | Config Query Server | Flow Server, OpNet Manager, Executor Control, the gateway |
    | OpNet Manager | Flow Server, the gateway, operator Pods in identity namespaces |
    | substrate replicas | each other (raft, manager, node), OpNet Manager, the gateway and identity namespaces (node port) |
    | Executor Control | Flow Server |
    | flow-db | the control namespace (Flow Server, OpNet Manager, the Security Controller and the schema Jobs) |
    | fake identity authority (`fake` mode) | the Security Controller |

    The Security Controller's own allowance (identity namespaces and Flow
    Server) is `SecurityControllerComponent`'s, unchanged. Ingress from the
    node -- the kubelet's probes -- is not subject to these policies on the
    providers' policy engines, and `kubectl port-forward` reaches the Pod
    through its own loopback, so the local port-forward to `cluster-api` keeps
    working.

    `cluster-api-egress` limits the gateway to cluster DNS, the four services
    it dials, and two more rules (design §9, §10.2, §13):

    - The Kubernetes API server, for `GET /v1/podhealth`: an `ipBlock` `/32`
      (`/128`) for each address of the cluster's `default/kubernetes`
      Endpoints, on their one real port. The policy engines judge the address
      the `kubernetes` Service's ClusterIP translates to, which is exactly
      those Endpoints, so the deploy reads them just before it renders
      (`cluster_api.kube_api_endpoints`). Absent, no rule is rendered: never
      an any-address fallback.
    - On a `lumesof` cluster only, the Capability Token Service's
      `GET /v1/jwks`: TCP 443 to the public Internet, excluding exactly the
      operators' public-egress exclusion
      (`namespace_posture.PUBLIC_EGRESS_EXCEPT_CIDRS`), so no Pod or Service
      range is inside it. A `fake` cluster has no CTS and renders no such rule.

    The policies hold only where NetworkPolicy is enforced: GKE clusters
    created with Dataplane V2 (every cluster since #7968) and the
    local profile's Calico. Every policy is rendered in this one component so
    one apply installs the deny together with its allowances.
    """

    def componentId(self) -> str:
        return CONTROL_NETWORK_POLICY_COMPONENT_ID

    def dependencies(self) -> tuple[str, ...]:
        return ("namespace",)

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        def _inNamespace(app: str) -> dict[str, object]:
            return {"podSelector": {"matchLabels": {"app": app}}}

        identity_namespaces = {"namespaceSelector": namespacePosture.identityNamespaceSelector()}
        substrate_pods = {"matchLabels": {"opnet-substrate-cluster": "opnet-substrate"}}

        def _tcp(*ports: int) -> list[dict[str, object]]:
            return [{"protocol": "TCP", "port": int(port)} for port in ports]

        policies: list[K8sResource] = [
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {"name": CONTROL_DEFAULT_DENY_INGRESS_POLICY_NAME},
                # An empty podSelector with Ingress and no rules isolates every
                # Pod in the namespace for ingress.
                "spec": {"podSelector": {}, "policyTypes": ["Ingress"]},
            },
            _ingressPolicy(
                name="cluster-api-ingress",
                podSelector={"matchLabels": {"app": CLUSTER_API_COMPONENT_ID}},
                rules=[
                    # The public origin: the load balancer forwards from any
                    # address, and the listener itself requires the client
                    # certificate (design §7). Rendered on private clusters too,
                    # where no Service exposes the port, so a reachability
                    # change needs no policy change.
                    {"ports": _tcp(CLUSTER_API_ORIGIN_PORT)},
                    {
                        "from": [{"podSelector": {}}],
                        "ports": _tcp(CLUSTER_API_HTTP_PORT),
                    },
                ],
            ),
            _ingressPolicy(
                name="flow-server-ingress",
                podSelector={"matchLabels": {"app": "flow-server"}},
                rules=[
                    {
                        "from": [_inNamespace(CLUSTER_API_COMPONENT_ID)],
                        "ports": _tcp(_FLOW_SERVER_GRPC_PORT),
                    }
                ],
            ),
            _ingressPolicy(
                name="config-query-server-ingress",
                podSelector={"matchLabels": {"app": "config-query-server"}},
                rules=[
                    {
                        "from": [
                            _inNamespace("flow-server"),
                            _inNamespace("opnet-server"),
                            _inNamespace("executor-control"),
                            _inNamespace(CLUSTER_API_COMPONENT_ID),
                        ],
                        "ports": _tcp(_CONFIG_QUERY_SERVER_GRPC_PORT),
                    }
                ],
            ),
            _ingressPolicy(
                name="opnet-server-ingress",
                podSelector={"matchLabels": {"app": "opnet-server"}},
                rules=[
                    # The OpNet controller: Flow Server and the operator
                    # sidecars. The gateway is not a controller client.
                    {
                        "from": [
                            _inNamespace("flow-server"),
                            identity_namespaces,
                        ],
                        "ports": _tcp(_OPNET_SERVER_GRPC_PORT),
                    },
                    # OpNet Manager: the control plane alone, never an
                    # operator Pod, because its RPCs return node bind tokens
                    # and the controller node's connection IDs (substrate
                    # design section 16, boundary design section 13).
                    {
                        "from": [
                            _inNamespace("flow-server"),
                            _inNamespace(CLUSTER_API_COMPONENT_ID),
                        ],
                        "ports": _tcp(_OPNET_SERVER_MANAGER_PORT),
                    },
                    # The hibernation RPCs: Flow Server alone, so the port
                    # names the caller (substrate design section 5.3), as
                    # `opnet-substrate-ingress` admits only opnet-server to the
                    # substrate's manager port.
                    {
                        "from": [_inNamespace("flow-server")],
                        "ports": _tcp(_OPNET_SERVER_HIBERNATION_PORT),
                    },
                ],
            ),
            _ingressPolicy(
                name="opnet-substrate-ingress",
                podSelector=substrate_pods,
                rules=[
                    # Raft, leader forwarding and redirects between replicas.
                    {"from": [{"podSelector": substrate_pods}]},
                    {
                        "from": [_inNamespace("opnet-server")],
                        "ports": _tcp(
                            BraftOpnetSubstrateComponent.manager_port,
                            BraftOpnetSubstrateComponent.node_port,
                        ),
                    },
                    {
                        "from": [_inNamespace(CLUSTER_API_COMPONENT_ID), identity_namespaces],
                        "ports": _tcp(BraftOpnetSubstrateComponent.node_port),
                    },
                ],
            ),
            _ingressPolicy(
                name="executor-control-ingress",
                podSelector={"matchLabels": {"app": "executor-control"}},
                rules=[
                    {
                        "from": [_inNamespace("flow-server")],
                        "ports": _tcp(_EXECUTOR_CONTROL_GRPC_PORT),
                    }
                ],
            ),
            self._flowDbIngressPolicy(ctx),
        ]
        if (
            str(ctx.config.get("cluster.service_identity_authority", DEFAULT_SERVICE_IDENTITY_AUTHORITY))
            == SERVICE_IDENTITY_AUTHORITY_FAKE
        ):
            policies.append(
                _ingressPolicy(
                    name="fake-identity-authority-ingress",
                    podSelector={"matchLabels": {"app": FAKE_IDENTITY_AUTHORITY_COMPONENT_ID}},
                    rules=[
                        {
                            "from": [_inNamespace(SECURITY_CONTROLLER_COMPONENT_ID)],
                            "ports": _tcp(FAKE_IDENTITY_AUTHORITY_PORT),
                        }
                    ],
                )
            )
        policies.append(self._clusterApiEgressPolicy(ctx))
        return policies

    def _flowDbIngressPolicy(self, ctx: BuildContext) -> K8sResource:
        """Every Pod in the control namespace may reach the database: its
        clients are Flow Server, OpNet Manager, the Security Controller and the
        schema Jobs, whose Pods carry no common label. Under `ha` the
        CloudNativePG instances replicate among themselves (same namespace)
        and the operator calls them from its own namespace."""
        if str(ctx.config.get("flow_db.ha_profile", FLOW_DB_PROFILE_SINGLE)).strip().lower() == FLOW_DB_PROFILE_HA:
            return _ingressPolicy(
                name="flow-db-ingress",
                podSelector={"matchLabels": dict(_FLOW_DB_HA_POD_SELECTOR)},
                rules=[
                    {
                        "from": [
                            {"podSelector": {}},
                            {"namespaceSelector": namespacePosture.namespaceSelector(_CNPG_OPERATOR_NAMESPACE)},
                        ]
                    }
                ],
            )
        return _ingressPolicy(
            name="flow-db-ingress",
            podSelector={"matchLabels": {"app": FLOW_DB_SERVICE_NAME}},
            rules=[
                {
                    "from": [{"podSelector": {}}],
                    "ports": [{"protocol": "TCP", "port": FLOW_DB_PORT}],
                }
            ],
        )

    def _clusterApiEgressPolicy(self, ctx: BuildContext) -> K8sResource:
        def _toApp(app: str, port: int) -> dict[str, object]:
            return {
                "to": [{"podSelector": {"matchLabels": {"app": app}}}],
                "ports": [{"protocol": "TCP", "port": port}],
            }

        return {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {"name": CLUSTER_API_EGRESS_POLICY_NAME},
            "spec": {
                "podSelector": {"matchLabels": {"app": CLUSTER_API_COMPONENT_ID}},
                "policyTypes": ["Egress"],
                "egress": [
                    namespacePosture.clusterDnsEgressRule(),
                    _toApp("flow-server", _FLOW_SERVER_GRPC_PORT),
                    _toApp("config-query-server", _CONFIG_QUERY_SERVER_GRPC_PORT),
                    # OpNet Manager (async inject); the gateway is not an
                    # OpNet controller client (boundary design section 13).
                    _toApp("opnet-server", _OPNET_SERVER_MANAGER_PORT),
                    {
                        "to": [
                            {
                                "podSelector": {
                                    "matchLabels": {"opnet-substrate-cluster": "opnet-substrate"}
                                }
                            }
                        ],
                        "ports": [
                            {"protocol": "TCP", "port": BraftOpnetSubstrateComponent.node_port}
                        ],
                    },
                    *_kubeApiEgressRules(ctx),
                    *_ctsEgressRules(ctx),
                ],
            },
        }

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []


def clusterApiKubeApiEndpointsFromConfig(
    config: Mapping[str, object],
) -> tuple[KubeApiEndpoint, ...]:
    """`cluster_api.kube_api_endpoints`, validated: each entry an IP address
    and a TCP port. Absent or empty is `()`; anything malformed raises
    `ValueError` rather than rendering a rule wider than the Endpoints."""
    raw = config.get(CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY) or ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, (list, tuple)):
        raise ValueError(
            f"{CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY} must be a list of "
            f"{{ip, port}}, got {type(raw).__name__}"
        )
    endpoints: list[KubeApiEndpoint] = []
    for entry in raw:
        if isinstance(entry, KubeApiEndpoint):
            ip, port = entry.ip, entry.port
        elif isinstance(entry, Mapping):
            ip, port = entry.get("ip"), entry.get("port")
        else:
            raise ValueError(
                f"{CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY} entry {entry!r} is not {{ip, port}}"
            )
        try:
            address = ipaddress.ip_address(str(ip).strip())
        except ValueError as error:
            raise ValueError(
                f"{CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY} entry {entry!r}: {ip!r} is not an IP address"
            ) from error
        if isinstance(port, bool) or not isinstance(port, int) or not 0 < port < 65536:
            raise ValueError(
                f"{CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY} entry {entry!r}: {port!r} is not a TCP port"
            )
        endpoint = KubeApiEndpoint(ip=str(address), port=port)
        if endpoint not in endpoints:
            endpoints.append(endpoint)
    return tuple(endpoints)


def _kubeApiEgressRules(ctx: BuildContext) -> list[dict[str, object]]:
    """The gateway's egress to the API server: one rule, a host-length
    `ipBlock` per Endpoints address and the Endpoints' port(s); none when the
    deploy supplied no Endpoints."""
    endpoints = clusterApiKubeApiEndpointsFromConfig(ctx.config)
    if not endpoints:
        return []
    addresses: list[str] = []
    ports: list[int] = []
    for endpoint in endpoints:
        address = ipaddress.ip_address(endpoint.ip)
        cidr = f"{address}/{address.max_prefixlen}"
        if cidr not in addresses:
            addresses.append(cidr)
        if endpoint.port not in ports:
            ports.append(endpoint.port)
    return [
        {
            "to": [{"ipBlock": {"cidr": cidr}} for cidr in addresses],
            "ports": [{"protocol": "TCP", "port": port} for port in ports],
        }
    ]


def _ctsEgressRules(ctx: BuildContext) -> list[dict[str, object]]:
    """The gateway's egress to CTS, `lumesof` only: public TCP 443 with the
    operators' exact exclusion of private and link-local space."""
    authority = str(
        ctx.config.get("cluster.service_identity_authority", DEFAULT_SERVICE_IDENTITY_AUTHORITY)
    )
    if authority != SERVICE_IDENTITY_AUTHORITY_LUMESOF:
        return []
    return [
        {
            "to": [
                {
                    "ipBlock": {
                        "cidr": namespacePosture.PUBLIC_EGRESS_CIDR,
                        "except": list(namespacePosture.PUBLIC_EGRESS_EXCEPT_CIDRS),
                    }
                }
            ],
            "ports": [{"protocol": "TCP", "port": CLUSTER_API_CTS_EGRESS_PORT}],
        }
    ]


def _ingressPolicy(
    *, name: str, podSelector: dict[str, object], rules: list[dict[str, object]]
) -> K8sResource:
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {"name": name},
        "spec": {
            "podSelector": podSelector,
            "policyTypes": ["Ingress"],
            "ingress": rules,
        },
    }


@dataclass(frozen=True)
class HpaComponent:
    def componentId(self) -> str:
        return "hpa"

    def dependencies(self) -> tuple[str, ...]:
        return (
            "flow-server",
            "opnet-server",
            "executor-control",
        )

    def requiredCapabilities(self) -> tuple[str, ...]:
        return ()

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        _ = ctx
        return [
            self._buildHpaResource(name="flow-server", max_replicas=1),
            self._buildHpaResource(name="opnet-server", max_replicas=1),
            self._buildHpaResource(name="executor-control", max_replicas=1),
        ]

    def _buildHpaResource(self, *, name: str, max_replicas: int) -> K8sResource:
        return {
            "apiVersion": "autoscaling/v2",
            "kind": "HorizontalPodAutoscaler",
            "metadata": {"name": name},
            "spec": {
                "scaleTargetRef": {
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "name": name,
                },
                "minReplicas": 1,
                "maxReplicas": max_replicas,
                "metrics": [
                    {
                        "type": "Resource",
                        "resource": {
                            "name": "cpu",
                            "target": {
                                "type": "Utilization",
                                "averageUtilization": 80,
                            },
                        },
                    }
                ],
            },
        }

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return []
