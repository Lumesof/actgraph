from __future__ import annotations

import base64
import binascii
import dataclasses
import datetime
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from typing import NamedTuple
from typing import Protocol
import hashlib
import hmac
import ipaddress
import json
import logging
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
from urllib import error as urllib_error
from urllib import parse as urllib_parse
from urllib import request as urllib_request
import uuid

from lumecode.actgraph.cluster.apply_deployment_plan import applyDeploymentPlan
from lumecode.actgraph.cluster.deployment_plan_executor import DeploymentPlan
from lumecode.actgraph.cluster.deployment_plan_executor import loadDeploymentPlan
from lumecode.actgraph.cluster.components import (
    FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
    FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE,
    OPERATOR_IMAGE_PULL_SECRET_NAME,
    SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY,
    SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
    SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED,
    CLUSTER_API_ORIGIN_SERVICE_NAME,
    CLUSTER_API_CORS_ORIGINS_CONFIG_KEY,
    CLUSTER_API_REACHABILITY_CONFIG_KEY,
    CLUSTER_API_REACHABILITY_PUBLIC,
    buildClusterApiOriginServiceManifests,
    clusterApiReachabilityFromConfig,
)
from lumecode.actgraph.local_state.local_state import canonicalClusterUuid
from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.cluster.image_pinning import (
    ImageDigestResolver,
    missingReleaseTagMessage,
    pinImageRefs,
    resolveImageDigest,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    BRAFT_OPNET_SIDECAR_IMAGE_PATH,
    DEFAULT_CLUSTER_ID,
    DEFAULT_CLUSTER_NAME,
    DEFAULT_TLS_TRUST_BUNDLE_SECRET_NAME,
    IMAGE_SOURCE_RELEASE,
    SERVICE_IDENTITY_AUTHORITY_FAKE,
    buildCluster,
    buildProvider,
    materializeClusterManifests,
    normalizeServiceIdentityAuthority,
    providerPinnedImageKeys,
    releaseImageTagRef,
    renderedImageRefs,
    resolveCtsBaseUrl,
    requireShape,
    resolveSimApiBaseUrl,
    resolveTokenEnv,
    validateImageOverrides,
)
from lumecode.actgraph.cluster.oci_registry import (
    joinRegistryImage,
    resolveClusterOciRegistryBase,
    validateOciRegistryLoreHost,
)
from lumecode.actgraph.cluster.namespace_posture import (
    IDENTITY_NAMESPACE_INFIX,
    IDENTITY_NAMESPACE_KEY_LENGTH,
    MAX_CONTROL_NAMESPACE_LENGTH,
    MAX_NAMESPACE_NAME_LENGTH,
)
from lumecode.actgraph.cluster.models import CLUSTER_API_LOCAL_PORT
from lumecode.actgraph.cluster.models import clusterApiConnectionGuidance
from lumecode.actgraph.cluster.models import (
    ApplyDeploymentPlanRequest,
    BuildContext,
    DeployRequest,
    KubeApiEndpoint,
    MaterializeClusterManifestsRequest,
    MaterializedCluster,
    SecurityControllerTrust,
    TlsServerRequirement,
)
from lumecode.actgraph.cluster.providers import GkeProvider
from lumecode.iam.service_identity_tokens.contract import (
    InvalidServiceTokenError,
    parseServicePrincipal,
)

_log = logging.getLogger(__name__)

MIN_GCLOUD_TOKEN_TTL_SECS = 900
#: The Services a deploy before MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13
#: rendered and no deploy renders now, deleted by name on every deploy
#: (`_deleteRetiredExposureServices`): OpNet Manager's internal load balancer,
#: and each substrate replica's internal load balancer and external NodePort,
#: for every replica index the largest quorum profile (3/5) renders.
RETIRED_EXPOSURE_SERVICE_NAMES = (
    "opnet-server-internal",
    *(
        name
        for replicaIndex in range(5)
        for name in (
            f"opnet-substrate-replica{replicaIndex}-internal",
            f"opnet-substrate-replica{replicaIndex}-node-external",
        )
    ),
)
#: The gateway's Deployment, which a deploy before the gateway became a
#: StatefulSet (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 11.1) rendered,
#: deleted on every deploy before the plan applies
#: (`_deleteRetiredGatewayDeployment`).
RETIRED_GATEWAY_DEPLOYMENT_NAME = "cluster-api"
#: How long the retired gateway Deployment's foreground delete waits for its pod
#: to exit before the deploy fails (`_deleteRetiredGatewayDeployment`).
RETIRED_GATEWAY_DEPLOYMENT_DELETE_TIMEOUT_SECS = 300
#: How long `deploy` waits for the origin load balancer's address.
LOAD_BALANCER_VIP_WAIT_TIMEOUT_SECS = 600
NAMESPACE_DELETE_WAIT_SECS = 600
NAMESPACE_DELETE_FINALIZER_WAIT_SECS = 300
SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME = "security-controller-bootstrap"
SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY = "bootstrap-token"
SECURITY_CONTROLLER_CLUSTER_SECRET_KEY = "cluster-secret"
SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION = "lumesof.dev/security-controller-bootstrap-sha256"
# When the bootstrap token in the bootstrap Secret was minted (ISO 8601, UTC),
# written by Cluster Manager's prepare and re-mint only (design section 11.3):
# the token lives `BOOTSTRAP_TOKEN_LIFETIME`, so a deploy whose Security
# Controller wave comes late re-mints a token past half of it.
SECURITY_CONTROLLER_BOOTSTRAP_ISSUED_AT_ANNOTATION = "lumesof.dev/bootstrap-token-issued-at"
SECURITY_CONTROLLER_CLUSTER_SECRET_MIN_BYTES = 32
# The immutable Secret a `dedicated`-mode cluster's wrapping key lives in
# (Security Controller design section 5.1), its one key, and the key's exact
# length. Created once by `_applySecurityControllerWrappingKeySecret` and never
# replaced; its name is `components.SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME`,
# which the Security Controller mounts.
SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY = "wrapping-key"
SECURITY_CONTROLLER_WRAPPING_KEY_BYTES = 32
SECURITY_CONTROLLER_WRAPPING_KEY_SOURCES = (
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP,
)
# No default CA Service project: set the deploy config `privateca.project_id`
# to the project of the CA pool that issues the cluster's service certificates.
DEFAULT_CAS_PROJECT_ID = ""
DEFAULT_CAS_LOCATION = "us-central1"
DEFAULT_CAS_POOL_ID = "lumesof-lumeflow-service-tls-issuing-ca-pool"
DEFAULT_CAS_CA_ID = "lumesof-lumeflow-service-tls-issuing-ca"
DEFAULT_CAS_LEAF_LIFETIME = "31536000s"
# The socket timeout of one CA Service certificate issuance: 30 s per socket
# operation (connect, each read, the send), not the whole exchange. CA Service
# answers in seconds, so a server that stops answering ends the call within
# about 30 s, inside the 60 s margin Cluster Manager's 120 s step bound leaves
# for a timed-out step's blocking work to end (Cluster Manager design section
# 10.2); a call slower than that falls to the step's abandon path there.
CAS_REQUEST_TIMEOUT_SECS = 30
DEFAULT_TLS_TMPFS_ROOT = Path("/dev/shm")
REPO_ROOT = Path(__file__).resolve().parents[3]
BAZEL_PUBLISH_TARGETS = (
    "//lumecode/crdb/schemas/flow:flow_migration_runner_oci_publish",
    # The security schema's migration Job renders on every deploy, exactly like
    # flow's: `materializeClusterManifests` adds `SecurityDbMigrationComponent`
    # unconditionally, and only the Security Controller itself is gated on an
    # identity backend being configured. So this belongs here rather than
    # behind any condition -- a cluster with no Security Controller still runs
    # `security-db-migrate`, and without this publish that Job renders an image
    # reference that was never pushed.
    (
        "//lumecode/crdb/schemas/security_controller:"
        "security_controller_migration_runner_oci_publish"
    ),
    "//lumecode/actgraph/runtime/v1/opnet/braft_opnet:braft_substrate_main_oci_publish",
    "//lumecode/actgraph/runtime/v1/opnet:opnet_server_substrate_oci_publish",
    "//lumecode/actgraph/runtime/v1/executor:executor_control_oci_publish",
    "//lumecode/actgraph/runtime/v1/config_query_server:config_query_server_oci_publish",
    "//lumecode/actgraph/runtime/v1/flow_server:flow_server_oci_publish",
    "//lumecode/actgraph/runtime/v1/cluster_api:cluster_api_oci_publish",
)

# The Security Controller image, published whenever the cluster renders a
# Security Controller -- which, since the `service_identity_authority` knob,
# is every deploy in both modes: `materializeClusterManifests` adds
# `SecurityControllerComponent` unconditionally and only the fake authority
# beside it is conditional. The tuple stays separate from
# BAZEL_PUBLISH_TARGETS, and the publish stays written as a condition, because
# the condition is the *rendering* rule and it is materialization that owns it;
# folding it in would leave two places to change if a cluster with no Security
# Controller is ever made renderable again. It is also not
# in KUBERNETES_EXECUTOR_PUBLISH_TARGETS: that path is skipped for the local
# provider, which side-loads the sidecar into Minikube instead, and there is no
# side-load for this one -- a local cluster pulls it from the dev registry like
# every other control-plane image.
SECURITY_CONTROLLER_PUBLISH_TARGETS = (
    "//lumecode/actgraph/security_controller:security_controller_oci_publish",
)

# The fake identity authority's image, published exactly when the cluster
# renders one -- that is, when the knob is `fake` (Security Controller design
# §8.7). It is its own tuple rather than a member of BAZEL_PUBLISH_TARGETS for
# the same reason the Security Controller's is: a `lumesof` cluster renders no
# fake authority and has no use for the image. The gating is the point. A
# rendered Deployment whose image was never pushed is an ImagePullBackOff that
# no test before the deploy can see -- which is exactly what happened to the
# Security Controller image in #6255.
FAKE_AUTHORITY_PUBLISH_TARGETS = (
    "//lumecode/iam/service_identity_manager/fake_authority:fake_authority_oci_publish",
)

# The braft sidecar rides in every operator Pod, so a Kubernetes-executor
# deploy needs it pullable. It is not in BAZEL_PUBLISH_TARGETS because those
# publish on every deploy regardless of executor type, and nothing outside the
# Kubernetes executor pulls this image.
KUBERNETES_EXECUTOR_PUBLISH_TARGETS = (
    "//lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar:braft_opnet_sidecar_oci_publish",
)


@dataclass(frozen=True)
class MinikubeImageLoad:
    """One image to place inside Minikube under the reference a Pod will pull.

    `load_target` loads the image into the local Docker daemon under
    `local_tag`, which is a fixed tag baked into the Bazel target. The reference
    a Pod actually pulls is the registry form built from the cluster's registry
    base and image tag, so the local tag is retagged to it before the transfer.
    Loading it under any other name would leave the Pod pulling a reference the
    node does not have.
    """

    load_target: str
    local_tag: str
    image_path: str


# The braft sidecar plus the sample operators the smoke tests run. Loading these
# is what makes local operator execution work with no shared registry: nothing
# here pushes, and every reference is fixed by the target rather than discovered.
MINIKUBE_OPERATOR_IMAGE_LOADS = (
    MinikubeImageLoad(
        load_target=(
            "//lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar:"
            "braft_opnet_sidecar_local_load"
        ),
        local_tag="localhost/lumeflow-braft-opnet-sidecar:latest",
        image_path=BRAFT_OPNET_SIDECAR_IMAGE_PATH,
    ),
    MinikubeImageLoad(
        load_target=(
            "//lumecode/actgraph/runtime/v1/operator:"
            "even_odd_sync_sorter_operator_test_load"
        ),
        local_tag="localhost/lumeflow-even-odd-sync-sorter:latest",
        image_path=(
            "lumecode-lumeflow-runtime-v1-operator-even_odd_sync_sorter_operator_image"
        ),
    ),
    MinikubeImageLoad(
        load_target=(
            "//lumecode/actgraph/runtime/v1/operator:"
            "even_odd_sync_verifier_operator_test_load"
        ),
        local_tag="localhost/lumeflow-even-odd-sync-verifier:latest",
        image_path=(
            "lumecode-lumeflow-runtime-v1-operator-even_odd_sync_verifier_operator_image"
        ),
    ),
    MinikubeImageLoad(
        load_target="//lumecode/test_apps/scatter_gather_smoketest:entrypoint_operator_test_load",
        local_tag="localhost/lumeflow-scatter-gather-smoke-entrypoint:latest",
        image_path="lumecode-apps-scatter_gather_smoketest-entrypoint_operator_image",
    ),
    MinikubeImageLoad(
        load_target="//lumecode/test_apps/scatter_gather_smoketest:lcm_calculator_operator_test_load",
        local_tag="localhost/lumeflow-scatter-gather-smoke-lcm:latest",
        image_path="lumecode-apps-scatter_gather_smoketest-lcm_calculator_operator_image",
    ),
    MinikubeImageLoad(
        load_target="//lumecode/test_apps/scatter_gather_smoketest:gcd_calculator_operator_test_load",
        local_tag="localhost/lumeflow-scatter-gather-smoke-gcd:latest",
        image_path="lumecode-apps-scatter_gather_smoketest-gcd_calculator_operator_image",
    ),
    MinikubeImageLoad(
        load_target=(
            "//lumecode/test_apps/scatter_gather_smoketest:product_calculator_operator_test_load"
        ),
        local_tag="localhost/lumeflow-scatter-gather-smoke-product:latest",
        image_path="lumecode-apps-scatter_gather_smoketest-product_calculator_operator_image",
    ),
)
DEFAULT_MINIKUBE_PROFILE = "minikube"

SleepFn = Callable[[float], None]
MaterializeClusterFn = Callable[..., MaterializedCluster]
ApplyDeploymentPlanFn = Callable[..., object]


@dataclass(frozen=True)
class PreparedTargets:
    """What a deploy's prepare resolved, and the hosts every later render and
    certificate names (Cluster Manager design section 11.3).

    `public_vip_by_service` holds the one load balancer a deploy applies before
    its plan: `cluster-api-origin` on a `public` GKE cluster, by its address
    (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 6.3), and nothing otherwise.
    Every other cluster Service is internal and has no address to read
    (section 13). Read back from the cluster by `observePreparedCluster` once
    the origin's address exists; `toJson` and `fromJson` carry it through a
    step's checkpoint, and `fromJson` ignores the keys a checkpoint written
    before section 13 still carries. Holds addresses only, nothing secret.
    """

    public_vip_by_service: dict[str, str]
    external_hosts: tuple[str, ...]
    internal_hosts: tuple[str, ...]

    def toJson(self) -> dict:
        return {
            "public_vip_by_service": dict(self.public_vip_by_service),
            "external_hosts": list(self.external_hosts),
            "internal_hosts": list(self.internal_hosts),
        }

    @classmethod
    def fromJson(cls, value: Mapping) -> PreparedTargets:
        return cls(
            public_vip_by_service={str(k): str(v) for k, v in value["public_vip_by_service"].items()},
            external_hosts=tuple(str(host) for host in value["external_hosts"]),
            internal_hosts=tuple(str(host) for host in value["internal_hosts"]),
        )


@dataclass(frozen=True)
class AuthorityMaterial:
    """The public identity-authority material a render needs (Cluster Manager
    design section 11.3): read back from the cluster's Secrets, never stored.
    `bootstrap_hash` is the rollout annotation's digest of the bootstrap token,
    not the token."""

    organization_id: str
    cluster_default_workload_identity: str
    sim_anchors_pem: str
    bootstrap_hash: str


@dataclass(frozen=True)
class _ExistingSecret:
    """A Secret the cluster holds, as `_readExistingSecretParts` read it: its
    decoded data, its annotations, and whether it is `immutable`."""

    # Kept out of `repr`: the values are the Secret's bytes, and the
    # annotations can hold `last-applied-configuration`, which carries them too.
    data: dict[str, bytes] = dataclasses.field(repr=False)
    annotations: dict[str, str] = dataclasses.field(default_factory=dict, repr=False)
    immutable: bool = False


@dataclass(frozen=True)
class _TlsIssueResult:
    requirement: TlsServerRequirement
    key_pem: str
    full_chain_pem: str
    root_ca_pem: str
    issuing_chain_pem: str


class CommandRunner:
    def runCommand(
        self,
        *,
        command: list[str],
        cwd: Path | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        """Run `command`. `env` adds variables to the current environment."""
        raise NotImplementedError

    def runCommandWithInput(
        self,
        *,
        command: list[str],
        input_text: str,
        cwd: Path | None = None,
    ) -> None:
        raise NotImplementedError

    def captureCommand(self, *, command: list[str], cwd: Path | None = None) -> str:
        raise NotImplementedError


class SubprocessCommandRunner(CommandRunner):
    def runCommand(
        self,
        *,
        command: list[str],
        cwd: Path | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        subprocess.run(
            command,
            check=True,
            cwd=str(cwd) if cwd else None,
            env={**os.environ, **env} if env else None,
        )

    def runCommandWithInput(
        self,
        *,
        command: list[str],
        input_text: str,
        cwd: Path | None = None,
    ) -> None:
        subprocess.run(
            command,
            check=True,
            cwd=str(cwd) if cwd else None,
            input=input_text,
            text=True,
        )

    def captureCommand(self, *, command: list[str], cwd: Path | None = None) -> str:
        completed = subprocess.run(
            command,
            check=True,
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=True,
        )
        return completed.stdout.strip()


class _FakeAuthorityMaterial(NamedTuple):
    """What the `fake`-mode pre-step produces, and when each part is used.

    Three separate moments, which is why they travel together rather than being
    written where they are made:

    - `request` is the filled-in deploy request the validations and every later
      step run against;
    - `secret_manifests` are applied once the namespace exists;
    - `fixed_capability_token` is written to this machine's config directory
      only after that apply, so a deploy that stops in between leaves the token
      the submitter already holds untouched.
    """

    request: DeployRequest
    secret_manifests: list[str]
    fixed_capability_token: str


def _stderrOf(exc: subprocess.CalledProcessError | subprocess.TimeoutExpired) -> str:
    """The tail of a failed or timed-out command's stderr, stripped: what kubectl
    said, never its argv."""
    stderr = exc.stderr
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    return (stderr or "").strip()[-300:]


#: The longest cause `_tlsIssuanceCause` appends to a TLS issuance failure.
TLS_ISSUANCE_CAUSE_MAX_CHARS = 500


class _TlsIssuanceError(RuntimeError):
    """A TLS issuance failure the orchestrator describes itself (no common
    name, CA Service's status and error body, a timed-out or failed CA Service
    call, an empty certificate or chain): its message names no command's argv
    and no request header, so the step's error may carry it."""


def _tlsIssuanceCause(exc: BaseException) -> str:
    """What `TLS issuance failed for ...` appends for `exc`: the message of the
    orchestrator's own `_TlsIssuanceError`, cut at
    `TLS_ISSUANCE_CAUSE_MAX_CHARS` (an error body can be a whole proxy page);
    for anything else, such as an `openssl` command's `CalledProcessError`,
    whose text is its argv, only its type name."""
    if isinstance(exc, _TlsIssuanceError):
        return str(exc)[:TLS_ISSUANCE_CAUSE_MAX_CHARS]
    return type(exc).__name__


def _failedCommandDetail(exc: BaseException) -> str:
    """`exc` for a message that may be persisted or logged. A subprocess error's
    `str` is its whole argv, and a kubectl argv carries `--token <access
    token>`, so a failed or timed-out command is described by its exit or
    deadline and its stderr only; anything else by its type and text."""
    if isinstance(exc, subprocess.CalledProcessError):
        return f"command exited {exc.returncode}: {_stderrOf(exc)}"
    if isinstance(exc, subprocess.TimeoutExpired):
        return f"command timed out after {exc.timeout}s: {_stderrOf(exc)}"
    if isinstance(exc, subprocess.SubprocessError):
        return type(exc).__name__
    return f"{type(exc).__name__}: {exc}"


def _deployClusterId(*, request: DeployRequest) -> str:
    """The canonical cluster id a deploy keys everything by.

    One function because several callers have to agree: the `fake`-mode
    pre-step builds the derived organization id and the Security Controller
    principal from it, and the deploy recorder files the cluster's row and its
    fixed token under it. It is the single place the deploy validates the
    cluster id, through `local_state.canonicalClusterUuid` -- the same
    canonicalisation the submit side looks the token up with -- and `deploy`
    calls it before its first kubectl call, so an id that is not a UUID stops
    the deploy while the cluster is still untouched.

    The `DEFAULT_CLUSTER_ID` fallback is the renderer's placeholder for a
    request built without an id (a Cluster Manager-shaped or test request);
    a recorded `lumectl` deploy always carries its cluster's generated UUID
    (`_recordDeployStart` refuses one without).
    """
    raw = str(request.cluster_id).strip() or DEFAULT_CLUSTER_ID
    try:
        return canonicalClusterUuid(raw)
    except ValueError:
        raise ValueError(f"--cluster-id must be a UUID; got {raw!r}") from None


def _parseFakeOrganizationId(organizationId: str) -> uuid.UUID:
    """The fake authority's organization as a UUID, or the one refusal for it.

    The single check for a `fake`-mode `organization_id`: the bootstrap mint
    calls it before `_validateSecurityControllerInputs` runs, and that
    validation calls it too, so the two paths cannot drift apart.
    """
    try:
        return uuid.UUID(organizationId)
    except ValueError as exc:
        raise ValueError(
            f"organization_id {organizationId!r} is not a UUID; the fake "
            "identity authority parses it as one."
        ) from exc


#: `DeployRequest` fields never recorded as deploy inputs: credentials (the
#: GCP access token, the CA Service access token, the bootstrap token and
#: cluster secret, which are the contents of their token files, and the
#: wrapping key), the caller's
#: per-call choice of the identity the TLS certificates are issued as
#: (`cas_token_from_gcloud`), the per-run revision `deploy` stamps, and the
#: shape, whose document the record keeps in the shapes table, keyed by the
#: hash on the cluster's row (CLUSTER_SHAPES_DESIGN.md section 4.5).
#: Credentials are passed on each call, never stored (lumectl design, *Local
#: state*).
DEPLOY_INPUT_EXCLUDED_FIELDS = frozenset(
    {
        "gcloud_access_token",
        "cas_access_token",
        "cas_token_from_gcloud",
        "security_controller_bootstrap_token",
        "security_controller_cluster_secret",
        "security_controller_wrapping_key",
        "deploy_revision",
        "shape",
    }
)


def deployInputsFromRequest(request: DeployRequest) -> dict[str, object]:
    """The deploy request's non-credential fields as a JSON object.

    Every field but `DEPLOY_INPUT_EXCLUDED_FIELDS`; tuples become lists, and a
    value JSON cannot hold is recorded as its `str`.
    """
    fields = {
        name: value
        for name, value in dataclasses.asdict(request).items()
        if name not in DEPLOY_INPUT_EXCLUDED_FIELDS
    }
    return json.loads(json.dumps(fields, sort_keys=True, default=str))


class DeployRecorder(Protocol):
    """Where a `lumectl` deploy records the cluster it deploys (lumectl design, *Local state*).

    `deploy` calls `recordDeployStart` before its first kubectl call,
    `writeFixedCapabilityToken` once the `fake`-mode token Secret is applied,
    and `markDeployed`, with the deploy inputs it gave `recordDeployStart`,
    when the deploy succeeds. Cluster Manager passes none: it never writes
    `lumectl`'s state.
    """

    def recordDeployStart(
        self,
        *,
        clusterUuid: str,
        name: str,
        providerId: str,
        kubeContext: str,
        namespace: str,
        clusterApiUrl: str,
        serviceIdentityAuthority: str,
        deployInputs: Mapping[str, object],
    ) -> None:
        """Record the cluster's row at the start of the deploy.

        Raises `local_state.ClusterNameConflictError` when no row is
        recorded under `clusterUuid` and (`name`, `providerId`) is recorded
        for another cluster; the deploy stops there, before anything is
        applied.
        """
        ...

    def writeFixedCapabilityToken(self, *, clusterUuid: str, token: str) -> None: ...

    def markDeployed(self, *, clusterUuid: str, deployInputs: Mapping[str, object]) -> None: ...


class DeployOrchestrator:
    # The CA Service HTTP call, a class-level seam so a test subclass can
    # answer it without the network.
    _urlopen = staticmethod(urllib_request.urlopen)

    def __init__(
        self,
        *,
        command_runner: CommandRunner | None = None,
        sleep_fn: SleepFn = time.sleep,
        materialize_cluster_fn: MaterializeClusterFn = materializeClusterManifests,
        apply_deployment_plan_fn: ApplyDeploymentPlanFn = applyDeploymentPlan,
        repo_root: Path = REPO_ROOT,
        image_digest_resolver: ImageDigestResolver = resolveImageDigest,
        now_fn: Callable[[], datetime.datetime] = lambda: datetime.datetime.now(datetime.timezone.utc),
        recorder: DeployRecorder | None = None,
    ) -> None:
        self._commandRunner = command_runner or SubprocessCommandRunner()
        # `lumectl`'s local state for this deploy; `None` (Cluster Manager)
        # records nothing and writes no fixed token anywhere.
        self._recorder = recorder
        # The wall clock the bootstrap token's issue time is stamped and judged by.
        self._nowFn = now_fn
        self._imageDigestResolver = image_digest_resolver
        # The digests this deploy resolved, set once per run in `deploy` and
        # read by every `_buildMaterializeRequest` in that run.
        self._pinnedDigests: tuple[tuple[str, str], ...] = ()
        self._sleepFn = sleep_fn
        self._materializeClusterFn = materialize_cluster_fn
        self._applyDeploymentPlanFn = apply_deployment_plan_fn
        self._repoRoot = repo_root
        # Whether the context switch and readiness wait have already run for
        # this deploy. See `_ensureKubeApiReachable`.
        self._kubeApiReachable = False
        # The Secret reads `prepareClusterStart` already made, answered again
        # by `_readExistingSecret` while it runs the `fake`-mode material step.
        self._secretReadMemo: dict[str, dict[str, bytes] | None] | None = None

    def deploy(self, *, request: DeployRequest) -> None:
        # The identity authority knob first, before even the bootstrap
        # credentials: it decides what `sim_api_base_url` is, and every
        # validation below keys off that value. Resolving here rather than at
        # materialization is what lets those validations see, in `fake` mode,
        # the in-cluster URL the manifests will actually be rendered with --
        # otherwise a `fake` cluster would skip the trust and bootstrap checks
        # entirely and deploy a Security Controller with neither.
        _t0 = time.monotonic()
        # A fresh revision for this run, fixed here so that every
        # materialization below -- the TLS-requirements pass and the manifest
        # render -- sees the same value. Stamped on every mutable-tag pod
        # template, it is what makes each deploy roll each of those workloads;
        # `components.DEPLOY_REVISION_ANNOTATION` records the failures it
        # closes. Always overwritten: a revision reused from an earlier run
        # would roll nothing.
        request = replace(request, deploy_revision=str(uuid.uuid4()))
        self._pinnedDigests = ()
        _log.info(
            "DeployOrchestrator.deploy started cluster_id=%s deploy_revision=%s",
            request.cluster_id,
            request.deploy_revision,
        )
        # Every deploy renders from the cluster's shape (CLUSTER_SHAPES_DESIGN.md
        # section 4.4); a request without one is refused before anything is
        # recorded or run.
        requireShape(request.shape)
        # The image overrides next, first of the input checks: a malformed
        # `--image` / `--executor-sidecar-image` value, or an override no role
        # of the shape takes, is refused before the deploy records its start,
        # deletes (`--clean`) or builds anything -- never at render, after
        # those ran.
        validateImageOverrides(
            shape=request.shape,
            image_overrides=tuple(request.image_overrides),
            executor_sidecar_image=str(request.config.get("executor_sidecar_image", "")),
        )
        request = self._resolveServiceIdentityAuthority(request=request)
        # Before the `fake` material is generated or read (design section 5.1).
        self._refuseFakeDedicated(request=request)
        # Before the first kubectl call: the row the fixed token below is filed
        # under, and the cluster name a second cluster may not reuse. A deploy
        # refused here has touched nothing; one that fails later stays recorded
        # with `deployed_at` null.
        recordedDeployInputs = self._recordDeployStart(request=request)
        # Before anything reads the cluster: the `fake`-mode pre-step below
        # asks the API server what this cluster already holds, and a failed
        # read there stops the deploy. The context switch and the readiness
        # wait change nothing and both retry, so running them first turns "the
        # cluster was not up yet" into a wait instead of into a refusal, and
        # the validations that follow still see the filled-in request. It ran
        # after validation before that: the very first deploy after `lumectl
        # clusters create` met a connection-refused from an API server that was
        # still coming up.
        _log.info("DeployOrchestrator.deploy phase=kube_api_ready elapsed_s=%.1f", time.monotonic() - _t0)
        self._ensureKubeApiReachable(request=request)
        _log.info("DeployOrchestrator.deploy phase=kube_api_ready done elapsed_s=%.1f", time.monotonic() - _t0)
        # In `fake` mode `lumectl` is the Cluster Manager (SC design §8.1,
        # §8.7): it owns the authority's keys, the bootstrap token, the
        # wrapping secret and the trust material, and it fills them in here so
        # the validations below see the same request a `lumesof`-mode caller
        # would have supplied. The keys Secret is applied later, once the
        # namespace exists, and the fixed capability token is written to this
        # machine's config directory only after that apply has happened.
        fakeAuthorityMaterial: _FakeAuthorityMaterial | None = None
        _log.info(
            "DeployOrchestrator.deploy phase=fake_authority authority=%s elapsed_s=%.1f",
            request.service_identity_authority,
            time.monotonic() - _t0,
        )
        if request.service_identity_authority == SERVICE_IDENTITY_AUTHORITY_FAKE:
            # `rebuilding=request.clean` turns the read-backs off rather than
            # deleting anything first. That is the whole of what `--clean`
            # needs here: the refusals below exist to protect material the
            # cluster still depends on, and a `--clean` deploy depends on none
            # of it, so reading a Secret that is about to be deleted and then
            # refusing on what came back is a decision about state that will
            # not exist. Deleting the namespaces *here*, ahead of validation,
            # was tried and withdrawn: it destroyed the cluster before the
            # deploy had established that it could go on, so a `--clean` deploy
            # with a bad flag left nothing running and nothing rebuilt. The
            # delete now runs below, after every input has been validated.
            fakeAuthorityMaterial = self._prepareFakeAuthorityMaterial(
                request=request, rebuilding=request.clean
            )
            request = fakeAuthorityMaterial.request
        _log.info("DeployOrchestrator.deploy phase=fake_authority done elapsed_s=%.1f", time.monotonic() - _t0)
        # Bootstrap credentials first: they are the one input whose absence
        # produces a pod that starts and never becomes healthy, so an operator
        # who supplied none of the Security Controller inputs should hear about
        # that before hearing about the default identity.
        _log.info("DeployOrchestrator.deploy phase=validate_bootstrap elapsed_s=%.1f", time.monotonic() - _t0)
        self._validateSecurityControllerBootstrapInputs(request=request)
        _log.info("DeployOrchestrator.deploy phase=validate_bootstrap done elapsed_s=%.1f", time.monotonic() - _t0)
        _log.info("DeployOrchestrator.deploy phase=validate_sc_inputs elapsed_s=%.1f", time.monotonic() - _t0)
        self._validateSecurityControllerInputs(request=request)
        _log.info("DeployOrchestrator.deploy phase=validate_sc_inputs done elapsed_s=%.1f", time.monotonic() - _t0)
        # A `dedicated` deploy reads the bootstrap Secret once, before anything
        # is applied or deleted: a cluster that already wraps under its cluster
        # secret is never moved to the dedicated source (design section 5.1).
        if request.security_controller_wrapping_key_source == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED:
            self._refuseCrossModeMove(
                request=request,
                bootstrap_secret=self._readExistingSecret(
                    request=request,
                    name=SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
                    namespace=str(request.namespace).strip(),
                ),
            )

        # The release-tag lookup is the last check that can refuse the deploy:
        # it runs before the namespace delete below so a missing tag leaves the
        # cluster as it was.
        _log.info("DeployOrchestrator.deploy phase=resolve_image_digests elapsed_s=%.1f", time.monotonic() - _t0)
        self._pinnedDigests = self._resolvePinnedDigests(request=request)
        _log.info("DeployOrchestrator.deploy phase=resolve_image_digests done elapsed_s=%.1f", time.monotonic() - _t0)

        # After every validation and after the cluster is known reachable: the
        # first mutating step of the deploy, and it must not run for a deploy
        # that is going to be refused a line later.
        if request.clean:
            _log.info("DeployOrchestrator.deploy phase=delete_namespaces elapsed_s=%.1f", time.monotonic() - _t0)
            self._deleteClusterNamespacesForClean(request=request)
            _log.info("DeployOrchestrator.deploy phase=delete_namespaces done elapsed_s=%.1f", time.monotonic() - _t0)

        _log.info("DeployOrchestrator.deploy phase=build_publish_images elapsed_s=%.1f", time.monotonic() - _t0)
        self._buildAndPublishDeployImagesIfRequested(request=request)
        _log.info("DeployOrchestrator.deploy phase=build_publish_images done elapsed_s=%.1f", time.monotonic() - _t0)
        _log.info("DeployOrchestrator.deploy phase=publish_operator_images elapsed_s=%.1f", time.monotonic() - _t0)
        self._publishOperatorExecutorImagesIfRequested(request=request)
        _log.info("DeployOrchestrator.deploy phase=publish_operator_images done elapsed_s=%.1f", time.monotonic() - _t0)
        _log.info("DeployOrchestrator.deploy phase=load_minikube_images elapsed_s=%.1f", time.monotonic() - _t0)
        self._loadOperatorImagesIntoMinikubeIfRequested(request=request)
        _log.info("DeployOrchestrator.deploy phase=load_minikube_images done elapsed_s=%.1f", time.monotonic() - _t0)
        print(f"==> Public host: {request.public_host}")
        self._printImageSource(request=request)
        _log.info("DeployOrchestrator.deploy phase=namespace_and_credentials elapsed_s=%.1f", time.monotonic() - _t0)
        self._applyNamespaceAndCredentials(request=request)
        _log.info("DeployOrchestrator.deploy phase=namespace_and_credentials done elapsed_s=%.1f", time.monotonic() - _t0)
        if fakeAuthorityMaterial is not None:
            for manifest in fakeAuthorityMaterial.secret_manifests:
                self._applyFakeAuthoritySecret(request=request, manifest=manifest)
            # Only now, with the token Secret in the cluster: the stored token
            # is what `lumectl jobs submit` sends, and a deploy that stopped
            # before the apply -- on a validation, on a delete, on the API
            # server -- must leave the token this machine already had alone
            # rather than replace it with one no cluster mounts. Written
            # whether the token was generated or read back, so a developer who
            # redeploys a cluster somebody else created can submit to it too.
            if self._recorder is not None:
                self._recorder.writeFixedCapabilityToken(
                    clusterUuid=_deployClusterId(request=request),
                    token=fakeAuthorityMaterial.fixed_capability_token,
                )
        _log.info("DeployOrchestrator.deploy phase=sc_bootstrap_secret elapsed_s=%.1f", time.monotonic() - _t0)
        self._applySecurityControllerBootstrapSecret(request=request)
        _log.info("DeployOrchestrator.deploy phase=sc_bootstrap_secret done elapsed_s=%.1f", time.monotonic() - _t0)
        _log.info("DeployOrchestrator.deploy phase=retired_services elapsed_s=%.1f", time.monotonic() - _t0)
        self._deleteRetiredExposureServices(request=request)
        self._deleteRetiredGatewayDeployment(request=request)
        _log.info("DeployOrchestrator.deploy phase=retired_services done elapsed_s=%.1f", time.monotonic() - _t0)
        _log.info("DeployOrchestrator.deploy phase=origin_lb elapsed_s=%.1f", time.monotonic() - _t0)
        public_vip_by_service = self._applyOriginLoadBalancerAndDiscoverVipIfNeeded(request=request)
        _log.info("DeployOrchestrator.deploy phase=origin_lb done elapsed_s=%.1f", time.monotonic() - _t0)
        prepared = self._preparedTargets(request=request, public_vip_by_service=public_vip_by_service)
        requestWithResolvedPublicTargets = self.requestWithPreparedTargets(
            request=request, prepared=prepared
        )
        _log.info("DeployOrchestrator.deploy phase=tls_secrets elapsed_s=%.1f", time.monotonic() - _t0)
        self.issueClusterTls(request=request, prepared=prepared)
        _log.info("DeployOrchestrator.deploy phase=tls_secrets done elapsed_s=%.1f", time.monotonic() - _t0)
        _log.info("DeployOrchestrator.deploy phase=manifests elapsed_s=%.1f", time.monotonic() - _t0)
        self._materializeAndApplyGeneratedManifests(request=requestWithResolvedPublicTargets)
        _log.info("DeployOrchestrator.deploy phase=manifests done elapsed_s=%.1f", time.monotonic() - _t0)
        _log.info("DeployOrchestrator.deploy phase=operator_credentials elapsed_s=%.1f", time.monotonic() - _t0)
        self.finishDeploy(request=requestWithResolvedPublicTargets)
        _log.info("DeployOrchestrator.deploy phase=operator_credentials done elapsed_s=%.1f", time.monotonic() - _t0)
        self._printPostDeploySummary(request=requestWithResolvedPublicTargets)
        if self._recorder is not None:
            self._recorder.markDeployed(
                clusterUuid=_deployClusterId(request=request),
                deployInputs=recordedDeployInputs,
            )
        _log.info("DeployOrchestrator.deploy completed cluster_id=%s total_s=%.1f", request.cluster_id, time.monotonic() - _t0)

    def _recordDeployStart(self, *, request: DeployRequest) -> dict[str, object]:
        """Hand the recorder the cluster's row, when there is a recorder.

        The name is `lumectl clusters create`'s name argument (the request's
        `cluster_name`), else the kube context (`--context`, else the one the
        provider resolved); the cluster API URL is the port-forward `clusterApiConnectionGuidance` prints; the
        deploy inputs are `deployInputsFromRequest`'s, never a credential, and
        are returned so a successful deploy records the same ones. Their
        `registry_base` is the registry this deploy resolves its images from
        (`_resolveClusterOciRegistryBase`: the explicit base, else the dev
        registry when building and the SDK registry otherwise), so a redeploy
        that replays the record renders the same refs without rebuilding.

        Raises:
            ValueError: there is a recorder and the request names no cluster
                UUID: a recorded deploy is filed under the UUID `clusters
                create` generated, never under a default.
        """
        deployInputs = deployInputsFromRequest(request)
        deployInputs["registry_base"] = self._resolveClusterOciRegistryBase(request=request)
        if self._recorder is None:
            return deployInputs
        if not str(request.cluster_id).strip():
            raise ValueError(
                "a recorded deploy needs the cluster's UUID; `lumectl clusters create` "
                "generates it and `clusters redeploy` reads it from the record"
            )
        self._recorder.recordDeployStart(
            clusterUuid=_deployClusterId(request=request),
            name=str(request.cluster_name).strip() or str(request.kube_context).strip(),
            providerId=str(request.provider_id),
            kubeContext=str(request.kube_context),
            namespace=str(request.namespace),
            clusterApiUrl=f"http://127.0.0.1:{CLUSTER_API_LOCAL_PORT}",
            serviceIdentityAuthority=str(request.service_identity_authority),
            deployInputs=deployInputs,
        )
        return deployInputs

    # ------------------------------------------------------------------
    # The re-entrant pieces Cluster Manager's deploy steps run one per claim
    # (Cluster Manager design section 11.3). `deploy` is composed from the same
    # private phases, in its own order, with its own waits.
    # ------------------------------------------------------------------

    def observeClusterReady(self, *, request: DeployRequest) -> bool:
        """One look at the API server: `/readyz` answers and at least one node is
        Ready. Each kubectl call carries its 60 s request timeout; nothing is
        retried here (the caller comes back later), and a call that fails is
        "not ready"."""
        try:
            self._captureKubectl(request=request, args=["get", "--raw=/readyz"], namespace=None)
            readyStatuses = self._captureKubectl(
                request=request,
                args=[
                    "get",
                    "nodes",
                    "-o",
                    'jsonpath={range .items[*]}{range .status.conditions[?(@.type=="Ready")]}'
                    '{.status}{"\\n"}{end}{end}',
                ],
                namespace=None,
            )
        except (subprocess.SubprocessError, OSError) as exc:
            _log.info("observeClusterReady cluster_id=%s not ready: %s", request.cluster_id, type(exc).__name__)
            return False
        readyNodes = sum(1 for line in readyStatuses.splitlines() if line.strip() == "True")
        _log.info("observeClusterReady cluster_id=%s ready_nodes=%d", request.cluster_id, readyNodes)
        return readyNodes > 0

    def prepareClusterStart(self, *, request: DeployRequest) -> None:
        """Everything `deploy` applies before the plan, up to and including the
        origin's LoadBalancer Service on a public cluster, without waiting for
        its address. Re-entrant: run
        again, it applies the same objects. In `fake` mode the authority's
        Secrets (its root key, the fixed capability token, the cluster secret)
        are generated only where the cluster has none, and a fresh bootstrap
        token is minted on every run, as `deploy` mints one, its issue time
        annotated on the Secret. In `lumesof` mode the bootstrap token is the
        caller's, or the one the cluster's Secret already holds when the caller
        has none (see `_fillLumesofBootstrapMaterial`); a cluster with neither
        is refused. `lumectl`'s local state is never written here."""
        request = self._resolveServiceIdentityAuthority(request=request)
        self._refuseFakeDedicated(request=request)
        authoritySecretManifests: list[str] = []
        # A caller-supplied token's issue time is the apply time: Cluster
        # Manager mints it in the same step.
        issuedAt: datetime.datetime | str | None = self._nowFn()
        lumesofMode = request.service_identity_authority != SERVICE_IDENTITY_AUTHORITY_FAKE
        if not lumesofMode:
            request, authoritySecretManifests = self._prepareAuthorityMaterialIfAbsent(request=request)
        else:
            callerSuppliedToken = bool(str(request.security_controller_bootstrap_token).strip())
            request, keptIssuedAt = self._fillLumesofBootstrapMaterial(request=request)
            if not callerSuppliedToken:
                # The token kept from the Secret keeps the issue time the Secret
                # carries, as read; with none, none is written and the refresh
                # treats the token as stale and asks its caller.
                issuedAt = keptIssuedAt
        self._validateSecurityControllerBootstrapInputs(request=request)
        self._validateSecurityControllerInputs(request=request)
        self._applyNamespaceAndCredentials(request=request)
        for manifest in authoritySecretManifests:
            self._applyFakeAuthoritySecret(request=request, manifest=manifest)
        self._applySecurityControllerBootstrapSecret(request=request, issued_at=issuedAt)
        self._deleteRetiredExposureServices(request=request)
        self._deleteRetiredGatewayDeployment(request=request)
        self._applyOriginLoadBalancerService(request=request)

    def _prepareAuthorityMaterialIfAbsent(
        self, *, request: DeployRequest
    ) -> tuple[DeployRequest, list[str]]:
        """`deploy`'s `fake`-mode material, with the authority's Secrets
        generated only where the cluster has none. Answers the filled-in request
        (a freshly minted bootstrap token, as `deploy` mints one, and the cluster
        secret the cluster holds) and the authority Secret manifests to apply:
        only those the cluster lacked."""
        namespace = str(request.namespace).strip()
        reads = {
            name: self._readExistingSecret(request=request, name=name, namespace=namespace)
            for name in (
                FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
                SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
                SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
            )
        }
        self._secretReadMemo = reads
        try:
            material = self._prepareFakeAuthorityMaterial(request=request)
        finally:
            self._secretReadMemo = None
        keysManifest, fixedTokenManifest = material.secret_manifests
        manifests = [
            manifest
            for manifest, name in (
                (keysManifest, FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME),
                (fixedTokenManifest, SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME),
            )
            if reads[name] is None
        ]
        _log.info(
            "prepareClusterStart cluster_id=%s authority secrets generated=%d",
            request.cluster_id,
            len(manifests),
        )
        return material.request, manifests

    def refreshBootstrapTokenIfStale(
        self, *, request: DeployRequest, mint: Callable[[], str | None] | None = None
    ) -> bool:
        """Re-mint the bootstrap token when the one the cluster holds was minted
        more than half of `BOOTSTRAP_TOKEN_LIFETIME` ago, or carries no issue
        time it can read; answers whether it did. Cluster Manager calls it before applying
        the Security Controller's wave, so the controller enrolls with a token
        that is still valid.

        `fake` mode mints the token itself under the authority's keys, which
        must exist (the prepare applied them); `mint` is ignored. `lumesof`
        mode cannot mint: when the token is stale it calls `mint`, which
        answers a fresh token -- applied beside the cluster secret the Secret
        already holds -- or None for a cluster that is already enrolled, in
        which case nothing is applied. Without `mint` (`lumectl`, which passes a
        fresh token on every deploy) `lumesof` mode answers False and reads
        nothing. Whatever `mint` raises propagates: the caller classifies it."""
        from lumecode.iam.service_identity_tokens.bootstrap import BOOTSTRAP_TOKEN_LIFETIME

        request = self._resolveServiceIdentityAuthority(request=request)
        self._refuseFakeDedicated(request=request)
        lumesofMode = request.service_identity_authority != SERVICE_IDENTITY_AUTHORITY_FAKE
        if lumesofMode and mint is None:
            return False
        namespace = str(request.namespace).strip()
        raw = self._captureKubectl(
            request=request,
            args=["get", "secret", SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME, "-o", "json", "--ignore-not-found"],
            namespace=namespace,
        )
        if not raw.strip():
            raise RuntimeError(f"Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME} is not in namespace {namespace} yet")
        bootstrapSecret = json.loads(raw)
        issuedAtText = str(
            (bootstrapSecret.get("metadata", {}).get("annotations") or {}).get(
                SECURITY_CONTROLLER_BOOTSTRAP_ISSUED_AT_ANNOTATION, ""
            )
        ).strip()
        now = self._nowFn()
        if issuedAtText:
            try:
                age = now - datetime.datetime.fromisoformat(issuedAtText)
            except (ValueError, TypeError):
                # Unparseable, or naive (no offset to compare with): an issue
                # time that cannot be read is treated as stale, as a missing one is.
                _log.info(
                    "bootstrap token cluster_id=%s issued_at=%r unreadable: re-minting",
                    request.cluster_id,
                    issuedAtText,
                )
                age = None
            if age is not None and age <= BOOTSTRAP_TOKEN_LIFETIME / 2:
                _log.info("bootstrap token cluster_id=%s age_s=%.0f: kept", request.cluster_id, age.total_seconds())
                return False
        if lumesofMode:
            return self._remintLumesofBootstrapToken(
                request=request, bootstrap_secret=bootstrapSecret, mint=mint, issued_at=now
            )
        keys = self._readExistingSecret(
            request=request, name=FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME, namespace=namespace
        )
        if keys is None:
            raise RuntimeError(f"Secret {FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME} is not in namespace {namespace} yet")
        self._secretReadMemo = {FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME: keys}
        try:
            material = self._prepareFakeAuthorityMaterial(request=request)
        finally:
            self._secretReadMemo = None
        self._applySecurityControllerBootstrapSecret(request=material.request, issued_at=now)
        _log.info("bootstrap token cluster_id=%s issued_at=%r: re-minted", request.cluster_id, issuedAtText)
        return True

    def _remintLumesofBootstrapToken(
        self,
        *,
        request: DeployRequest,
        bootstrap_secret: dict,
        mint: Callable[[], str | None],
        issued_at: datetime.datetime,
    ) -> bool:
        """`refreshBootstrapTokenIfStale`'s `lumesof` half, for a token already
        found stale: ask `mint`, and apply what it answers beside the cluster
        secret `bootstrap_secret` holds. None (enrolled) applies nothing; an
        empty token is refused.

        In `dedicated` mode the bootstrap Secret holds no cluster secret and the
        token is applied alone. Every request for a pinned cluster carries the
        wrapping key, this one included (Security Controller design section
        5.1), so before `mint` is asked -- as the `bootstrap` branch checks its
        cluster secret first -- the key is validated, the bootstrap Secret is
        refused if it holds a cluster secret, and the wrapping-key Secret must
        be present, immutable and byte-equal. Any of those failing refuses
        with `ValueError` and nothing is minted or applied."""
        dedicated = request.security_controller_wrapping_key_source == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED
        if dedicated:
            self._validateWrappingKey(request=request)
            self._refuseCrossModeMove(request=request, bootstrap_secret=bootstrap_secret.get("data") or {})
            existingWrappingKey = self._readWrappingKeySecret(request=request)
            if existingWrappingKey is None:
                raise ValueError(
                    f"Secret {SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME!r} is not in namespace "
                    f"{str(request.namespace).strip()!r}; refusing to re-mint the bootstrap token of a "
                    f"'dedicated' cluster whose wrapping key is not there (Security Controller design "
                    f"section 5.1)."
                )
            self._checkExistingWrappingKeySecret(request=request, found=existingWrappingKey)
        # The Secret's `data` value is already the base64 form a request carries.
        # Checked before the `mint` call, not before the mint at SIM: Cluster
        # Manager mints in `async_runDeployApply` before the wave runs, and this
        # check only decides whether that token is applied.
        clusterSecret = "" if dedicated else str(
            (bootstrap_secret.get("data") or {}).get(SECURITY_CONTROLLER_CLUSTER_SECRET_KEY, "")
        ).strip()
        if not clusterSecret and not dedicated:
            raise ValueError(
                f"Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME!r} holds no "
                f"{SECURITY_CONTROLLER_CLUSTER_SECRET_KEY!r} value; refusing to re-mint "
                f"the bootstrap token beside a cluster secret that is not there."
            )
        token = mint()
        if token is None:
            _log.info("bootstrap token cluster_id=%s stale but the cluster is enrolled: kept", request.cluster_id)
            return False
        if not str(token).strip():
            # A contract violation by the caller, not an enrolled cluster (that
            # is None): refused before anything is applied.
            raise ValueError("mint returned an empty token")
        self._applySecurityControllerBootstrapSecret(
            request=replace(
                request,
                security_controller_bootstrap_token=token,
                security_controller_cluster_secret=clusterSecret,
            ),
            issued_at=issued_at,
        )
        _log.info("bootstrap token cluster_id=%s: re-minted through the caller", request.cluster_id)
        return True

    def _fillLumesofBootstrapMaterial(self, *, request: DeployRequest) -> tuple[DeployRequest, str | None]:
        """`request` with the `lumesof`-mode bootstrap Secret's values filled in
        from the cluster, for `prepareClusterStart` (one bounded read of the
        `security-controller-bootstrap` Secret, as the `fake` path reads it),
        and the issue-time annotation that Secret carries, as read (None when
        it carries none, or when the request carries both values and nothing
        is read).

        The cluster secret is the request's if set, else the one the Secret
        holds, else freshly generated (the cluster has never had one). A Secret
        that exists with no cluster secret is refused rather than generated
        over, as in `fake` mode (SC design section 8.7): the Security database
        may hold keys wrapped under the one it was meant to hold.

        The token is the request's when it carries one. When it does not --
        Cluster Manager re-deploying a cluster the Service Identity Manager
        answered `ALREADY_CERTIFIED` for -- the token the Secret already holds
        is kept rather than blanked, because the apply replaces the whole
        Secret. An enrolled Security Controller never reads it; one not yet
        enrolled keeps whatever was last minted until
        `refreshBootstrapTokenIfStale` replaces it.

        A cluster with no token anywhere -- none in the request, none in the
        Secret -- is refused with `ValueError` before anything is applied or
        generated: Cluster Manager must mint one, and the Service Identity
        Manager issues no second token after enrollment, so a cluster whose
        Security Controller state was lost cannot be re-bootstrapped.

        In `dedicated` mode (Security Controller design section 5.1) there is
        no cluster secret to fill: the bootstrap Secret carries the token only
        and the wrapping key arrives on the request, so only the token is
        filled in. The Secret is always read there, and one that already holds
        a cluster secret is refused (`_refuseCrossModeMove`) before anything is
        applied: a cluster is never moved between sources."""
        from lumecode.actgraph.cluster import fake_authority_bootstrap

        token = str(request.security_controller_bootstrap_token).strip()
        clusterSecret = str(request.security_controller_cluster_secret).strip()
        dedicated = request.security_controller_wrapping_key_source == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED
        if token and clusterSecret and not dedicated:
            return request, None
        found = self._readExistingSecretWithAnnotations(
            request=request,
            name=SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
            namespace=str(request.namespace).strip(),
        )
        existing, annotations = found if found is not None else (None, {})
        self._refuseCrossModeMove(request=request, bootstrap_secret=existing)
        if token and dedicated:
            return request, None
        keptIssuedAt: str | None = None
        if not token:
            token = (existing or {}).get(SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY, b"").decode("utf-8").strip()
            if not token:
                raise ValueError(
                    f"a lumesof cluster with no bootstrap token: neither the request nor Secret "
                    f"{SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME!r} carries one. Cluster Manager must "
                    f"mint one; SIM issues no second token after enrollment, so a cluster whose "
                    f"Security Controller state was lost cannot be re-bootstrapped."
                )
            keptIssuedAt = annotations.get(SECURITY_CONTROLLER_BOOTSTRAP_ISSUED_AT_ANNOTATION) or None
            _log.info(
                "prepareClusterStart cluster_id=%s no bootstrap token supplied: kept the Secret's (issued_at=%r)",
                request.cluster_id,
                keptIssuedAt,
            )
        if not clusterSecret and not dedicated:
            existingClusterSecret = (existing or {}).get(SECURITY_CONTROLLER_CLUSTER_SECRET_KEY, b"")
            if existing is not None and not existingClusterSecret:
                raise ValueError(
                    f"Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME!r} exists in this cluster but "
                    f"carries no usable {SECURITY_CONTROLLER_CLUSTER_SECRET_KEY!r} value. Refusing to "
                    f"generate a new cluster secret: every private key in the Security database is "
                    f"wrapped under the one this Secret was meant to hold."
                )
            if existingClusterSecret:
                clusterSecret = base64.b64encode(existingClusterSecret).decode("ascii")
            else:
                clusterSecret = fake_authority_bootstrap.generateClusterSecret()
            _log.info(
                "prepareClusterStart cluster_id=%s cluster secret %s",
                request.cluster_id,
                "reused" if existingClusterSecret else "generated",
            )
        return (
            replace(
                request,
                security_controller_bootstrap_token=token,
                security_controller_cluster_secret=clusterSecret,
            ),
            keptIssuedAt,
        )

    def readAuthorityMaterial(self, *, request: DeployRequest) -> AuthorityMaterial:
        """The public identity-authority material the cluster holds, for a render
        whose request carries none: in `fake` mode one bounded kubectl read of
        the authority's keys Secret and the bootstrap Secret; otherwise the
        request's own, with the bootstrap hash read from the bootstrap Secret's
        token (one bounded read) when the request carries no token. Raises
        `RuntimeError` when a Secret is absent (the prepare has not applied it),
        or holds no token where one is needed."""
        from lumecode.actgraph.cluster import fake_authority_bootstrap

        request = self._resolveServiceIdentityAuthority(request=request)
        if request.service_identity_authority != SERVICE_IDENTITY_AUTHORITY_FAKE:
            bootstrapHash = securityControllerBootstrapHash(request)
            if not bootstrapHash:
                # A re-deploy with no token (an enrolled cluster): the hash is
                # of the token the cluster's Secret holds, which the prepare kept.
                existing = self._readExistingSecret(
                    request=request,
                    name=SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
                    namespace=str(request.namespace).strip(),
                )
                if existing is None:
                    raise RuntimeError(
                        f"Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME} is not in namespace "
                        f"{request.namespace} yet"
                    )
                token = existing.get(SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY, b"").decode("utf-8").strip()
                if not token:
                    raise RuntimeError(f"Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME} holds no bootstrap token")
                bootstrapHash = hashlib.sha256(token.encode("utf-8")).hexdigest()
            return AuthorityMaterial(
                organization_id=request.organization_id,
                cluster_default_workload_identity=request.cluster_default_workload_identity,
                sim_anchors_pem=request.security_controller_trust.sim_anchors_pem,
                bootstrap_hash=bootstrapHash,
            )
        raw = self._captureKubectl(
            request=request,
            args=[
                "get",
                "secret",
                FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
                SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
                "-o",
                "json",
                "--ignore-not-found",
            ],
            namespace=request.namespace,
        )
        parsed = json.loads(raw) if raw.strip() else {}
        items = parsed.get("items", [parsed] if parsed.get("kind") == "Secret" else [])
        secrets: dict[str, dict[str, bytes]] = {}
        for item in items:
            name = str(item.get("metadata", {}).get("name", ""))
            secrets[name] = {
                str(key): base64.b64decode(str(value)) for key, value in (item.get("data") or {}).items()
            }
        missing = [
            name
            for name in (FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME, SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME)
            if name not in secrets
        ]
        if missing:
            raise RuntimeError(f"Secrets {missing} are not in namespace {request.namespace} yet")
        token = secrets[SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME].get(
            SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY, b""
        ).decode("utf-8").strip()
        if not token:
            raise RuntimeError(f"Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME} holds no bootstrap token")
        organizationId = str(request.organization_id).strip() or fake_authority_bootstrap.defaultFakeOrganizationId(
            cluster_id=_deployClusterId(request=request)
        )
        anchors = request.security_controller_trust.sim_anchors_pem
        if request.security_controller_trust.isEmpty():
            root = fake_authority_bootstrap.loadPrivateKeyPem(
                secrets[FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME].get(FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE, b"")
            )
            anchors = fake_authority_bootstrap.buildSimAnchorsPem(root.public_key())
        return AuthorityMaterial(
            organization_id=organizationId,
            cluster_default_workload_identity=(
                str(request.cluster_default_workload_identity).strip()
                or fake_authority_bootstrap.defaultFakeWorkloadIdentity(organization_id=organizationId)
            ),
            sim_anchors_pem=anchors,
            bootstrap_hash=hashlib.sha256(token.encode("utf-8")).hexdigest(),
        )

    def readKubeApiEndpoints(self, *, request: DeployRequest) -> tuple[KubeApiEndpoint, ...]:
        """The cluster's `default/kubernetes` Endpoints, one bounded kubectl read:
        every address of every subset with each of its TCP ports. These are the
        address and port a NetworkPolicy engine judges once it has translated
        the `kubernetes` Service's ClusterIP, so the gateway's API-server egress
        admits exactly them (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13).

        Raises `RuntimeError` when the Endpoints are absent, unreadable or hold
        no address or port: the deploy fails rather than render an any-address
        rule or a gateway that can never answer `GET /v1/podhealth`."""
        command = "kubectl get endpoints kubernetes -n default -o json"
        unrenderable = (
            f"the cluster's `default/kubernetes` Endpoints name no ready address and TCP "
            f"port (`{command}`), so the gateway's egress to the Kubernetes API server "
            f"(GET /v1/podhealth) cannot be rendered. Check the API server is up and the "
            f"deploying identity may get endpoints in namespace default."
        )
        try:
            raw = self._captureKubectl(
                request=request,
                args=["get", "endpoints", "kubernetes", "-o", "json"],
                namespace="default",
            )
        except subprocess.CalledProcessError as error:
            # Absent Endpoints (kubectl exits 1 with NotFound) or a denied
            # read: the same refusal, with what kubectl said and never its
            # argv, which carries the access token.
            raise RuntimeError(
                f"{unrenderable} kubectl exited {error.returncode}: {_stderrOf(error)}"
            ) from error
        try:
            parsed = json.loads(raw) if raw.strip() else {}
        except ValueError as error:
            raise RuntimeError(
                f"`{command}` answered a body that is not JSON; the gateway's API-server "
                f"egress cannot be rendered"
            ) from error
        endpoints: list[KubeApiEndpoint] = []
        subsets = parsed.get("subsets") if isinstance(parsed, dict) else None
        for subset in subsets if isinstance(subsets, list) else []:
            if not isinstance(subset, dict):
                continue
            ports = [
                port.get("port")
                for port in subset.get("ports") or []
                if isinstance(port, dict) and str(port.get("protocol") or "TCP") == "TCP"
            ]
            for address in subset.get("addresses") or []:
                ip = str(address.get("ip", "")).strip() if isinstance(address, dict) else ""
                for port in ports:
                    if not ip or isinstance(port, bool) or not isinstance(port, int):
                        continue
                    try:
                        ipaddress.ip_address(ip)
                    except ValueError as error:
                        raise RuntimeError(
                            f"`{command}` names {ip!r}, which is not an IP address"
                        ) from error
                    endpoint = KubeApiEndpoint(ip=ip, port=port)
                    if endpoint not in endpoints:
                        endpoints.append(endpoint)
        if not endpoints:
            raise RuntimeError(unrenderable)
        _log.info(
            "readKubeApiEndpoints cluster_id=%s endpoints=%s",
            request.cluster_id,
            ",".join(f"{endpoint.ip}:{endpoint.port}" for endpoint in endpoints),
        )
        return tuple(endpoints)

    def _withAuthorityMaterial(self, *, request: DeployRequest) -> tuple[DeployRequest, str | None]:
        """`request` with the public authority material filled in, and the
        bootstrap hash to render, when it carries no bootstrap token (a Cluster
        Manager render); otherwise `request` as it is and None (the hash is
        derived from its token)."""
        if str(request.security_controller_bootstrap_token).strip():
            return request, None
        material = self.readAuthorityMaterial(request=request)
        return (
            replace(
                request,
                organization_id=material.organization_id,
                cluster_default_workload_identity=material.cluster_default_workload_identity,
                security_controller_trust=replace(
                    request.security_controller_trust, sim_anchors_pem=material.sim_anchors_pem
                ),
            ),
            material.bootstrap_hash,
        )

    def observePreparedCluster(self, *, request: DeployRequest) -> PreparedTargets | None:
        """The origin's address and the merged hosts, read once without waiting;
        None while a public cluster's origin has no address. A private cluster,
        or any cluster off GKE, has nothing to wait for."""
        public_vip_by_service = self._readOriginLoadBalancerVip(request=request, after_wait=False)
        if public_vip_by_service is None:
            return None
        return self._preparedTargets(request=request, public_vip_by_service=public_vip_by_service)

    def _preparedTargets(
        self,
        *,
        request: DeployRequest,
        public_vip_by_service: dict[str, str],
    ) -> PreparedTargets:
        return PreparedTargets(
            public_vip_by_service=dict(public_vip_by_service),
            external_hosts=tuple(request.external_hosts),
            internal_hosts=tuple(request.internal_hosts),
        )

    @staticmethod
    def requestWithPreparedTargets(*, request: DeployRequest, prepared: PreparedTargets) -> DeployRequest:
        """`request` with the hosts `prepared` resolved."""
        return replace(
            request,
            external_hosts=tuple(prepared.external_hosts),
            internal_hosts=tuple(prepared.internal_hosts),
        )

    def issueClusterTls(self, *, request: DeployRequest, prepared: PreparedTargets) -> None:
        """The service TLS Secrets, issued for the hosts and VIPs `prepared`
        names."""
        request = self._resolveServiceIdentityAuthority(request=request)
        request, _ = self._withAuthorityMaterial(request=request)
        self._provisionClusterTlsSecrets(
            request=self.requestWithPreparedTargets(request=request, prepared=prepared),
            public_vip_by_service=dict(prepared.public_vip_by_service),
        )

    def finishDeploy(self, *, request: DeployRequest) -> None:
        """What `deploy` applies after the plan: the operator namespace's own
        registry pull credential (that namespace is created by the plan)."""
        self._applyOperatorNamespaceCredentialsIfNeeded(request=request)

    def _retry(
        self,
        *,
        max_attempts: int,
        sleep_seconds: int,
        fn: Callable[[], None],
        description: str,
    ) -> None:
        attempt = 1
        while True:
            try:
                fn()
                return
            except subprocess.CalledProcessError:
                if attempt >= max_attempts:
                    raise
                print(f"    Attempt {attempt}/{max_attempts} failed for: {description}")
                print(f"    Retrying in {sleep_seconds}s...")
                self._sleepFn(float(sleep_seconds))
                attempt += 1

    def _runCommand(self, *, command: list[str], cwd: Path | None = None) -> None:
        self._commandRunner.runCommand(command=command, cwd=cwd)

    def _runCommandWithInput(
        self,
        *,
        command: list[str],
        input_text: str,
        cwd: Path | None = None,
    ) -> None:
        self._commandRunner.runCommandWithInput(command=command, input_text=input_text, cwd=cwd)

    def _captureCommand(self, *, command: list[str], cwd: Path | None = None) -> str:
        return self._commandRunner.captureCommand(command=command, cwd=cwd)

    def _runKubectl(
        self,
        *,
        request: DeployRequest,
        args: list[str],
        namespace: str | None,
    ) -> None:
        command = self._kubectlCommand(request=request)
        if namespace is not None and namespace.strip():
            command.extend(["-n", namespace.strip()])
        command.extend(args)
        self._runCommand(command=command)

    def _captureKubectl(
        self,
        *,
        request: DeployRequest,
        args: list[str],
        namespace: str | None,
    ) -> str:
        command = self._kubectlCommand(request=request)
        if namespace is not None and namespace.strip():
            command.extend(["-n", namespace.strip()])
        command.extend(args)
        return self._captureCommand(command=command)

    def _kubectlCommand(self, *, request: DeployRequest) -> list[str]:
        # --request-timeout guards against an unresponsive API server. Without
        # it, subprocess.run has no timeout and will hang indefinitely if the
        # server stops responding mid-session (e.g. a stalled TCP connection
        # after cluster creation). _retry only catches CalledProcessError, not a
        # hung subprocess, so the timeout must live here.
        command = ["kubectl", "--context", request.kube_context, "--request-timeout=60s"]
        if request.provider_id == "gke":
            access_token = request.gcloud_access_token.strip()
            if not access_token:
                raise ValueError("--gcloud-access-token is required with --provider=gke.")
            command.extend(["--token", access_token])
        # Only a caller that names its own kubeconfig (Cluster Manager's per-call
        # file, design section 11.3); `lumectl` names none, so its argv is as it was.
        kubeconfig = request.kubeconfig_path.strip()
        if kubeconfig:
            command.append(f"--kubeconfig={kubeconfig}")
        return command

    def _ensureKubeApiReachable(self, *, request: DeployRequest) -> None:
        """Switch context and wait for the API server, at most once per deploy.

        Both halves are read-only and both retry, so calling this earlier than
        the main sequence does costs nothing and mutates nothing -- which is
        what lets the `fake`-mode material step, which has to read Secrets
        back, run before the validations without moving the validations after
        anything destructive. The memo is what keeps the second call from
        spending the readiness wait twice.
        """
        if self._kubeApiReachable:
            return
        self._switchKubectlContext(request=request)
        self._waitForKubeApiReady(request=request)
        self._kubeApiReachable = True

    def _switchKubectlContext(self, *, request: DeployRequest) -> None:
        print(f"==> Switching kubectl context to {request.kube_context}...")
        self._retry(
            max_attempts=20,
            sleep_seconds=2,
            fn=lambda: self._runCommand(
                command=["kubectl", "config", "use-context", request.kube_context]
            ),
            description=f"kubectl config use-context {request.kube_context}",
        )

    def _waitForKubeApiReady(self, *, request: DeployRequest) -> None:
        print("==> Waiting for Kubernetes API server readiness...")
        self._retry(
            max_attempts=90,
            sleep_seconds=2,
            fn=lambda: self._runKubectl(request=request, args=["get", "--raw=/readyz"], namespace=None),
            description="kubectl get --raw=/readyz",
        )
        self._retry(
            max_attempts=60,
            sleep_seconds=2,
            fn=lambda: self._runKubectl(request=request, args=["get", "nodes"], namespace=None),
            description="kubectl get nodes",
        )
        self._retry(
            max_attempts=30,
            sleep_seconds=2,
            fn=lambda: self._runKubectl(
                request=request,
                args=["wait", "--for=condition=Ready", "nodes", "--all", "--timeout=10s"],
                namespace=None,
            ),
            description="kubectl wait --for=condition=Ready nodes --all --timeout=10s",
        )
        print("    Kubernetes API server is ready.")

    def _deleteIdentityNamespaces(self, *, request: DeployRequest) -> None:
        """Remove the identity namespaces the Security Controller created.

        They are not children of the control namespace -- they are top-level
        namespaces, named unpredictably, created long after the deploy -- so
        deleting the control namespace leaves every one of them behind, holding
        the previous cluster's ServiceAccounts, RoleBindings and pull secrets.
        A `--clean` deploy that left those would not be a cluster restart.

        Found by the label the controller stamps on each one, which is the only
        handle a deployer has: there is no list of them anywhere on the client
        side. The label is **listed** rather than deleted by, and the result is
        then narrowed to the names this control namespace owns. One kube
        context routinely holds several Lumesof clusters -- a developer's
        minikube with `actgraph` and `actgraph-scratch` side by side is
        the normal case -- and the label carries no cluster in it, so deleting
        by selector would tear down the identity namespaces of every other
        cluster in the context. `identityNamespaceName` builds them as
        `<control-namespace>-id-<hash>`, so that prefix is the ownership test.

        Deleted with `--wait=false`, the same convention
        `_deleteNamespaceRobust` uses for the control namespace: a namespace
        can sit in `Terminating` indefinitely behind a stuck finalizer, and
        `kubectl delete` waits by default with no timeout, through a
        `subprocess.run(check=True)` that has none either. That combination
        hangs `--clean` after the control namespace has already been deleted,
        which is the worst possible place to stop. `--ignore-not-found` because
        the namespaces may already be going away.
        """
        selector = (
            f"{namespacePosture.IDENTITY_NAMESPACE_LABEL_KEY}"
            f"={namespacePosture.IDENTITY_NAMESPACE_LABEL_VALUE}"
        )
        prefix = f"{request.namespace}-id-"
        print(f"==> Deleting identity namespaces labelled {selector}...")
        try:
            listed = self._captureKubectl(
                request=request,
                args=["get", "namespace", "-l", selector, "-o", "name"],
                namespace=None,
            )
        except subprocess.CalledProcessError:
            # Same tolerance the control namespace's own delete has: a context
            # that has gone away must not turn a redeploy into a failure.
            print("    Identity namespace cleanup did not complete; continuing.")
            return

        owned = []
        for line in (listed or "").splitlines():
            name = line.strip()
            if not name:
                continue
            # `-o name` prints `namespace/<name>`.
            name = name.split("/", 1)[-1]
            if name.startswith(prefix):
                owned.append(name)
        if not owned:
            print("    No identity namespaces belong to this cluster.")
            return

        print(f"    Deleting {', '.join(owned)}...")
        try:
            self._runKubectl(
                request=request,
                args=[
                    "delete",
                    "namespace",
                    *owned,
                    "--ignore-not-found",
                    "--wait=false",
                ],
                namespace=None,
            )
        except subprocess.CalledProcessError:
            print("    Identity namespace cleanup did not complete; continuing.")

    def _deleteClusterNamespacesForClean(self, *, request: DeployRequest) -> None:
        """Delete everything `--clean` is defined to clear.

        One call site, and it is deliberately late: after every input has been
        validated and after the cluster is known reachable, as the first
        mutating step of the deploy. Deleting earlier was tried and withdrawn,
        because it destroyed the cluster before the deploy had established that
        it could go on, and a `--clean` with a bad flag then left nothing
        running and nothing rebuilt.

        A `fake`-mode deploy reads the authority's Secrets back *before* this
        runs, and it does not need them deleted first: it passes
        `rebuilding=request.clean` and skips the read-backs instead. Those
        read-backs exist to protect material the cluster still depends on, and
        a `--clean` deploy depends on none of it, so refusing on what came back
        would be a decision about state that is about to stop existing.
        """
        print(f"==> Deleting namespace {request.namespace}...")
        self._deleteNamespaceRobust(request=request)
        self._deleteIdentityNamespaces(request=request)
        # The legacy operator namespace is part of the cluster while the
        # transitional bypass is in effect -- Flow Server places operator
        # Pods there when no Security Controller is configured -- so a clean
        # deploy has to remove it too. Leaving it would keep
        # debug-preserved operator Deployments and a stale NetworkPolicy
        # from the previous cluster, which is exactly what "cluster restart"
        # is defined to clear. It stays here after the bypass is removed as
        # well, because a cluster deployed before then still has one, and
        # deleting a namespace that does not exist is a no-op.
        if kubernetesExecutor.isKubernetesExecutorType(request.executor_type):
            operator_namespace = kubernetesExecutor.buildOperatorNamespace(
                request.namespace
            )
            print(f"==> Deleting namespace {operator_namespace}...")
            self._deleteNamespaceRobust(
                request=request, namespace=operator_namespace
            )

    def _deleteNamespaceRobust(self, *, request: DeployRequest, namespace: str = "") -> None:
        target_namespace = str(namespace).strip() or request.namespace
        if target_namespace != request.namespace:
            request = replace(request, namespace=target_namespace)
        try:
            self._runCommand(command=["kubectl", "config", "get-contexts", request.kube_context])
        except subprocess.CalledProcessError:
            print(f"    Context {request.kube_context} is unavailable, skipping namespace cleanup.")
            return

        try:
            self._runKubectl(
                request=request,
                args=["get", "namespace", request.namespace],
                namespace=None,
            )
        except subprocess.CalledProcessError:
            print(f"    Namespace {request.namespace} not found, skipping.")
            return

        print(f"    Deleting namespace {request.namespace}...")
        try:
            self._runKubectl(
                request=request,
                args=["delete", "namespace", request.namespace, "--wait=false"],
                namespace=None,
            )
        except subprocess.CalledProcessError:
            pass

        try:
            self._runKubectl(
                request=request,
                args=[
                    "wait",
                    "--for=delete",
                    f"namespace/{request.namespace}",
                    f"--timeout={NAMESPACE_DELETE_WAIT_SECS}s",
                ],
                namespace=None,
            )
            print("    Namespace deleted.")
            return
        except subprocess.CalledProcessError:
            pass

        print(
            f"    Namespace {request.namespace} deletion did not complete within "
            f"{NAMESPACE_DELETE_WAIT_SECS}s (GKE cloud-controller can take several minutes "
            "to clean up LoadBalancer forwarding rules); clearing finalizers..."
        )
        self._runKubectl(
            request=request,
            args=["patch", "namespace", request.namespace, "--type=merge", "-p", '{"spec":{"finalizers":[]}}'],
            namespace=None,
        )
        self._runKubectl(
            request=request,
            args=[
                "wait",
                "--for=delete",
                f"namespace/{request.namespace}",
                f"--timeout={NAMESPACE_DELETE_FINALIZER_WAIT_SECS}s",
            ],
            namespace=None,
        )
        print("    Namespace deleted after finalizer cleanup.")

    def _captureGcloudUserAccessToken(self) -> str:
        if shutil.which("gcloud") is None:
            raise RuntimeError("gcloud is not installed or not in PATH.")
        try:
            return self._captureCommand(command=["gcloud", "auth", "print-access-token"])
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                "gcloud user authentication is required for TLS certificate issuance. "
                "Run `gcloud auth login` or pass --gcloud-access-token."
            ) from exc

    def _refreshRegistryPublishCredentials(self, *, request: DeployRequest) -> None:
        """Refresh the token `bazel run <publish target>` pushes with.

        Only for the Lumesof registry. A cluster pulling from anywhere else
        has no Google credential to refresh, and asking for one would run
        `gcloud` on a deploy that needs no Google account at all.
        """
        if str(request.oci_registry_type).strip() != "gcr":
            return
        self._captureGcloudUserAccessToken()

    def _resolveClusterOciRegistryBase(self, *, request: DeployRequest) -> str:
        explicit = str(request.registry_base).strip()
        if explicit:
            return explicit
        if request.image_source == IMAGE_SOURCE_RELEASE:
            return resolveClusterOciRegistryBase(build=False)
        return resolveClusterOciRegistryBase(build=request.build)

    def _resolvePinnedDigests(self, *, request: DeployRequest) -> tuple[tuple[str, str], ...]:
        """Resolve each release-mode tag ref to a digest (RELEASE_DESIGN.md §5).

        Keys with an `--image` override are not looked up, nor keys whose
        provider value the shape does not render (`providerPinnedImageKeys`: a
        role holding a literal), so a pin never replaces an author's image. A
        tag the registry answers with 404 raises, before anything is applied. A
        key whose lookup fails for any other reason is left out of the result
        and renders its tag.
        """
        if request.image_source != IMAGE_SOURCE_RELEASE or not request.pin_images:
            return ()
        registry_base = self._resolveClusterOciRegistryBase(request=request)
        overridden = {key for key, _ in request.image_overrides}
        tag_refs = {
            key: releaseImageTagRef(
                key=key, registry_base=registry_base, release_tag=request.release_tag
            )
            for key in providerPinnedImageKeys(requireShape(request.shape))
            if key not in overridden
        }
        result = pinImageRefs(tag_refs, resolver=self._imageDigestResolver)
        if result.missing:
            raise RuntimeError(
                missingReleaseTagMessage(release_tag=request.release_tag, missing=result.missing)
            )
        return tuple(sorted((key, ref.partition("@")[2]) for key, ref in result.pinned.items()))

    def _printImageSource(self, *, request: DeployRequest) -> None:
        """Print where the images come from and the ref each one renders as."""
        registry_base = self._resolveClusterOciRegistryBase(request=request)
        tag = request.release_tag if request.image_source == IMAGE_SOURCE_RELEASE else request.image_tag
        print(f"==> Image source: {request.image_source} {tag} ({registry_base})")
        for key, ref in renderedImageRefs(
            request=self._buildMaterializeRequest(request=request, output_dir="")
        ):
            print(f"    {key}: {ref}")

    def _resolveGcloudAccessToken(self, *, request: DeployRequest) -> str:
        explicitToken = request.gcloud_access_token.strip()
        if explicitToken:
            return explicitToken
        return self._captureGcloudUserAccessToken()

    def _resolveCasAccessToken(self, *, request: DeployRequest) -> str:
        """The token the service TLS certificates are requested with: the
        request's `cas_access_token` (Cluster Manager's own identity); else,
        only when the request opts in with `cas_token_from_gcloud` (`lumectl`),
        the deploy's gcloud token. Neither raises `RuntimeError`: issuance
        never falls back to another identity unless the caller asked."""
        casToken = request.cas_access_token.strip()
        if casToken:
            return casToken
        if request.cas_token_from_gcloud:
            return self._resolveGcloudAccessToken(request=request)
        raise RuntimeError("no CA Service identity for TLS issuance")

    def _buildAndPublishDeployImagesIfRequested(self, *, request: DeployRequest) -> None:
        if not request.build:
            return
        # Release mode pulls published images; it never builds or pushes.
        if request.image_source == IMAGE_SOURCE_RELEASE:
            raise RuntimeError("_buildAndPublishDeployImagesIfRequested must not run in release mode")
        print("==> Building and publishing images via Bazel...")
        dev_registry = self._resolveClusterOciRegistryBase(request=request)
        targets = list(BAZEL_PUBLISH_TARGETS)
        authority = normalizeServiceIdentityAuthority(
            service_identity_authority=request.service_identity_authority
        )
        isFakeAuthority = authority == SERVICE_IDENTITY_AUTHORITY_FAKE
        if isFakeAuthority:
            # The same condition materialization uses to decide whether to
            # render the fake authority at all.
            targets.extend(FAKE_AUTHORITY_PUBLISH_TARGETS)
        if isFakeAuthority or str(request.sim_api_base_url).strip():
            # The same condition materialization uses to decide whether to
            # render the Security Controller at all -- which, since the knob
            # gained a `fake` default, is every cluster. It is still written as
            # a condition rather than folded into BAZEL_PUBLISH_TARGETS so the
            # publish list and the rendered components come from one place.
            # Publishing for every
            # provider, including local, is deliberate: this is not an operator
            # image, so there is no Minikube side-load path for it, and a local
            # cluster pulls it from the dev registry exactly like flow-server.
            targets.extend(SECURITY_CONTROLLER_PUBLISH_TARGETS)
        for target in targets:
            self._refreshRegistryPublishCredentials(request=request)
            print(f"    bazel run {target}")
            self._runCommand(
                command=[
                    "bazel",
                    "run",
                    target,
                    "--//bazel/pkg:oci_publish_env=dev",
                    f"--//bazel/pkg:oci_dev_repo={dev_registry}",
                ],
                cwd=self._repoRoot,
            )

    def _minikubeImageLoadProfile(self, *, request: DeployRequest) -> str:
        """The minikube profile this deploy side-loads images into, or "".

        One answer to "do the images go in through the local Docker daemon or
        through a registry", so the publish step and the load step below cannot
        disagree and push an image that was also side-loaded.

        `local` always names a profile. A `kubeconfig` deploy names one only
        when its context is the minikube profile, because that is the same
        cluster reached by another route; any other context is a cluster with
        no local daemon to load into, and its images have to come from a
        registry it can reach.
        """
        if not request.build:
            return ""
        if not kubernetesExecutor.isKubernetesExecutorType(request.executor_type):
            return ""
        provider_id = str(request.provider_id).strip()
        if provider_id not in ("local", "kubeconfig"):
            return ""
        profile = str(request.kube_context).strip() or DEFAULT_MINIKUBE_PROFILE
        if provider_id == "kubeconfig" and profile != DEFAULT_MINIKUBE_PROFILE:
            return ""
        return profile

    def _publishOperatorExecutorImagesIfRequested(self, *, request: DeployRequest) -> None:
        """Publish the sidecar image a Kubernetes-executor deploy will pull.

        The counterpart to `_loadOperatorImagesIntoMinikubeIfRequested`, for
        every deploy that has no local daemon to load into. Operator Pods run
        the sidecar as an init container, so without this the Pod never leaves
        Init:ImagePullBackOff -- and because the side-load path places the same
        image, a run that side-loads cannot detect that it was never published.

        The sample operator images are not published here: the smoke tests
        publish their own operator images as part of registering a DAG.
        """
        if not request.build:
            return
        # Release mode pulls published images; it never builds or pushes.
        if request.image_source == IMAGE_SOURCE_RELEASE:
            raise RuntimeError("_publishOperatorExecutorImagesIfRequested must not run in release mode")
        if not kubernetesExecutor.isKubernetesExecutorType(request.executor_type):
            return
        if self._minikubeImageLoadProfile(request=request):
            return
        dev_registry = self._resolveClusterOciRegistryBase(request=request)
        print("==> Publishing operator executor images via Bazel...")
        for target in KUBERNETES_EXECUTOR_PUBLISH_TARGETS:
            self._refreshRegistryPublishCredentials(request=request)
            print(f"    bazel run {target}")
            self._runCommand(
                command=[
                    "bazel",
                    "run",
                    target,
                    "--//bazel/pkg:oci_publish_env=dev",
                    f"--//bazel/pkg:oci_dev_repo={dev_registry}",
                ],
                cwd=self._repoRoot,
            )

    def _loadOperatorImagesIntoMinikubeIfRequested(self, *, request: DeployRequest) -> None:
        """Place the sidecar and sample operator images inside Minikube.

        Operator Pods pull by reference on the node, and minikube has no shared
        registry to pull from, so each image is loaded into the Docker daemon by
        its Bazel target, retagged to the reference the cluster configuration
        names, and transferred into the profile. Every step is a fixed target
        and a fixed tag, so the result does not depend on what happens to be in
        a registry.

        This is a developer flow, on `local` and on a `kubeconfig` deploy whose
        context names the same minikube cluster. It is not how a self-hosted
        install gets its images: that install pulls them from the public SDK
        registry at the release tag (RELEASE_DESIGN.md §6).
        """
        profile = self._minikubeImageLoadProfile(request=request)
        if not profile:
            return
        # Release mode pulls published images; it never builds or pushes.
        if request.image_source == IMAGE_SOURCE_RELEASE:
            raise RuntimeError("_loadOperatorImagesIntoMinikubeIfRequested must not run in release mode")
        registry_base = self._resolveClusterOciRegistryBase(request=request)
        print(f"==> Loading operator executor images into minikube profile {profile}...")
        for image_load in MINIKUBE_OPERATOR_IMAGE_LOADS:
            image_ref = joinRegistryImage(
                registry_base=registry_base,
                image_path=image_load.image_path,
                image_tag=request.image_tag,
            )
            print(f"    bazel run {image_load.load_target}")
            self._runCommand(
                command=["bazel", "run", image_load.load_target],
                cwd=self._repoRoot,
            )
            self._runCommand(command=["docker", "tag", image_load.local_tag, image_ref])
            self._runCommand(
                command=["minikube", f"--profile={profile}", "image", "load", image_ref]
            )

    def _applyOperatorNamespaceCredentialsIfNeeded(self, *, request: DeployRequest) -> None:
        """Give the legacy operator namespace its own registry pull credential.

        A Secret is namespaced, so the control namespace's `gar-pull` is not
        reachable from operator Pods. The operator ServiceAccounts are rendered
        referencing this name, and it is applied after the plan because the
        namespace it lands in is created by the plan.

        Only the legacy namespace of the transitional bypass is served here,
        and at this commit that is the only namespace operator Pods ever run
        in: the controller-configured path needs a Service Identity Manager,
        none exists yet, so a default deploy renders the bypass. Identity
        namespaces are created by the Security Controller at admission, long
        after any deploy; from PR #6334 onward the controller is what carries
        the registry pull secret into them, which is why this step never grew
        a second case. It goes away with the bypass.
        """
        if not kubernetesExecutor.isKubernetesExecutorType(request.executor_type):
            return
        if str(request.oci_registry_type).strip() != "gcr":
            return
        operator_namespace = kubernetesExecutor.buildOperatorNamespace(request.namespace)
        print(f"==> Refreshing GAR pull secret in {operator_namespace}...")
        gcloudAccessToken = self._resolveGcloudAccessToken(request=request)
        self._applyManifestViaStdin(
            request=request,
            namespace=operator_namespace,
            content=self._buildSecretManifestJson(
                namespace=operator_namespace,
                name=OPERATOR_IMAGE_PULL_SECRET_NAME,
                secretType="kubernetes.io/dockerconfigjson",
                data={
                    ".dockerconfigjson": self._buildGarDockerConfigJson(
                        gcloudAccessToken=gcloudAccessToken
                    ),
                },
            ),
        )

    @staticmethod
    def _buildGarDockerConfigJson(*, gcloudAccessToken: str) -> str:
        return json.dumps(
            {
                "auths": {
                    "us-central1-docker.pkg.dev": {
                        "username": "oauth2accesstoken",
                        "password": gcloudAccessToken,
                        "email": "none@example.com",
                        "auth": base64.b64encode(
                            f"oauth2accesstoken:{gcloudAccessToken}".encode("utf-8")
                        ).decode("ascii"),
                    }
                }
            },
            separators=(",", ":"),
        )

    def _applyYaml(self, *, request: DeployRequest, namespace: str | None, content: str) -> None:
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False) as temp_file:
            temp_file.write(content)
            temp_path = Path(temp_file.name)
        try:
            self._runKubectl(request=request, args=["apply", "-f", str(temp_path)], namespace=namespace)
        finally:
            temp_path.unlink(missing_ok=True)

    def _applyManifestViaStdin(self, *, request: DeployRequest, namespace: str | None, content: str) -> None:
        command = self._kubectlCommand(request=request)
        if namespace is not None and namespace.strip():
            command.extend(["-n", namespace.strip()])
        command.extend(["apply", "-f", "-"])
        self._runCommandWithInput(command=command, input_text=content)

    def _applyNamespaceAndCredentials(self, *, request: DeployRequest) -> None:
        print("==> Applying namespace...")
        self._applyManifestViaStdin(
            request=request,
            namespace=None,
            content=(
                "apiVersion: v1\n"
                "kind: Namespace\n"
                "metadata:\n"
                f"  name: {request.namespace}\n"
            ),
        )

        print("==> Waiting for default service account to be created...")
        self._retry(
            max_attempts=60,
            sleep_seconds=1,
            fn=lambda: self._runKubectl(
                request=request,
                args=["get", "serviceaccount", "default"],
                namespace=request.namespace,
            ),
            description="kubectl get serviceaccount default",
        )

        # Everything below serves the Lumesof registry. A cluster pulling from
        # anywhere else has no token to resolve, no `gar-pull` Secret to hold,
        # and nothing to patch the default ServiceAccount with -- and resolving
        # a token would run `gcloud`, which a bring-your-own cluster must not
        # need. Same predicate as `_applyOperatorNamespaceCredentialsIfNeeded`.
        if str(request.oci_registry_type).strip() != "gcr":
            return

        gcloudAccessToken = self._resolveGcloudAccessToken(request=request)

        print("==> Refreshing GAR pull secret...")
        dockerConfigJson = self._buildGarDockerConfigJson(
            gcloudAccessToken=gcloudAccessToken
        )
        self._applyManifestViaStdin(
            request=request,
            namespace=request.namespace,
            content=self._buildSecretManifestJson(
                namespace=request.namespace,
                name=OPERATOR_IMAGE_PULL_SECRET_NAME,
                secretType="kubernetes.io/dockerconfigjson",
                data={
                    ".dockerconfigjson": dockerConfigJson,
                },
            ),
        )

        print("==> Patching default service account with imagePullSecrets...")
        self._runKubectl(
            request=request,
            args=[
                "patch",
                "serviceaccount",
                "default",
                "-p",
                json.dumps(
                    {
                        "imagePullSecrets": [
                            {"name": OPERATOR_IMAGE_PULL_SECRET_NAME}
                        ]
                    }
                ),
            ],
            namespace=request.namespace,
        )

    @staticmethod
    def _resolveServiceIdentityAuthority(*, request: DeployRequest) -> DeployRequest:
        """Normalize the knob and fill in the URL and token environment it owns, or refuse.

        Runs before the first kubectl call. Returns the request every later step
        uses, so the URL validated here is the URL materialization renders: one
        resolution, not two that could disagree.
        """
        authority = normalizeServiceIdentityAuthority(
            service_identity_authority=request.service_identity_authority
        )
        # In this order, so the first refusal names the first value in conflict.
        simApiBaseUrl = resolveSimApiBaseUrl(
            service_identity_authority=authority,
            sim_api_base_url=request.sim_api_base_url,
            namespace=request.namespace,
        )
        return replace(
            request,
            service_identity_authority=authority,
            sim_api_base_url=simApiBaseUrl,
            token_env=resolveTokenEnv(
                service_identity_authority=authority,
                token_env=request.token_env,
            ),
            cts_base_url=resolveCtsBaseUrl(
                service_identity_authority=authority,
                cts_base_url=request.cts_base_url,
            ),
        )

    def _prepareFakeAuthorityMaterial(
        self, *, request: DeployRequest, rebuilding: bool = False
    ) -> _FakeAuthorityMaterial:
        """Do Cluster Manager's job for a `fake`-mode cluster (SC design §8.1, §8.7).

        In `lumesof` mode every one of these values arrives on the request:
        Cluster Manager holds the authority's keys, mints the bootstrap token,
        generates the wrapping secret, and hands over the trust material to
        pin. A `fake`-mode cluster has no Cluster Manager, so `lumectl` is it.

        Runs after the kubectl context is selected and the API server answers,
        because it reads this cluster's existing Secrets and a failed read is
        not "no Secret". It still runs before validation, deliberately: what it
        fills in is exactly what `_validateSecurityControllerBootstrapInputs`
        and `_validateSecurityControllerInputs` then check, so the generated
        values face the same refusals a caller-supplied set would.

        Three of the four are read back from the cluster before anything is
        generated, because they are not interchangeable across deploys:

        - **the authority's root key.** Every certificate the authority ever
          issued chains to it, and the cluster pinned its public half at its
          first deploy. A regenerated root is a cluster whose Security
          Controller certificate verifies against nothing.
        - **the cluster secret.** The Security Controller wrapped its
          operational key under it. A new one makes that row unreadable, and
          the controller cannot tell "the secret changed" from "the row is
          corrupt".
        - **the fixed capability token.** It is the cluster's whole job
          admission credential in `fake` mode (design §8.7): the Security
          Controller mounts it and compares every submitted bearer against it,
          and a developer's `lumectl` submits the copy this deploy stored for
          them. Regenerating it on every deploy would invalidate every stored
          copy, so a redeploy of a cluster that already has one keeps it.

        The bootstrap token is the exception: it is minted fresh every deploy,
        because it is a two-hour credential and re-minting is cheaper than
        reading one back. Handing a fresh one to an already-enrolled cluster is
        harmless -- the Security Controller reads the token only while it has
        no identity.

        Anything the caller *did* supply wins. A caller who brought their own
        trust material or bootstrap token is either testing or migrating, and
        silently overwriting it would be the surprise.

        `rebuilding` is `--clean`, and it turns every read off rather than
        turning the refusals off. The namespace holding this material is going
        to be deleted a few steps below, so reading it and then deciding from
        what came back is a decision about state that will not exist by the
        time anything acts on it -- and the refusals exist precisely to protect
        material the cluster still depends on, which a rebuild does not. Every
        refusal stays exactly as it is for a deploy that is not rebuilding.

        This runs *before* the delete, not after, and that ordering is
        deliberate: the delete is the first mutating step of the deploy and
        must come after every validation, so a `--clean` deploy that is going
        to be refused destroys nothing. The consequence is that the root key,
        the cluster secret and the fixed capability token are always
        regenerated on a `--clean` deploy, which is safe only because the
        databases are re-initialised with the namespace -- nothing is left
        wrapped under the old secret or chained to the old root.

        Returns the request every later step uses, the Secret manifests to
        apply once the namespace exists -- the authority's root key and the
        fixed capability token (applied there rather than here: on a fresh
        cluster the namespace does not exist yet, and `--clean` deletes it
        after this runs) -- and the fixed token itself, which `deploy` stores
        on this machine after that apply and not before.
        """
        # Imported here, not at module scope, for the reason
        # `_validateSecurityControllerTrust` gives: every `lumectl` command
        # reaches this module, and `cryptography` is in the deploy path's lock
        # but not in the lock of targets that only wanted to parse a command
        # line.
        from lumecode.actgraph.cluster import fake_authority_bootstrap

        _t_fake = time.monotonic()
        namespace = str(request.namespace).strip()
        _log.info("_prepareFakeAuthorityMaterial step=read_keys rebuilding=%s", rebuilding)
        existingKeys = (
            None
            if rebuilding
            else self._readExistingSecret(
                request=request,
                name=FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
                namespace=namespace,
            )
        )
        _log.info("_prepareFakeAuthorityMaterial step=read_keys done elapsed_s=%.1f", time.monotonic() - _t_fake)
        keys = self._resolveFakeAuthorityKeys(existing=existingKeys)
        keysSecretManifest = self._buildSecretManifestJson(
            namespace=namespace,
            name=FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
            secretType="Opaque",
            data={
                FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE: (
                    fake_authority_bootstrap.encodePrivateKeyPem(keys.root)
                ),
            },
        )

        clusterId = _deployClusterId(request=request)

        _log.info("_prepareFakeAuthorityMaterial step=resolve_fixed_token elapsed_s=%.1f", time.monotonic() - _t_fake)
        fixedToken = self._resolveFixedCapabilityToken(
            request=request, namespace=namespace, rebuilding=rebuilding
        )
        _log.info("_prepareFakeAuthorityMaterial step=resolve_fixed_token done elapsed_s=%.1f", time.monotonic() - _t_fake)
        fixedTokenSecretManifest = self._buildSecretManifestJson(
            namespace=namespace,
            name=SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
            secretType="Opaque",
            data={SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY: fixedToken},
        )
        organizationId = str(request.organization_id).strip()
        if not organizationId:
            organizationId = fake_authority_bootstrap.defaultFakeOrganizationId(
                cluster_id=clusterId
            )
            print(
                f"==> Fake identity authority: derived organization id "
                f"{organizationId} for cluster {clusterId}."
            )

        clusterSecret = str(request.security_controller_cluster_secret).strip()
        if clusterSecret:
            print(
                "==> Fake identity authority: keeping the caller-supplied "
                "Security Controller cluster secret."
            )
        else:
            _log.info("_prepareFakeAuthorityMaterial step=read_bootstrap elapsed_s=%.1f", time.monotonic() - _t_fake)
            existingBootstrap = (
                None
                if rebuilding
                else self._readExistingSecret(
                    request=request,
                    name=SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
                    namespace=namespace,
                )
            )
            _log.info("_prepareFakeAuthorityMaterial step=read_bootstrap done elapsed_s=%.1f", time.monotonic() - _t_fake)
            # Back to base64: that is the form a `DeployRequest` carries and
            # the form the Secret's own value is re-encoded from, and the raw
            # bytes are not text.
            existingClusterSecret = (existingBootstrap or {}).get(
                SECURITY_CONTROLLER_CLUSTER_SECRET_KEY, b""
            )
            if existingBootstrap is not None and not existingClusterSecret:
                # The Secret is there and its cluster-secret key is missing or
                # empty. Section 8.7: only an explicit not-found may mean
                # generate, and `_readExistingSecret` returns `None` for that
                # and only that. Generating here would mint a new cluster
                # secret while the Security database still holds private keys
                # wrapped under the old one -- every one of them becomes
                # unopenable, and no retry recovers them.
                raise ValueError(
                    f"Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME!r} "
                    f"exists in this cluster but carries no usable "
                    f"{SECURITY_CONTROLLER_CLUSTER_SECRET_KEY!r} value. "
                    f"Refusing to generate a new cluster secret: every private "
                    f"key in the Security database is wrapped under the one "
                    f"this Secret was meant to hold, and a new one makes them "
                    f"permanently unopenable. Pass "
                    f"--security-controller-cluster-secret-file (a file holding it) to supply it, or "
                    f"delete the Secret only if the cluster is being rebuilt."
                )
            clusterSecret = (
                base64.b64encode(existingClusterSecret).decode("ascii")
                if existingClusterSecret
                else ""
            )
            if not clusterSecret:
                clusterSecret = fake_authority_bootstrap.generateClusterSecret()

        token = str(request.security_controller_bootstrap_token).strip()
        if token:
            print(
                "==> Fake identity authority: keeping the caller-supplied "
                "Security Controller bootstrap token."
            )
        else:
            # The identity design §6.2 sequence itself is the token library's,
            # not this path's: Service Identity Manager mints the same
            # credential the same way, and one implementation is what keeps
            # them from drifting apart.
            from lumecode.iam.service_identity_tokens.bootstrap import (
                mintBootstrapSecurityControllerToken,
            )
            from lumecode.iam.service_identity_tokens.contract import (
                CertifiedIdentity,
            )

            _log.info("_prepareFakeAuthorityMaterial step=mint_bootstrap_token elapsed_s=%.1f", time.monotonic() - _t_fake)
            # This path holds the fake authority's root, so it is the
            # authority here: it draws the Security Controller's identity UUID
            # (OIDC design §16.4) and certifies it in the bootstrap
            # certificate, and the authority adopts that UUID at enrollment,
            # so the Security Controller keeps one UUID from bootstrap on.
            token = mintBootstrapSecurityControllerToken(
                root_key=keys.root,
                cluster_id=clusterId,
                issuer_common_name=(
                    fake_authority_bootstrap.FAKE_AUTHORITY_ISSUER_COMMON_NAME
                ),
                # The services audience the fake authority rendered beside
                # this Security Controller verifies (SIM design §5, §8;
                # unified design §4.4), under the fake set's SIM issuer
                # (§4.5), which the authority verifies too.
                audience=FAKE_TOKEN_ENV.servicesAudience,
                certified_identity=CertifiedIdentity(
                    identityUuid=uuid.uuid4(),
                    organizationId=_parseFakeOrganizationId(organizationId),
                ),
                issuer=FAKE_TOKEN_ENV.simIssuer,
            )
            _log.info("_prepareFakeAuthorityMaterial step=mint_bootstrap_token done elapsed_s=%.1f", time.monotonic() - _t_fake)

        trust = request.security_controller_trust
        if trust.isEmpty():
            trust = SecurityControllerTrust(
                sim_anchors_pem=fake_authority_bootstrap.buildSimAnchorsPem(
                    keys.root.public_key()
                ),
            )
        else:
            print(
                "==> Fake identity authority: keeping the caller-supplied "
                "Security Controller trust material."
            )

        defaultIdentity = str(request.cluster_default_workload_identity).strip()
        if not defaultIdentity:
            defaultIdentity = fake_authority_bootstrap.defaultFakeWorkloadIdentity(
                organization_id=organizationId
            )
            print(
                f"==> Fake identity authority: derived default workload identity "
                f"{defaultIdentity}."
            )

        return _FakeAuthorityMaterial(
            request=replace(
                request,
                organization_id=organizationId,
                cluster_default_workload_identity=defaultIdentity,
                security_controller_bootstrap_token=token,
                security_controller_cluster_secret=clusterSecret,
                security_controller_trust=trust,
            ),
            secret_manifests=[keysSecretManifest, fixedTokenSecretManifest],
            fixed_capability_token=fixedToken,
        )

    @staticmethod
    def _resolveFakeAuthorityKeys(*, existing: dict[str, bytes] | None):
        """Reuse the authority's root key when the cluster already has it.

        Only a cluster that has no keys Secret at all generates one. A Secret
        that exists but holds something other than an Ed25519 PEM key -- or
        nothing, or no `root.key` -- stops the deploy instead of being
        replaced. Replacing it is the one thing that cannot be undone: the
        cluster's pinned anchors name the old root, and nothing in the cluster
        can re-derive it.

        That includes a Secret whose PEM value is **blank**. Section 8.7's rule
        is that only an explicit not-found may mean generate, and
        `_readExistingSecret` is what establishes not-found; anything it hands
        back is a Secret that exists. A present-but-empty one is a Secret
        something wrote and left damaged -- an interrupted apply, a hand edit, a
        restore from a bad backup -- and silently rotating the root underneath
        it is exactly the irreversible act the rule exists to prevent.

        Raises:
            ValueError: when the Secret exists and its `root.key` is missing,
                blank, or not an Ed25519 PEM private key. The message names the
                Secret and the key, like the fixed token's does.
        """
        from lumecode.actgraph.cluster import fake_authority_bootstrap

        if existing is None:
            return fake_authority_bootstrap.generateFakeAuthorityKeys()
        rootPem = existing.get(FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE, b"")
        if not rootPem.strip():
            raise ValueError(
                f"Secret {FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME!r} exists in "
                f"this cluster but its {FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE!r} "
                f"value is not present. Refusing to generate a new root: the "
                f"Secret exists, so something wrote it, and every certificate "
                f"this cluster trusts chains to the root key it was meant to "
                f"hold. Delete the Secret only if the cluster is being rebuilt."
            )
        try:
            return fake_authority_bootstrap.FakeAuthorityKeys(
                root=fake_authority_bootstrap.loadPrivateKeyPem(rootPem),
            )
        except (ValueError, TypeError) as exc:
            raise ValueError(
                f"Secret {FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME!r} exists in "
                f"this cluster but does not hold an Ed25519 PEM private key "
                f"({FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE!r}). Refusing to "
                f"replace it: every certificate this cluster trusts chains to "
                f"the root key it holds, and a new root would invalidate all of "
                f"them. Delete the Secret only if the cluster is being rebuilt."
            ) from exc

    def _resolveFixedCapabilityToken(
        self, *, request: DeployRequest, namespace: str, rebuilding: bool
    ) -> str:
        """The cluster's one job capability token, reused or generated.

        In `fake` mode this bearer *is* job admission (design §8.7): the
        Security Controller mounts it and compares every submitted token
        against it in constant time, and `lumectl` submits the copy the deploy
        stored on this machine. So it is read back before anything is
        generated -- a new token on every deploy would silently invalidate
        every copy a developer already holds -- and only three things produce a
        fresh one: a cluster that has no Secret, a `--clean` rebuild, and a
        Secret this deploy is told to replace.

        `--clean` regenerates because it is defined as "this is a new cluster":
        the namespace, the Security Controller's database rows and every
        admitted job go with it, so keeping the old bearer would only carry a
        credential across a boundary everything else was reset at.

        Raises:
            ValueError: when the Secret exists but its one key is blank or
                missing. That is not "generate a new one": something wrote the
                Secret and left it empty, and replacing it would revoke every
                copy of the token this cluster's submitters hold. Refusing says
                which Secret and which key, so an operator can look.
        """
        from lumecode.actgraph.cluster import fake_authority_bootstrap

        existing = (
            None
            if rebuilding
            else self._readExistingSecret(
                request=request,
                name=SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME,
                namespace=namespace,
            )
        )
        if existing is None:
            print(
                "==> Fake identity authority: generated a new fixed capability "
                "token"
            )
            return fake_authority_bootstrap.generateFixedCapabilityToken()
        raw = existing.get(SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY, b"")
        if not raw.strip():
            raise ValueError(
                f"Secret {SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_NAME!r} exists "
                f"in this cluster but its {SECURITY_CONTROLLER_FAKE_TOKEN_SECRET_KEY!r} "
                f"key is empty. Refusing to replace it: this token is the "
                f"cluster's whole job admission credential in 'fake' mode, and "
                f"a new one stops every submitter that holds the old one. "
                f"Delete the Secret only if the cluster is being rebuilt."
            )
        print(
            "==> Fake identity authority: reusing the cluster's fixed "
            "capability token"
        )
        return raw.decode("ascii").strip()

    def _readExistingSecret(
        self, *, request: DeployRequest, name: str, namespace: str
    ) -> dict[str, bytes] | None:
        """The decoded contents of a Secret, or `None` when it is *not there*.

        Read-only, and deliberately not best effort. `None` means one thing:
        `kubectl get --ignore-not-found` succeeded and printed nothing, which
        is what a fresh cluster -- or a namespace that does not exist yet, or
        one about to be `--clean`ed -- looks like. The caller's response to
        `None` is to generate, and generating is the one irreversible act on
        this path: a new root key makes every certificate the cluster's pinned
        anchors vouch for unverifiable, and a new cluster secret makes every
        wrapped private key in the Security database unopenable. So a read that
        merely *failed* -- an unreachable API server, a denied RBAC rule, an
        interrupted command, a body that is not the JSON a Secret serializes to
        -- must not be answered with the same `None`, because "I could not
        look" is not "there is nothing there". Every one of those stops the
        deploy with the Secret named, before any mutating command runs. So does
        a body that parses but carries no data, `{}` included: **exactly one
        answer means generate**, and it is the empty output of a successful
        `--ignore-not-found`.

        Values are returned as the bytes the workload mounting the Secret
        reads, not as text: the cluster secret is 32 random bytes and decoding
        it as UTF-8 would raise on most of them. Callers that want the base64
        form -- which is how the cluster secret travels on a `DeployRequest` --
        re-encode it.

        Raises:
            ValueError: for every answer that is not the explicit not-found --
                a read that keeps failing, a body that is not JSON, a Secret
                carrying no data, a value that is not base64 -- with the Secret
                named.
        """
        if self._secretReadMemo is not None and name in self._secretReadMemo:
            return self._secretReadMemo[name]
        found = self._readExistingSecretWithAnnotations(request=request, name=name, namespace=namespace)
        return None if found is None else found[0]

    def _readExistingSecretWithAnnotations(
        self, *, request: DeployRequest, name: str, namespace: str
    ) -> tuple[dict[str, bytes], dict[str, str]] | None:
        """`_readExistingSecret`'s one bounded read, answering the Secret's
        annotations beside its decoded data (`{}` when it has none), for a
        caller that keeps an annotation the apply would otherwise drop. The
        same refusals; no memo."""
        found = self._readExistingSecretParts(request=request, name=name, namespace=namespace)
        return None if found is None else (found.data, found.annotations)

    def _readExistingSecretParts(
        self, *, request: DeployRequest, name: str, namespace: str, allow_no_data: bool = False
    ) -> _ExistingSecret | None:
        """`_readExistingSecret`'s one bounded read, answering the decoded data,
        the annotations and whether the Secret is `immutable`; `None` only for
        the explicit not-found. The same refusals; no memo. `allow_no_data`
        answers a Secret that holds no data with empty data instead of the
        shared refusal, for a caller with a refusal of its own."""
        raw = ""

        def _read() -> None:
            nonlocal raw
            raw = self._captureKubectl(
                request=request,
                args=[
                    "get",
                    "secret",
                    name,
                    "-o",
                    "json",
                    "--ignore-not-found",
                ],
                namespace=namespace,
            )

        try:
            # The same retry the readiness wait uses, for the same reason. The
            # first deploy after a cluster is created can meet an API server
            # that is up enough to answer `/readyz` and not yet up enough to
            # serve this read, and a single connection-refused here is fatal by
            # design -- so it has to be a *persistent* failure, not the first
            # one. Read-only, so retrying it is free.
            self._retry(
                max_attempts=10,
                sleep_seconds=2,
                fn=_read,
                description=f"kubectl get secret {name} -n {namespace}",
            )
        except (subprocess.SubprocessError, OSError, RuntimeError) as exc:
            raise ValueError(
                f"could not read Secret {name!r} in namespace {namespace!r} to "
                f"find out whether this cluster already has one: {_failedCommandDetail(exc)}. "
                f"Refusing to continue: proceeding would generate fresh "
                f"material for a cluster that may already hold its own, and a "
                f"replaced root key or cluster secret invalidates every "
                f"certificate and every stored wrapped key on it. Fix the "
                f"cluster access and re-run."
            ) from exc
        if not raw or not raw.strip():
            # The explicit not-found: exit 0 with no output is precisely what
            # `--ignore-not-found` prints for a Secret that is not there.
            return None
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"kubectl get secret {name} printed something that is not "
                f"JSON. Refusing to read that as 'the Secret is not there': "
                f"what this deploy would generate instead cannot be undone."
            ) from exc
        data = parsed.get("data") if isinstance(parsed, dict) else None
        if allow_no_data and isinstance(parsed, dict) and parsed.get("kind") == "Secret" and not data:
            data = {}
        elif not isinstance(data, dict) or not data:
            # One condition, because on the wire they are one case: `kubectl
            # get secret -o json` **omits** `data` entirely for a Secret that
            # holds nothing, so an empty Secret arrives here as a missing key
            # rather than as an empty object. An earlier version of this method
            # had a separate `if not data: return None` below, which was
            # therefore unreachable and described a behaviour -- "empty means
            # generate" -- that never happened.
            #
            # Stopping is the right answer either way, and it includes a bare
            # `{}` body: that is a successful read that returned something,
            # which is not the same as `--ignore-not-found` printing nothing.
            # A Secret that exists and holds nothing is not a fresh cluster:
            # something created it, and generating a new root key over it is
            # the one act on this path that cannot be undone. Exit 0 with no
            # output is the only answer that means "there is nothing here", and
            # it is handled above.
            raise ValueError(
                f"Secret {name!r} in namespace {namespace!r} exists but carries "
                f"no data. Refusing to continue rather than treating it as "
                f"absent and generating over it: a regenerated root key or "
                f"cluster secret cannot be undone. Delete the Secret if this "
                f"cluster really is starting fresh."
            )
        decoded: dict[str, bytes] = {}
        for key, value in data.items():
            try:
                decoded[str(key)] = base64.b64decode(str(value), validate=True)
            except (ValueError, binascii.Error) as exc:
                raise ValueError(
                    f"Secret {name!r} holds a {str(key)!r} value that is not "
                    f"base64, so this deploy cannot tell what the cluster has. "
                    f"Refusing to replace it."
                ) from exc
        # `decoded`, not `decoded or None`. `None` is the one answer that means
        # "generate", and it is established in exactly one place above: the
        # empty output of a successful `--ignore-not-found`. A Secret whose
        # every value decodes to zero bytes is a Secret that exists, and the
        # `data` guard above has already refused a body with no data at all, so
        # the `or None` could only ever have converted a present-but-empty
        # Secret into a second, silent "generate" answer.
        annotations = (parsed.get("metadata") or {}).get("annotations") or {}
        return _ExistingSecret(
            data=decoded,
            annotations={str(key): str(value) for key, value in annotations.items()},
            immutable=parsed.get("immutable") is True,
        )

    def _applyFakeAuthoritySecret(
        self, *, request: DeployRequest, manifest: str
    ) -> None:
        """Apply one `fake`-mode Secret, through stdin like every other secret.

        Applied on every `fake`-mode deploy, whether the material was read back
        or generated: `--clean` deletes the namespace these Secrets live in, so
        a reused key or token still has to be written back before the pods that
        mount them are rendered.
        """
        print("==> Applying fake identity authority secret...")
        self._applyManifestViaStdin(
            request=request,
            namespace=request.namespace,
            content=manifest,
        )

    def _validateSecurityControllerInputs(self, *, request: DeployRequest) -> None:
        """Refuse a Security Controller deploy that is missing its inputs.

        Runs before the first kubectl call, deliberately. Every value checked
        here is fixed when the cluster is created and none of it can be
        supplied later: a cluster deployed without a default workload identity
        admits no job whose operators are unannotated, and one deployed without
        trust material starts a Security Controller that answers health and
        then refuses every exchange. Both look, from outside, like a cluster
        that came up. Failing here instead leaves nothing half-applied.

        Every cluster reaches these checks. `deploy` resolves the
        `service_identity_authority` knob into `sim_api_base_url` before
        calling here, and materialization renders a Security Controller in both
        modes, so there is no longer a "no identity backend" cluster that could
        opt out of them.

        What this refuses: a control namespace too long for identity namespace
        names; in `fake` mode, a missing or malformed `organization_id`; a
        missing or malformed default workload identity; trust material that
        holds no Ed25519 SIM anchor; and an `oci_registry_lore_host` that the
        Security Controller binary would refuse at startup. Materialization
        checks the last again with the same function, but it runs after the
        namespaces are applied -- and, on a `--clean` deploy, deleted -- so it
        is checked here first.
        """
        # Before the principal, because it is the cheapest and the most total:
        # a control namespace one character too long makes *every* identity
        # namespace name past the 63-character DNS label limit, so no job on the
        # cluster can ever be admitted to run. The Security Controller's own
        # name function raises the same way, but it only gets to do so once a
        # job is submitted, on a cluster that deployed clean.
        controlNamespace = str(request.namespace).strip()
        if len(controlNamespace) > MAX_CONTROL_NAMESPACE_LENGTH:
            raise ValueError(
                f"namespace {controlNamespace!r} is {len(controlNamespace)} "
                f"characters; a cluster running a Security Controller is limited "
                f"to {MAX_CONTROL_NAMESPACE_LENGTH}, because every identity "
                f"namespace is "
                f"<namespace>{IDENTITY_NAMESPACE_INFIX}<{IDENTITY_NAMESPACE_KEY_LENGTH} "
                f"characters> and a Kubernetes namespace is a "
                f"{MAX_NAMESPACE_NAME_LENGTH}-character DNS label."
            )

        if (
            normalizeServiceIdentityAuthority(
                service_identity_authority=request.service_identity_authority
            )
            == SERVICE_IDENTITY_AUTHORITY_FAKE
        ):
            # The fake authority registers exactly one cluster, under exactly
            # one organization, and refuses every request naming another. The
            # value is rendered onto its argv, where `--organization-id` parses
            # as a UUID and nothing else -- so a missing or malformed one is a
            # pod that exits in argparse, minutes after the deploy said it was
            # done.
            organizationId = str(request.organization_id).strip()
            if not organizationId:
                raise ValueError(
                    "organization_id is required when service_identity_authority "
                    f"is {SERVICE_IDENTITY_AUTHORITY_FAKE!r}: the fake identity "
                    "authority registers this cluster under it and refuses "
                    "requests naming another organization. lumectl has no flag "
                    "for it yet; deploy with --service-identity-authority=lumesof "
                    "--sim-api-base-url=<url> --cts-base-url=<url> and the "
                    "LUMESOF_* token environment until #6338, or supply "
                    "organization_id through the DeployRequest."
                )
            _parseFakeOrganizationId(organizationId)

        principal = str(request.cluster_default_workload_identity).strip()
        if not principal:
            raise ValueError(
                "cluster_default_workload_identity is required when a Security "
                "Controller is deployed, which is every cluster since the "
                "service-identity-authority knob: every operator that names no "
                "identity resolves to it."
            )
        try:
            parseServicePrincipal(principal)
        except InvalidServiceTokenError as exc:
            raise ValueError(
                f"cluster_default_workload_identity {principal!r} is not a "
                "service principal of the form "
                "service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev."
            ) from exc

        self._validateSecurityControllerTrust(trust=request.security_controller_trust)

        # The same function, and so the same `ValueError`, as the
        # materializer, which keeps its own call as a second line.
        validateOciRegistryLoreHost(str(request.oci_registry_lore_host))

    @staticmethod
    def _validateSecurityControllerTrust(*, trust: SecurityControllerTrust) -> None:
        """Check the shape of the trust material, not its contents.

        The trust material is the SIM issuer anchors only (SC design §8.6);
        the capability verification keys are discovered at runtime from the
        Capability Token Service, not provisioned. The full check is the
        Security Controller's, in `workload/trust.py`, at startup. Repeating it
        here would be a second copy of a security rule that could drift from
        the one actually enforced. What this rejects is the deployment mistake
        the process cannot report usefully: an empty file, or a PEM that holds
        no key. Those produce a pod that crash-loops on a parse error minutes
        after `deploy` reported success.
        """
        anchorsPem = trust.sim_anchors_pem
        if not anchorsPem.strip():
            raise ValueError(
                "security_controller_trust must carry sim_anchors_pem when a "
                "Security Controller is deployed, which is every cluster since "
                "the service-identity-authority knob."
            )
        # Imported here, not at module scope. Every `lumectl` command reaches
        # this module -- `cluster_command_library` imports `DeployOrchestrator`
        # unconditionally -- and `cryptography` is in the deploy path's lock but
        # not in the lock of the many targets that only wanted to parse a
        # command line. A module-level import would make an unrelated `lumectl
        # jobs list` fail to start on a missing wheel.
        from cryptography.hazmat.primitives.asymmetric.ed25519 import (
            Ed25519PublicKey,
        )
        from cryptography.hazmat.primitives.serialization import (
            load_pem_public_key,
        )

        anchorCount = 0
        for block in _splitPemPublicKeyBlocks(anchorsPem):
            try:
                key = load_pem_public_key(block.encode("ascii"))
            except (ValueError, UnicodeEncodeError) as exc:
                raise ValueError(
                    "security_controller_trust.sim_anchors_pem does not parse "
                    "as PEM public keys."
                ) from exc
            if not isinstance(key, Ed25519PublicKey):
                raise ValueError(
                    "security_controller_trust.sim_anchors_pem holds a "
                    f"{type(key).__name__}; every SIM issuer anchor is Ed25519."
                )
            anchorCount += 1
        if anchorCount == 0:
            raise ValueError(
                "security_controller_trust.sim_anchors_pem holds no PUBLIC KEY "
                "block."
            )

    @staticmethod
    def _validateSecurityControllerBootstrapInputs(*, request: DeployRequest) -> None:
        """Refuse a Security Controller deploy with no bootstrap credentials.

        Runs before the first kubectl call, deliberately. Materialization
        renders the Security Controller on every deploy -- both values of the
        `service_identity_authority` knob -- and the Deployment mounts the
        `security-controller-bootstrap` Secret; with no credentials that Secret
        is never applied, so the pod starts, fails to read `cluster-secret`,
        and never binds its health port. From outside that is a cluster that
        came up with one permanently unhealthy pod, and the deploy that
        produced it reported success. Raising here instead leaves nothing
        half-applied.

        Every cluster needs these credentials now. `deploy` resolves the knob
        into `sim_api_base_url` before calling here, so the empty-URL cluster
        that used to be exempt no longer exists.

        The wrapping key's source decides what "credentials" means (Security
        Controller design section 5.1). `bootstrap` (the default) needs the
        token and the cluster secret together and refuses a wrapping key.
        `dedicated` needs the token and a wrapping key of exactly 32 bytes and
        refuses a cluster secret: the bootstrap Secret then carries the token
        only. No message names a value.
        """
        source = request.security_controller_wrapping_key_source
        wrappingKey = request.security_controller_wrapping_key
        if source not in SECURITY_CONTROLLER_WRAPPING_KEY_SOURCES:
            raise ValueError(
                f"security_controller_wrapping_key_source must be "
                f"{SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED!r} or "
                f"{SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_BOOTSTRAP!r}; got {source!r}."
            )
        DeployOrchestrator._refuseFakeDedicated(request=request)
        token = request.security_controller_bootstrap_token
        clusterSecret = request.security_controller_cluster_secret
        if source == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED:
            if not token:
                raise ValueError(
                    "security_controller_bootstrap_token is required when a "
                    "Security Controller is deployed, which is every cluster."
                )
            if clusterSecret:
                raise ValueError(
                    "security_controller_cluster_secret must be absent when "
                    "security_controller_wrapping_key_source is 'dedicated': the "
                    "wrapping key lives in its own Secret and the bootstrap Secret "
                    "carries the token only."
                )
            DeployOrchestrator._validateWrappingKey(request=request)
            return
        if wrappingKey:
            raise ValueError(
                "security_controller_wrapping_key must be absent when "
                "security_controller_wrapping_key_source is 'bootstrap': that "
                "cluster's wrapping key is the bootstrap Secret's cluster secret."
            )
        if not token and not clusterSecret:
            raise ValueError(
                "security_controller_bootstrap_token and "
                "security_controller_cluster_secret are required when a "
                "Security Controller is deployed, which is every cluster since "
                "the service-identity-authority knob: the rendered Deployment "
                "mounts the bootstrap Secret and cannot start without it."
            )
        if not clusterSecret or not token:
            # The Security Controller cannot start with a token and no wrapping
            # secret, or a wrapping secret and no token: it would either enroll
            # with a key it cannot store or hold custody of nothing.
            raise ValueError(
                "security_controller_bootstrap_token and "
                "security_controller_cluster_secret must be set together."
            )
        try:
            clusterSecretBytes = base64.b64decode(clusterSecret, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise ValueError(
                "security_controller_cluster_secret must be base64."
            ) from exc
        if len(clusterSecretBytes) < SECURITY_CONTROLLER_CLUSTER_SECRET_MIN_BYTES:
            raise ValueError(
                "security_controller_cluster_secret must decode to at least "
                f"{SECURITY_CONTROLLER_CLUSTER_SECRET_MIN_BYTES} bytes."
            )

    @staticmethod
    def _validateWrappingKey(*, request: DeployRequest) -> None:
        """A `dedicated` request's wrapping key: present, base64, exactly 32
        bytes. No message names the value."""
        wrappingKey = request.security_controller_wrapping_key
        if not wrappingKey:
            raise ValueError(
                "security_controller_wrapping_key is required when "
                "security_controller_wrapping_key_source is 'dedicated': every request for a "
                "pinned cluster carries it (Security Controller design section 5.1)."
            )
        try:
            wrappingKeyBytes = base64.b64decode(wrappingKey, validate=True)
        except (ValueError, binascii.Error):
            raise ValueError("security_controller_wrapping_key must be base64.") from None
        if len(wrappingKeyBytes) != SECURITY_CONTROLLER_WRAPPING_KEY_BYTES:
            raise ValueError(
                f"security_controller_wrapping_key must decode to exactly "
                f"{SECURITY_CONTROLLER_WRAPPING_KEY_BYTES} bytes."
            )

    def _applySecurityControllerBootstrapSecret(
        self,
        *,
        request: DeployRequest,
        issued_at: datetime.datetime | str | None = None,
    ) -> None:
        """Apply the Security Controller's bootstrap Secret into the control namespace.

        This runs as a pre-step: after the namespace exists and before any
        generated manifest is applied, so the Security Controller's Deployment
        never starts without the token it enrolls with. The Secret is piped
        through stdin, so neither value appears in a process argument list, and
        neither travels through the materialize request, which renders to
        ConfigMaps on disk.

        `issued_at` is annotated on the Secret: a time as its ISO form, or a
        string -- an annotation the Secret already carries -- kept as read.

        In `dedicated` mode the wrapping-key Secret is created (or found
        byte-equal) first, by `_applySecurityControllerWrappingKeySecret`, so
        it too exists before any generated manifest; the bootstrap Secret then
        carries the token alone.
        """
        self._validateSecurityControllerBootstrapInputs(request=request)
        dedicated = request.security_controller_wrapping_key_source == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED
        if dedicated:
            self._applySecurityControllerWrappingKeySecret(request=request)
        token = request.security_controller_bootstrap_token
        clusterSecret = request.security_controller_cluster_secret

        print("==> Applying Security Controller bootstrap secret...")
        self._applyManifestViaStdin(
            request=request,
            namespace=request.namespace,
            content=self._buildSecretManifestJson(
                namespace=request.namespace,
                name=SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
                secretType="Opaque",
                data={SECURITY_CONTROLLER_BOOTSTRAP_TOKEN_KEY: token},
                preEncodedData=None if dedicated else {SECURITY_CONTROLLER_CLUSTER_SECRET_KEY: clusterSecret},
                annotations=(
                    None
                    if issued_at is None
                    else {
                        SECURITY_CONTROLLER_BOOTSTRAP_ISSUED_AT_ANNOTATION: (
                            issued_at if isinstance(issued_at, str) else issued_at.isoformat()
                        )
                    }
                ),
            ),
        )

    def _applySecurityControllerWrappingKeySecret(self, *, request: DeployRequest) -> None:
        """Create the immutable `security-controller-wrapping-key` Secret, once
        (Security Controller design section 5.1; hibernation design section 9.1).

        `dedicated` mode only, after the namespace exists and before the
        bootstrap Secret and any generated manifest, so the Security Controller
        never starts without it. One bounded read decides:

        - absent: created -- `kubectl create`, never an upsert -- through stdin
          (never in an argument list) with `immutable: true`, type `Opaque`, and
          the request's bytes under `wrapping-key`. A create that fails is
          followed by one more read: a Secret that appeared in between
          (`AlreadyExists`) is judged by the two rules below; still absent, the
          create's own failure is raised;
        - present, immutable and holding exactly those bytes: left untouched;
        - anything else -- different bytes, not immutable, no `wrapping-key`,
          no data at all: refused with `ValueError` naming the Secret. It is
          never replaced or deleted: every private key in the Security database
          is wrapped under the bytes it holds.

        A read that fails is refused as `_readExistingSecret` refuses one. No
        line printed or logged carries the key.
        """
        self._validateSecurityControllerBootstrapInputs(request=request)
        if request.security_controller_wrapping_key_source != SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED:
            raise ValueError("the wrapping-key Secret is applied only when the wrapping key source is 'dedicated'")
        name = SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME
        namespace = str(request.namespace).strip()
        wrappingKey = str(request.security_controller_wrapping_key)
        found = self._readWrappingKeySecret(request=request)
        if found is None:
            print("==> Creating the immutable Security Controller wrapping-key secret...")
            manifest = json.loads(
                self._buildSecretManifestJson(
                    namespace=namespace,
                    name=name,
                    secretType="Opaque",
                    data={},
                    preEncodedData={SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY: wrappingKey},
                )
            )
            manifest["immutable"] = True
            command = self._kubectlCommand(request=request)
            command.extend(["-n", namespace, "create", "-f", "-"])
            try:
                self._runCommandWithInput(command=command, input_text=json.dumps(manifest, separators=(",", ":")))
            except (subprocess.SubprocessError, OSError) as createError:
                raced = self._readWrappingKeySecret(request=request)
                if raced is None:
                    raise
                _log.info(
                    "wrapping-key secret cluster_id=%s appeared during the create (%s): judging it",
                    request.cluster_id,
                    type(createError).__name__,
                )
                self._checkExistingWrappingKeySecret(request=request, found=raced)
                return
            _log.info("wrapping-key secret cluster_id=%s created", request.cluster_id)
            return
        self._checkExistingWrappingKeySecret(request=request, found=found)

    def _readWrappingKeySecret(self, *, request: DeployRequest) -> _ExistingSecret | None:
        """The cluster's `security-controller-wrapping-key`, or None when it is
        not there. A Secret with no data is answered as one (judged, and
        refused, by `_checkExistingWrappingKeySecret`), not with the shared
        "delete it" refusal: this Secret is never deleted."""
        return self._readExistingSecretParts(
            request=request,
            name=SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
            namespace=str(request.namespace).strip(),
            allow_no_data=True,
        )

    def _checkExistingWrappingKeySecret(self, *, request: DeployRequest, found: _ExistingSecret) -> None:
        """Leave a present wrapping-key Secret alone when it is immutable and
        holds the request's exact bytes; refuse it otherwise, naming it and
        never replacing or deleting it (Security Controller design section 5.1)."""
        name = SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME
        namespace = str(request.namespace).strip()
        wanted = base64.b64decode(str(request.security_controller_wrapping_key), validate=True)
        refusal = (
            f"Secret {name!r} in namespace {namespace!r} already exists and %s. Refusing "
            f"to replace it: every private key in the Security database is wrapped under "
            f"the key it holds, and the Secret is never replaced or deleted by a deploy "
            f"(Security Controller design section 5.1)."
        )
        if not found.immutable:
            raise ValueError(refusal % "is not immutable")
        held = found.data.get(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY)
        if not held:
            raise ValueError(refusal % f"carries no {SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_KEY!r} value")
        if not hmac.compare_digest(held, wanted):
            raise ValueError(refusal % "holds a different wrapping key than this deploy's")
        print("==> Security Controller wrapping-key secret already holds this key; left untouched.")
        _log.info("wrapping-key secret cluster_id=%s present and equal: untouched", request.cluster_id)

    @staticmethod
    def _refuseCrossModeMove(*, request: DeployRequest, bootstrap_secret: Mapping[str, object] | None) -> None:
        """Refuse a `dedicated` deploy onto a cluster whose bootstrap Secret
        already holds a cluster secret: that cluster wraps its keys under it,
        and a cluster is never moved between sources (Security Controller
        design section 5.1). Swapping the source under a running Security
        Controller makes it fail closed, and the bootstrap Secret's next apply
        would drop the only copy of the old one."""
        if request.security_controller_wrapping_key_source != SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED:
            return
        if (bootstrap_secret or {}).get(SECURITY_CONTROLLER_CLUSTER_SECRET_KEY):
            raise ValueError(
                f"refusing a 'dedicated' deploy: Secret {SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME!r} "
                f"already holds a {SECURITY_CONTROLLER_CLUSTER_SECRET_KEY!r}, so this cluster's keys "
                f"are wrapped under it ('bootstrap'). A cluster is never moved between wrapping-key "
                f"sources (Security Controller design section 5.1); deploy it as 'bootstrap'."
            )

    @staticmethod
    def _refuseFakeDedicated(*, request: DeployRequest) -> None:
        """`dedicated` exists for Cluster Manager's pinned clusters; a `fake`-mode
        cluster keeps the bootstrap Secret's cluster secret (Security
        Controller design sections 5.1 and 8.7). Refused before the `fake`
        material is generated or read."""
        if (
            request.service_identity_authority == SERVICE_IDENTITY_AUTHORITY_FAKE
            and request.security_controller_wrapping_key_source == SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_DEDICATED
        ):
            raise ValueError(
                "security_controller_wrapping_key_source 'dedicated' is refused in 'fake' mode: a "
                "fake-mode cluster keeps its cluster secret in the bootstrap Secret "
                "(Security Controller design section 5.1)."
            )

    def _deleteRetiredExposureServices(self, *, request: DeployRequest) -> None:
        """Delete the Services an earlier deploy rendered and this one no longer
        does (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13): the OpNet
        Manager and substrate internal load balancers and the substrate's
        per-replica NodePorts. `kubectl apply` prunes nothing, so without this a
        cluster deployed before section 13 would keep them after a redeploy.
        Flow Server's, Config Query Server's and OpNet Manager's own Services
        keep their names and are changed to `ClusterIP` in place by the plan.
        `--ignore-not-found`: on a new cluster, or a second run, there is
        nothing to delete."""
        self._runKubectl(
            request=request,
            args=[
                "delete",
                "service",
                *RETIRED_EXPOSURE_SERVICE_NAMES,
                "--ignore-not-found=true",
                "--wait=false",
            ],
            namespace=request.namespace,
        )

    def _deleteRetiredGatewayDeployment(self, *, request: DeployRequest) -> None:
        """Delete the `cluster-api` Deployment an earlier deploy rendered; the
        gateway is now a StatefulSet of the same name
        (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 11.1). `kubectl apply`
        prunes nothing, so without this a cluster deployed before the change
        would run the Deployment's gateway beside the StatefulSet's, two
        processes on one return-consumer handle.

        `--cascade=foreground` with `--wait=true`: the Deployment stays in the
        API until its ReplicaSet and its pod are gone, and kubectl returns only
        then, so the old pod has exited before the plan applies the
        StatefulSet. A background cascade would delete the Deployment at once
        and leave the pod Terminating while `--wait` returned.
        `--ignore-not-found`: on a new cluster, or a second run, there is
        nothing to delete.

        `--timeout`: kubectl's delete waits forever without one, and a pod on a
        NotReady node never leaves the API. A delete that fails or times out
        fails the deploy here, before any plan applies, with an error naming
        the Deployment; the error carries kubectl's exit and stderr, never its
        argv, which holds the access token. Cluster Manager's runner bounds
        each kubectl call more tightly still and retries the step."""
        print(
            f"==> Removing the retired {RETIRED_GATEWAY_DEPLOYMENT_NAME} Deployment "
            "(waits for its pod to exit)..."
        )
        try:
            self._runKubectl(
                request=request,
                args=[
                    "delete",
                    "deployment",
                    RETIRED_GATEWAY_DEPLOYMENT_NAME,
                    "--ignore-not-found=true",
                    "--cascade=foreground",
                    "--wait=true",
                    f"--timeout={RETIRED_GATEWAY_DEPLOYMENT_DELETE_TIMEOUT_SECS}s",
                ],
                namespace=request.namespace,
            )
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                f"Deleting the retired Deployment {RETIRED_GATEWAY_DEPLOYMENT_NAME} in namespace "
                f"{request.namespace} failed or did not finish within "
                f"{RETIRED_GATEWAY_DEPLOYMENT_DELETE_TIMEOUT_SECS}s; on a timeout its pod has not "
                f"exited (a pod on a NotReady node, for example). No plan was applied; once the "
                f"pod is gone, re-run deploy. ({_failedCommandDetail(exc)})"
            ) from None

    def _applyOriginLoadBalancerAndDiscoverVipIfNeeded(
        self,
        *,
        request: DeployRequest,
    ) -> dict[str, str]:
        """The origin phase as `deploy` runs it: the Service applied, its
        address waited for, then read. Nothing on a private cluster or off GKE."""
        if not self._applyOriginLoadBalancerService(request=request):
            return {}
        service_names = self._originServiceNames(request=request)
        print(
            f"==> Waiting up to {LOAD_BALANCER_VIP_WAIT_TIMEOUT_SECS}s for "
            f"the origin LoadBalancer address..."
        )
        self._waitForPublicLoadBalancerVips(request=request, service_names=service_names)
        vips = self._readOriginLoadBalancerVip(request=request, after_wait=True)
        assert vips is not None  # `after_wait` raises on an absent VIP.
        return vips

    def _applyOriginLoadBalancerService(self, *, request: DeployRequest) -> bool:
        """The origin phase's apply half, without waiting; False when this
        deploy has no origin load balancer: a private cluster, or any cluster
        off GKE. It is the only Service a deploy applies before its plan."""
        if request.provider_id != "gke" or not self._originServiceNames(request=request):
            return False
        print("==> Applying the cluster API origin LoadBalancer Service...")
        # A public cluster's origin Service, applied before the plan so its
        # address is known when the deploy's targets are read
        # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 6.4: allocate the
        # address, then deploy).
        manifests = buildClusterApiOriginServiceManifests(
            provider=GkeProvider(), namespace=request.namespace
        )
        list_payload = json.dumps(
            {"apiVersion": "v1", "kind": "List", "items": manifests}
        )
        self._applyYaml(request=request, namespace=request.namespace, content=list_payload)
        return True

    @staticmethod
    def _originServiceNames(*, request: DeployRequest) -> tuple[str, ...]:
        """`cluster-api-origin` when the request's `cluster_api.reachability`
        is `public`, else nothing: only a public cluster has the origin's
        `LoadBalancer` Service (components `ClusterApiGatewayComponent`)."""
        if clusterApiReachabilityFromConfig(request.config) == CLUSTER_API_REACHABILITY_PUBLIC:
            return (CLUSTER_API_ORIGIN_SERVICE_NAME,)
        return ()

    def _readOriginLoadBalancerVip(
        self,
        *,
        request: DeployRequest,
        after_wait: bool,
    ) -> dict[str, str] | None:
        """The origin phase's read half: `{"cluster-api-origin": <address>}` on a
        public GKE cluster, `{}` on any other. After `deploy`'s wait an absent
        address raises; otherwise (`observePreparedCluster`) it answers None,
        the load balancer not yet provisioned. The address is recorded by
        Cluster Manager from here (design section 6.3); no cluster component
        dials it."""
        if request.provider_id != "gke":
            return {}
        publicVipByService: dict[str, str] = {}
        for service_name in self._originServiceNames(request=request):
            if after_wait:
                vip = self._readPublicLoadBalancerVip(request=request, service_name=service_name)
            else:
                vip = self._captureLoadBalancerVip(request=request, service_name=service_name)
                if not vip:
                    return None
            publicVipByService[service_name] = vip.strip()
            print(f"    {service_name} → {vip.strip()}")
        return publicVipByService

    def _captureLoadBalancerVip(self, *, request: DeployRequest, service_name: str) -> str:
        """One read of a LoadBalancer Service's VIP; "" while it has none."""
        return self._captureKubectl(
            request=request,
            args=[
                "get",
                f"service/{service_name}",
                "-o",
                "jsonpath={.status.loadBalancer.ingress[0].ip}",
            ],
            namespace=request.namespace,
        ).strip()

    def _waitForPublicLoadBalancerVips(
        self,
        *,
        request: DeployRequest,
        service_names: tuple[str, ...],
    ) -> None:
        wait_args = ["wait"]
        wait_args.extend(f"service/{name}" for name in service_names)
        wait_args.extend(
            [
                "--for=jsonpath={.status.loadBalancer.ingress[0].ip}",
                f"--timeout={LOAD_BALANCER_VIP_WAIT_TIMEOUT_SECS}s",
            ]
        )
        try:
            self._runKubectl(
                request=request,
                args=wait_args,
                namespace=request.namespace,
            )
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                f"Timed out waiting for public LoadBalancer VIPs on "
                f"{', '.join(service_names)} in namespace {request.namespace}. "
                f"The Services exist; re-run deploy to resume, or invoke "
                f"gke_provisioner teardown to clean up."
            ) from exc

    def _readPublicLoadBalancerVip(
        self,
        *,
        request: DeployRequest,
        service_name: str,
    ) -> str:
        vip = self._captureKubectl(
            request=request,
            args=[
                "get",
                f"service/{service_name}",
                "-o",
                "jsonpath={.status.loadBalancer.ingress[0].ip}",
            ],
            namespace=request.namespace,
        )
        if not vip:
            raise RuntimeError(
                f"Public LoadBalancer VIP for {service_name} was empty after wait succeeded."
            )
        return vip

    def _resolveRequireTls(self, *, request: DeployRequest) -> bool:
        if request.require_tls is not None:
            return bool(request.require_tls)
        return buildProvider(profile=request.provider_id).defaultRequireTls()

    def _buildSecretManifestJson(
        self,
        *,
        namespace: str,
        name: str,
        secretType: str,
        data: dict[str, str],
        preEncodedData: dict[str, str] | None = None,
        labels: dict[str, str] | None = None,
        annotations: dict[str, str] | None = None,
    ) -> str:
        """Build a Secret manifest.

        `data` holds raw values, which this encodes. `preEncodedData` holds
        values that are already base64 and go into the Secret's `data` verbatim;
        re-encoding them would hand the workload a base64 string where it
        expects the bytes it generated.
        """
        preEncoded = dict(preEncodedData or {})
        # A key in both dicts used to mean "the pre-encoded one silently wins".
        # Nothing wants that: the two arguments exist because the *values* are
        # encoded differently, so a key in both is a caller that does not know
        # which encoding its value has, and the Secret it produces is wrong in
        # a way only the reading workload can notice.
        collidingKeys = sorted(set(data) & set(preEncoded))
        if collidingKeys:
            raise ValueError(
                f"Secret {name!r} declares {collidingKeys} in both data and "
                "preEncodedData; a key belongs to exactly one of them."
            )
        encodedData = {
            key: base64.b64encode(value.encode("utf-8")).decode("ascii")
            for key, value in data.items()
        }
        encodedData.update(preEncoded)
        manifest: dict[str, object] = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": name,
                "namespace": namespace,
            },
            "type": secretType,
            "data": encodedData,
        }
        if labels:
            manifest["metadata"]["labels"] = dict(labels)
        if annotations:
            manifest["metadata"]["annotations"] = dict(annotations)
        return json.dumps(manifest, separators=(",", ":"))

    def _buildTlsMaterializeRequest(
        self,
        *,
        request: DeployRequest,
    ) -> MaterializeClusterManifestsRequest:
        return self._buildMaterializeRequest(
            request=request,
            output_dir="",
        )

    def _collectTlsServerRequirements(
        self,
        *,
        request: DeployRequest,
    ) -> tuple[TlsServerRequirement, ...]:
        materializeRequest = self._buildTlsMaterializeRequest(
            request=request,
        )
        builder = buildCluster(request=materializeRequest)
        orderedComponents = builder.resolveComponentOrder()
        resolvedContext = BuildContext(
            provider=builder.provider,
            cluster_id=materializeRequest.cluster_id,
            cluster_name=materializeRequest.cluster_name,
            namespace=materializeRequest.namespace,
            config=builder.config,
        )
        requirements: list[TlsServerRequirement] = []
        for component in orderedComponents:
            collectRequirements = getattr(component, "tlsServerRequirements", None)
            if collectRequirements is None:
                continue
            requirements.extend(collectRequirements(resolvedContext))
        return tuple(requirements)

    def _provisionClusterTlsSecrets(
        self,
        *,
        request: DeployRequest,
        public_vip_by_service: dict[str, str] | None = None,
    ) -> None:
        if not self._resolveRequireTls(request=request):
            return
        print("==> Issuing service TLS certificates...")
        requirements = self._collectTlsServerRequirements(
            request=request,
        )
        if not requirements:
            print("    No TLS server requirements declared by components.")
            return

        casAccessToken = self._resolveCasAccessToken(request=request)
        trustBundleSecretName = str(
            request.config.get("cluster.tls.trust_bundle_name", DEFAULT_TLS_TRUST_BUNDLE_SECRET_NAME)
        ).strip() or DEFAULT_TLS_TRUST_BUNDLE_SECRET_NAME
        issuedRequirements = self._issueTlsRequirementsInParallel(
            request=request,
            requirements=requirements,
            accessToken=casAccessToken,
            public_vip_by_service=dict(public_vip_by_service or {}),
        )
        if not issuedRequirements:
            raise RuntimeError("TLS certificate issuance completed without a root CA certificate.")
        rootCaPem = issuedRequirements[0].root_ca_pem
        issuingChainPem = issuedRequirements[0].issuing_chain_pem
        self._validateTlsChainConsistency(issuedRequirements=issuedRequirements)

        for issuedRequirement in issuedRequirements:
            requirement = issuedRequirement.requirement
            self._applyManifestViaStdin(
                request=request,
                namespace=request.namespace,
                content=self._buildSecretManifestJson(
                    namespace=request.namespace,
                    name=requirement.secret_name,
                    secretType="kubernetes.io/tls",
                    data={
                        "tls.crt": issuedRequirement.full_chain_pem,
                        "tls.key": issuedRequirement.key_pem,
                        "fullchain.crt": issuedRequirement.full_chain_pem,
                    },
                    labels={
                        "lumeflow.component": requirement.component_id,
                        "lumeflow.tls-requirement": requirement.requirement_id,
                    },
                ),
            )

        self._applyManifestViaStdin(
            request=request,
            namespace=request.namespace,
            content=self._buildSecretManifestJson(
                namespace=request.namespace,
                name=trustBundleSecretName,
                secretType="Opaque",
                data={
                    "ca.crt": rootCaPem if rootCaPem.endswith("\n") else f"{rootCaPem}\n",
                    "chain.crt": issuingChainPem if issuingChainPem.endswith("\n") else f"{issuingChainPem}\n",
                },
                labels={"lumeflow.tls-bundle": "true"},
            ),
        )

    def _issueTlsRequirementsInParallel(
        self,
        *,
        request: DeployRequest,
        requirements: tuple[TlsServerRequirement, ...],
        accessToken: str,
        public_vip_by_service: dict[str, str] | None = None,
    ) -> list[_TlsIssueResult]:
        publicVipByService = dict(public_vip_by_service or {})
        maxWorkers = min(4, len(requirements))
        futureToRequirement: dict[Future[_TlsIssueResult], tuple[int, TlsServerRequirement]] = {}
        issuedByIndex: dict[int, _TlsIssueResult] = {}

        with ThreadPoolExecutor(max_workers=maxWorkers) as executor:
            for requirementIndex, requirement in enumerate(requirements):
                future = executor.submit(
                    self._issueTlsRequirement,
                    request=request,
                    requirement=requirement,
                    accessToken=accessToken,
                    public_vip_by_service=publicVipByService,
                )
                futureToRequirement[future] = (requirementIndex, requirement)

            for future, (requirementIndex, requirement) in futureToRequirement.items():
                try:
                    issuedByIndex[requirementIndex] = future.result()
                except Exception as exc:
                    # Only the orchestrator's own `_TlsIssuanceError` text, cut,
                    # is appended: any other cause, such as an `openssl`
                    # `CalledProcessError` whose text is its argv, is named by
                    # its type alone (`_tlsIssuanceCause`).
                    raise RuntimeError(
                        "TLS issuance failed for "
                        f"{requirement.component_id}/{requirement.requirement_id}: {_tlsIssuanceCause(exc)}"
                    ) from exc

        return [issuedByIndex[index] for index in sorted(issuedByIndex)]

    def _issueTlsRequirement(
        self,
        *,
        request: DeployRequest,
        requirement: TlsServerRequirement,
        accessToken: str,
        public_vip_by_service: dict[str, str] | None = None,
    ) -> _TlsIssueResult:
        keyPem, csrPem = self._generateTlsKeyAndCsr(
            request=request,
            requirement=requirement,
            public_vip_by_service=public_vip_by_service,
        )
        certResponse = self._issueCertificateFromCaPool(
            request=request,
            requirement=requirement,
            pemCsr=csrPem,
            accessToken=accessToken,
        )
        pemCertificate = str(certResponse.get("pemCertificate", "")).strip()
        pemCertificateChain = [
            str(entry).strip()
            for entry in certResponse.get("pemCertificateChain", [])
            if str(entry).strip()
        ]
        if not pemCertificate:
            raise _TlsIssuanceError(
                f"CA Service returned an empty certificate for {requirement.component_id}/{requirement.requirement_id}."
            )
        if not pemCertificateChain:
            raise _TlsIssuanceError(
                f"CA Service returned an empty certificate chain for {requirement.component_id}/{requirement.requirement_id}."
            )

        return _TlsIssueResult(
            requirement=requirement,
            key_pem=keyPem,
            full_chain_pem="\n".join([pemCertificate, *pemCertificateChain]).strip() + "\n",
            root_ca_pem=pemCertificateChain[-1],
            issuing_chain_pem="\n".join(pemCertificateChain),
        )

    def _validateTlsChainConsistency(
        self,
        *,
        issuedRequirements: list[_TlsIssueResult],
    ) -> None:
        if not issuedRequirements:
            return
        expectedRootCaPem = issuedRequirements[0].root_ca_pem
        expectedIssuingChainPem = issuedRequirements[0].issuing_chain_pem
        for issuedRequirement in issuedRequirements[1:]:
            requirement = issuedRequirement.requirement
            if issuedRequirement.root_ca_pem != expectedRootCaPem:
                raise RuntimeError(
                    "TLS issuance returned inconsistent root CA certificates for "
                    f"{requirement.component_id}/{requirement.requirement_id}."
                )
            if issuedRequirement.issuing_chain_pem != expectedIssuingChainPem:
                raise RuntimeError(
                    "TLS issuance returned inconsistent issuing CA chains for "
                    f"{requirement.component_id}/{requirement.requirement_id}."
                )

    def _requireTmpfsRoot(self) -> Path:
        if not DEFAULT_TLS_TMPFS_ROOT.exists():
            raise RuntimeError(f"Required tmpfs path does not exist: {DEFAULT_TLS_TMPFS_ROOT}")
        return DEFAULT_TLS_TMPFS_ROOT

    def _buildSans(
        self,
        *,
        request: DeployRequest,
        requirement: TlsServerRequirement,
        public_vip_by_service: dict[str, str] | None = None,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        publicVipByService = dict(public_vip_by_service or {})

        def _appendHost(*, host: str, dns_sans: list[str], ip_sans: list[str]) -> None:
            cleanedHost = host.strip()
            if not cleanedHost:
                return
            try:
                ipaddress.ip_address(cleanedHost)
                ip_sans.append(cleanedHost)
            except ValueError:
                dns_sans.append(cleanedHost)

        namespace = request.namespace.strip()
        dnsSans: list[str] = []
        ipSans: list[str] = []
        externalHosts = request.external_hosts or ((request.public_host.strip(),) if request.public_host.strip() else ())
        for serviceName in requirement.service_names:
            cleanedServiceName = serviceName.strip()
            if not cleanedServiceName:
                continue
            dnsSans.extend(
                [
                    cleanedServiceName,
                    f"{cleanedServiceName}.{namespace}",
                    f"{cleanedServiceName}.{namespace}.svc",
                    f"{cleanedServiceName}.{namespace}.svc.cluster.local",
                ]
            )
        # `request.external_hosts` is cluster-global. Subtract any load-balancer
        # address belonging to another service so a leaf only ever names the
        # endpoints its own service is dialed at. The one such address today is
        # the origin's, whose certificate the Security Controller obtains, not
        # this issuer. Node addresses and `public_host` are in no VIP map, so
        # they always survive.
        ownServiceNames = {
            serviceName.strip()
            for serviceName in requirement.service_names
            if serviceName.strip()
        }
        ownPublicVips = {
            publicVipByService[serviceName]
            for serviceName in ownServiceNames
            if serviceName in publicVipByService
        }
        foreignPublicVips = set(publicVipByService.values()) - ownPublicVips

        if requirement.include_external_hosts:
            for externalHost in externalHosts:
                if externalHost.strip() in foreignPublicVips:
                    continue
                _appendHost(host=externalHost, dns_sans=dnsSans, ip_sans=ipSans)
        if requirement.include_internal_hosts:
            for internalHost in request.internal_hosts:
                _appendHost(host=internalHost, dns_sans=dnsSans, ip_sans=ipSans)
        return tuple(dict.fromkeys(dnsSans)), tuple(dict.fromkeys(ipSans))

    def _generateTlsKeyAndCsr(
        self,
        *,
        request: DeployRequest,
        requirement: TlsServerRequirement,
        public_vip_by_service: dict[str, str] | None = None,
    ) -> tuple[str, str]:
        dnsSans, ipSans = self._buildSans(
            request=request,
            requirement=requirement,
            public_vip_by_service=public_vip_by_service,
        )
        commonName = dnsSans[0] if dnsSans else (ipSans[0] if ipSans else request.public_host.strip())
        if not commonName:
            raise _TlsIssuanceError(
                f"Unable to determine certificate common name for {requirement.component_id}/{requirement.requirement_id}."
            )
        tmpfsRoot = self._requireTmpfsRoot()
        with tempfile.TemporaryDirectory(prefix="lumeflow-tls-", dir=str(tmpfsRoot)) as tempDir:
            tempPath = Path(tempDir)
            configPath = tempPath / "csr.conf"
            keyPath = tempPath / "tls.key"
            csrPath = tempPath / "tls.csr"
            dnsSansConfig = "\n".join(
                f"DNS.{index + 1} = {dnsName}"
                for index, dnsName in enumerate(dnsSans)
            )
            ipSansConfig = "\n".join(
                f"IP.{index + 1} = {ipAddress}"
                for index, ipAddress in enumerate(ipSans)
            )
            sansConfig = "\n".join(
                entry for entry in (dnsSansConfig, ipSansConfig) if entry
            )
            configPath.write_text(
                (
                    "[req]\n"
                    "distinguished_name = dn\n"
                    "req_extensions = req_ext\n"
                    "prompt = no\n"
                    "\n"
                    "[dn]\n"
                    f"O = Lumesof\n"
                    f"CN = {commonName}\n"
                    "\n"
                    "[req_ext]\n"
                    "subjectAltName = @alt_names\n"
                    "extendedKeyUsage = serverAuth\n"
                    "\n"
                    "[alt_names]\n"
                    f"{sansConfig}\n"
                ),
                encoding="utf-8",
            )
            self._runCommand(
                command=[
                    "openssl",
                    "ecparam",
                    "-name",
                    "prime256v1",
                    "-genkey",
                    "-noout",
                    "-out",
                    str(keyPath),
                ]
            )
            self._runCommand(
                command=[
                    "openssl",
                    "req",
                    "-new",
                    "-sha256",
                    "-key",
                    str(keyPath),
                    "-out",
                    str(csrPath),
                    "-config",
                    str(configPath),
                ]
            )
            keyPem = keyPath.read_text(encoding="utf-8")
            csrPem = csrPath.read_text(encoding="utf-8")
        return keyPem, csrPem

    def _issueCertificateFromCaPool(
        self,
        *,
        request: DeployRequest,
        requirement: TlsServerRequirement,
        pemCsr: str,
        accessToken: str,
    ) -> dict[str, object]:
        projectId = str(request.config.get("privateca.project_id", DEFAULT_CAS_PROJECT_ID)).strip()
        if not projectId:
            raise _TlsIssuanceError("Certificate issuance needs the deploy config privateca.project_id: the CA pool's GCP project")
        location = str(request.config.get("privateca.location", DEFAULT_CAS_LOCATION)).strip()
        poolId = str(request.config.get("privateca.pool_id", DEFAULT_CAS_POOL_ID)).strip()
        caId = str(request.config.get("privateca.ca_id", DEFAULT_CAS_CA_ID)).strip()
        lifetime = str(request.config.get("privateca.leaf_lifetime", DEFAULT_CAS_LEAF_LIFETIME)).strip()
        parent = f"projects/{projectId}/locations/{location}/caPools/{poolId}"
        query = urllib_parse.urlencode(
            {
                "requestId": str(uuid.uuid4()),
                "issuingCertificateAuthorityId": caId,
            }
        )
        requestUrl = f"https://privateca.googleapis.com/v1/{parent}/certificates?{query}"
        body = json.dumps(
            {
                "lifetime": lifetime,
                "pemCsr": pemCsr,
                "labels": {
                    "component": requirement.component_id,
                    "requirement": requirement.requirement_id,
                    **requirement.labels,
                },
            }
        ).encode("utf-8")
        httpRequest = urllib_request.Request(
            requestUrl,
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {accessToken}",
                "Content-Type": "application/json",
            },
        )
        requirementName = f"{requirement.component_id}/{requirement.requirement_id}"
        try:
            with self._urlopen(httpRequest, timeout=CAS_REQUEST_TIMEOUT_SECS) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib_error.HTTPError as exc:
            try:
                errorBody = exc.read().decode("utf-8", errors="replace")
            except OSError as readError:
                # The body read shares the socket's timeout: a stalled error
                # body still names the status.
                errorBody = f"(error body unread: {readError!r})"
            raise _TlsIssuanceError(
                f"Certificate issuance failed for {requirementName}: "
                f"{exc.code} {errorBody}"
            ) from exc
        except (TimeoutError, socket.timeout) as exc:
            raise _TlsIssuanceError(
                f"Certificate issuance for {requirementName} timed out after {CAS_REQUEST_TIMEOUT_SECS} s"
            ) from exc
        except urllib_error.URLError as exc:
            # A connect that times out arrives wrapped, its `reason` the timeout.
            if isinstance(exc.reason, (TimeoutError, socket.timeout)) or "timed out" in str(exc.reason):
                raise _TlsIssuanceError(
                    f"Certificate issuance for {requirementName} timed out after {CAS_REQUEST_TIMEOUT_SECS} s"
                ) from exc
            raise _TlsIssuanceError(f"Certificate issuance for {requirementName} failed: {exc.reason}") from exc

    def _buildMaterializeRequest(
        self,
        *,
        request: DeployRequest,
        output_dir: str,
        bootstrap_hash: str | None = None,
        kube_api_endpoints: tuple[KubeApiEndpoint, ...] = (),
    ) -> MaterializeClusterManifestsRequest:
        """`bootstrap_hash`, when given, is rendered in place of the hash of the
        request's own token: a Cluster Manager render, whose request carries no
        token, reads the hash back from the cluster (`readAuthorityMaterial`).
        `kube_api_endpoints` is the cluster's `default/kubernetes` Endpoints
        (`readKubeApiEndpoints`), which only a render that applies needs."""
        return MaterializeClusterManifestsRequest(
            profile=request.provider_id,
            output_dir=output_dir,
            cluster_id=request.cluster_id or DEFAULT_CLUSTER_ID,
            cluster_name=request.cluster_name or DEFAULT_CLUSTER_NAME,
            namespace=request.namespace,
            image_tag=request.image_tag,
            public_host=request.public_host,
            external_hosts=request.external_hosts or ((request.public_host.strip(),) if request.public_host.strip() else ()),
            internal_hosts=request.internal_hosts,
            require_tls=self._resolveRequireTls(request=request),
            oci_registry_type=request.oci_registry_type,
            oci_registry_lore_host=request.oci_registry_lore_host,
            registry_base=self._resolveClusterOciRegistryBase(request=request),
            image_source=request.image_source,
            release_tag=request.release_tag,
            image_overrides=request.image_overrides,
            pin_images=request.pin_images,
            pinned_digests=self._pinnedDigests,
            executor_type=request.executor_type,
            log_level=request.log_level,
            substrate_disk_type=request.substrate_disk_type,
            substrate_disk_size=request.substrate_disk_size,
            substrate_fsync=request.substrate_fsync,
            substrate_max_delivery_attempts=request.substrate_max_delivery_attempts,
            # Read only by the kubeconfig profile: it is the only one whose
            # StorageClass ActGraph did not provision.
            stateful_storage_class=request.stateful_storage_class,
            ephemeral_substrate=request.ephemeral_substrate,
            topology_region=request.topology_region,
            topology_requested_zones=request.topology_requested_zones,
            topology_resolved_zones=request.topology_resolved_zones,
            # The hash, never the token and never the cluster secret: this
            # request renders to ConfigMaps on disk.
            security_controller_bootstrap_hash=(
                bootstrap_hash if bootstrap_hash is not None else securityControllerBootstrapHash(request)
            ),
            # The source, never the wrapping key: it renders the Security
            # Controller's `--wrapping-key-source` (design section 5.1).
            security_controller_wrapping_key_source=request.security_controller_wrapping_key_source,
            deploy_revision=request.deploy_revision,
            shape=request.shape,
            sim_api_base_url=request.sim_api_base_url,
            token_env=request.token_env,
            cts_base_url=request.cts_base_url,
            cluster_manager_api_base_url=request.cluster_manager_api_base_url,
            origin_environment_domain=request.origin_environment_domain,
            hibernation_runtime_flags=request.hibernation_runtime_flags,
            # From `config`, where Cluster Manager sets it from its cluster row,
            # as the executor options below travel.
            cluster_api_reachability=str(request.config.get(CLUSTER_API_REACHABILITY_CONFIG_KEY, "")),
            cluster_api_cors_origins=str(request.config.get(CLUSTER_API_CORS_ORIGINS_CONFIG_KEY, "")),
            cluster_api_kube_api_endpoints=tuple(kube_api_endpoints),
            service_identity_authority=request.service_identity_authority,
            organization_id=request.organization_id,
            cluster_default_workload_identity=request.cluster_default_workload_identity,
            # Public material, so unlike the bootstrap token it may travel into
            # a request that renders ConfigMaps to disk.
            security_controller_trust=request.security_controller_trust,
            # Kubernetes operator executor rendering options. They travel in
            # `config` the way the provider network and subnet names do, rather
            # than as top-level DeployRequest fields, because nothing between the
            # command line and materialization interprets them.
            executor_sidecar_image=str(request.config.get("executor_sidecar_image", "")),
            executor_runtime_class=str(request.config.get("executor_runtime_class", "")),
            executor_sidecar_cpu_request=str(
                request.config.get("executor_sidecar_cpu_request", "")
            ),
            executor_sidecar_memory_request=str(
                request.config.get("executor_sidecar_memory_request", "")
            ),
            executor_sidecar_cpu_limit=str(
                request.config.get("executor_sidecar_cpu_limit", "")
            ),
            executor_sidecar_memory_limit=str(
                request.config.get("executor_sidecar_memory_limit", "")
            ),
            executor_sidecar_vlog_level=str(
                request.config.get("executor_sidecar_vlog_level", "")
            ),
            executor_operator_pod_range_name=request.executor_operator_pod_range_name,
        )

    def prepareDeploymentPlan(
        self,
        *,
        request: DeployRequest,
        output_dir: str,
        prepared: PreparedTargets | None = None,
    ) -> DeploymentPlan:
        """Materialize the cluster's manifests into `output_dir` and load the plan.

        The materialize half of `_materializeAndApplyGeneratedManifests`, for a
        caller that applies the plan itself, wave by wave. The caller owns
        `output_dir` and the manifests the plan's steps name inside it.

        With `prepared` (Cluster Manager's waves), the hosts come from it, and a request carrying no authority material has it read back
        from the cluster (`readAuthorityMaterial`).
        """
        bootstrap_hash: str | None = None
        if prepared is not None:
            request = self.requestWithPreparedTargets(request=request, prepared=prepared)
            request, bootstrap_hash = self._withAuthorityMaterial(request=request)
        self._materializeGeneratedManifests(
            request=request,
            output_dir=output_dir,
            bootstrap_hash=bootstrap_hash,
        )
        return loadDeploymentPlan(plan_path=Path(output_dir) / "deployment_plan.json")

    def _materializeGeneratedManifests(
        self,
        *,
        request: DeployRequest,
        output_dir: str,
        bootstrap_hash: str | None = None,
    ) -> None:
        materialize_request = self._buildMaterializeRequest(
            request=request,
            output_dir=output_dir,
            bootstrap_hash=bootstrap_hash,
            # Read here, just before the render that is applied, so the
            # gateway's API-server egress names where the API server answers
            # now (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13).
            kube_api_endpoints=self.readKubeApiEndpoints(request=request),
        )
        print("==> Materializing cluster manifests with python builder...")
        self._materializeClusterFn(request=materialize_request)

    def _materializeAndApplyGeneratedManifests(
        self,
        *,
        request: DeployRequest,
    ) -> None:
        with tempfile.TemporaryDirectory() as generated_dir:
            self._materializeGeneratedManifests(
                request=request,
                output_dir=generated_dir,
            )

            print("==> Applying generated manifests with deployment plan executor...")
            self._applyDeploymentPlanFn(
                request=ApplyDeploymentPlanRequest(
                    manifest_root_dir=generated_dir,
                    context=request.kube_context,
                    namespace=request.namespace,
                    access_token=(
                        request.gcloud_access_token
                        if request.provider_id == "gke"
                        else ""
                    ),
                    max_parallelism=request.max_parallelism,
                    kubeconfig=request.kubeconfig_path,
                )
            )

    def _printPostDeploySummary(self, *, request: DeployRequest) -> None:
        # The cluster API is how a user reaches the deployed cluster's jobs;
        # Flow Server's and Config Query's targets are internal and not printed.
        print(
            "==> "
            + clusterApiConnectionGuidance(
                kube_context=request.kube_context, namespace=request.namespace
            ),
            end="",
        )
        print("")
        print("==> Pods:")
        self._runKubectl(request=request, args=["get", "pods"], namespace=request.namespace)
        print("")
        print("==> Bootstrap job status:")
        self._runKubectl(
            request=request,
            args=["get", "job", "flow-db-bootstrap-cluster"],
            namespace=request.namespace,
        )


_PEM_PUBLIC_KEY_BEGIN = "-----BEGIN PUBLIC KEY-----"
_PEM_PUBLIC_KEY_END = "-----END PUBLIC KEY-----"


def _splitPemPublicKeyBlocks(pem: str) -> list[str]:
    """Split a PEM bundle into its individual `PUBLIC KEY` blocks.

    `load_pem_public_key` reads the *first* block in a buffer and ignores the
    rest, so a bundle handed to it whole is checked one key deep. A rotation
    bundle -- which is the normal state, an old anchor beside a new one -- would
    then pass this validation with a second block that is garbage, and fail at
    the Security Controller's own load instead.
    """
    blocks: list[str] = []
    remainder = pem
    while True:
        begin = remainder.find(_PEM_PUBLIC_KEY_BEGIN)
        if begin < 0:
            return blocks
        end = remainder.find(_PEM_PUBLIC_KEY_END, begin)
        if end < 0:
            raise ValueError(
                "security_controller_trust.sim_anchors_pem has a PUBLIC KEY "
                "block with no END line."
            )
        end += len(_PEM_PUBLIC_KEY_END)
        blocks.append(remainder[begin:end])
        remainder = remainder[end:]


def securityControllerBootstrapHash(request: DeployRequest) -> str:
    """The rollout-forcing hash of the Security Controller bootstrap token.

    The Security Controller's Deployment carries this as an annotation so a
    replaced token restarts the workload that holds it. The hash is not a
    secret; the token it is derived from never leaves the stdin-piped Secret.
    Returns "" when no token was supplied, so a cluster without a Security
    Controller renders no annotation value at all.
    """
    token = request.security_controller_bootstrap_token
    if not token:
        return ""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def ociImagePathForPublishTarget(*, publish_target: str) -> str:
    """The image path `lumesof_oci_image_publish` produces for a Bazel label.

    `lumesof_oci_image_publish` names the pushed repository after the package
    path with slashes replaced by dashes, plus the image target name. Deriving
    the manifest's image path from the same label the deploy publishes is what
    keeps the two from drifting: a hard-coded path survives a package move
    silently, and the cluster then pulls a stale image whose migrations are
    frozen at whatever the old package last published.

    This is the macro's default name only. A target that sets
    `repository_name` (every ActGraph image, which keeps its
    `lumecode-lumeflow-*` repository across the package rename) pushes to the
    pinned name instead; its generated `<name>.repository_file` is the source
    of truth.
    """
    label = publish_target.strip()
    if not label.startswith("//") or ":" not in label:
        raise ValueError(f"publish target must be a fully qualified label: {publish_target!r}")
    package_path, _, target_name = label[len("//") :].partition(":")
    if not package_path or not target_name.endswith("_oci_publish"):
        raise ValueError(f"publish target must name an _oci_publish target: {publish_target!r}")
    image_target = f"{target_name[: -len('_oci_publish')]}_oci_image"
    return f"{package_path.replace('/', '-')}-{image_target}"
