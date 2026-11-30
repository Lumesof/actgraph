from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from lumecode.actgraph.cluster.resource_model import K8sResource

if TYPE_CHECKING:
    from lumecode.iam.common.token_env import TokenEnv
    from lumecode.actgraph.cluster.cluster_shape import ClusterShape
    from lumecode.actgraph.cluster.provider import Provider

# The cluster default for the OpNet delivery attempt cap. 0 means no cap. The
# substrate flag's own default stays 0.
DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS = 10


@dataclass(frozen=True)
class ComponentWaitRule:
    wait_type: str
    resource_kind: str
    resource_name: str
    timeout_seconds: int = 300
    resource_namespace: str = ""


@dataclass(frozen=True)
class ComponentDeployPolicy:
    wait_rules: tuple[ComponentWaitRule, ...] = ()
    stabilization_seconds: int = 0
    # The namespace this component's manifest is applied into, when it is not the
    # cluster's control namespace. It exists because the operator namespace's
    # resources cannot be applied with the control namespace's `-n`: kubectl
    # refuses an object whose metadata.namespace disagrees with an explicit
    # --namespace, so a component landing in another namespace has to say so.
    namespace: str = ""
    # Apply this component's manifest with server-side apply. For objects too
    # large for client-side apply's `last-applied-configuration` annotation
    # (the CloudNativePG CRDs exceed its 256 KiB limit).
    server_side_apply: bool = False


@dataclass(frozen=True)
class ExportEntry:
    key: str
    description: str
    owner_component: str
    value_type: str
    visibility: str
    deprecated: bool = False
    deprecation_message: str = ""
    value: object = None


@dataclass(frozen=True)
class ClusterRuntimeContext:
    provider_id: str
    require_tls: bool | None = None
    kube_context: str = ""
    namespace: str = ""
    public_host: str = ""
    external_hosts: tuple[str, ...] = ()
    internal_hosts: tuple[str, ...] = ()
    executor_type: str = "kubernetes"
    # Kubernetes operator executor. The cluster manifest builder design makes
    # this package authoritative for the provider-specific values it fills in --
    # the runtime class and the Pod range -- so the Pod range name has to
    # survive the trip from provisioning to rendering.
    executor_operator_pod_range_name: str = ""
    oci_registry_type: str = "none"
    cluster_id: str = ""
    cluster_name: str = ""
    topology_region: str = ""
    topology_requested_zones: tuple[str, ...] = ()
    topology_resolved_zones: tuple[str, ...] = ()
    # The kubeconfig preflight sets these two; the manifest renderer reads them.
    stateful_storage_class: str = ""
    ephemeral_substrate: bool = False


@dataclass(frozen=True)
class ProvisionRequest:
    provider_id: str
    require_tls: bool | None = None
    cluster_name: str = ""
    namespace: str = ""
    kube_context: str = ""
    public_host: str = ""
    executor_type: str = "kubernetes"
    oci_registry_type: str = "none"
    image_tag: str = ""
    build: bool = False
    clean: bool = False
    # Where the images come from (RELEASE_DESIGN.md §6): "tag" or "release".
    image_source: str = "tag"
    # The release tag in release mode, "" in tag mode.
    release_tag: str = ""
    # `--image KEY=REF` overrides, as ((key, ref), ...) sorted by key.
    image_overrides: tuple[tuple[str, str], ...] = ()
    # Resolve release tags to digests before rendering (§5).
    pin_images: bool = True
    max_parallelism: int = 4
    topology_region: str = ""
    topology_requested_zones: tuple[str, ...] = ()
    topology_resolved_zones: tuple[str, ...] = ()
    gcloud_access_token: str = ""
    # `--insecure-registry` values for `minikube start`. `local` only.
    insecure_registries: tuple[str, ...] = ()
    config: dict[str, object] = field(default_factory=dict)
    # The cluster shape the create is built from (CLUSTER_SHAPES_DESIGN.md
    # section 4.4): `lumectl clusters create --shape`. None is the built-in
    # `test` shape, the default an absent `--shape` names.
    shape: ClusterShape | None = None


@dataclass(frozen=True)
class ProvisionResult:
    runtime_context: ClusterRuntimeContext
    created: bool = False
    message: str = ""


@dataclass(frozen=True)
class SecurityControllerTrust:
    """The one verification-key set the Security Controller pins (SC design §8.6).

    `sim_anchors_pem` holds the Service Identity Manager's issuer public keys,
    the anchors the Security Controller verifies Flow Server's bearer against
    (SC design §8.3). It is not a secret and not a token: it is
    published by the backend and provisioned by Cluster Manager, so it travels
    all the way into `MaterializeClusterManifestsRequest` and renders to a
    ConfigMap on disk -- unlike the bootstrap token and the cluster secret,
    which stop at `DeployRequest` and are piped through stdin.

    The Capability Token Service's verification keys are not part of it: the
    Security Controller discovers them at runtime from the `cts.api` frontend
    named by `cts_base_url` (CTS design §9).
    """

    sim_anchors_pem: str = ""

    def isEmpty(self) -> bool:
        return not self.sim_anchors_pem.strip()


@dataclass(frozen=True)
class DeployRequest:
    provider_id: str
    kube_context: str
    namespace: str
    public_host: str
    # A kubeconfig file the deployment plan executor passes to every kubectl
    # call as --kubeconfig. Empty means kubectl's own default. A caller that
    # deploys several clusters at once gives each its own file, since
    # concurrent writes to one kubeconfig fail on its lock.
    kubeconfig_path: str = ""
    external_hosts: tuple[str, ...] = ()
    internal_hosts: tuple[str, ...] = ()
    require_tls: bool | None = None
    executor_type: str = "kubernetes"
    executor_operator_pod_range_name: str = ""
    image_tag: str = ""
    cluster_id: str = ""
    cluster_name: str = ""
    oci_registry_type: str = "none"
    # The LORe registry host, rendered as the Security Controller's
    # `--lore-registry-host` (Security Controller design §8.3, §8.7).
    # Deploy-time input only; "" omits the flag.
    oci_registry_lore_host: str = ""
    build: bool = False
    clean: bool = False
    # Where the images come from (RELEASE_DESIGN.md §6): "tag" or "release".
    image_source: str = "tag"
    # The release tag in release mode, "" in tag mode.
    release_tag: str = ""
    # `--image KEY=REF` overrides, as ((key, ref), ...) sorted by key.
    image_overrides: tuple[tuple[str, str], ...] = ()
    # Resolve release tags to digests before rendering (§5).
    pin_images: bool = True
    max_parallelism: int = 4
    # Root log level for the runtime services, published through the
    # lumeflow-runtime-config ConfigMap as LUMESOF_LOG_LEVEL.
    log_level: str = "INFO"
    # OpNet substrate raft storage. "balanced"/"ssd" are provider-neutral
    # tiers; fsync off trades a bounded recovery window for per-hop latency.
    substrate_disk_type: str = "balanced"
    substrate_disk_size: str = "20Gi"
    substrate_fsync: bool = False
    # Maximum deliveries of one OpNet message before the queue drops it. 0 means no cap.
    substrate_max_delivery_attempts: int = DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS
    flow_db_wal_archive_uri: str = ""
    # What the kubeconfig preflight resolved about the cluster's storage. Blank
    # and False are what every provisioning provider renders with.
    stateful_storage_class: str = ""
    ephemeral_substrate: bool = False
    topology_region: str = ""
    topology_requested_zones: tuple[str, ...] = ()
    topology_resolved_zones: tuple[str, ...] = ()
    gcloud_access_token: str = ""
    # The access token the service TLS certificates are requested from Google
    # CA Service with. A secret, kept out of `repr`. Cluster Manager sets its
    # own service account's token here: the pool is Lumesof's, and the
    # customer credential in `gcloud_access_token` has no rights on it and is
    # used only against the customer's project and cluster. Empty, the
    # certificates are issued with `gcloud_access_token` (else the operator's
    # gcloud login) only when `cas_token_from_gcloud` opts into it; otherwise
    # the orchestrator refuses to issue.
    cas_access_token: str = field(default="", repr=False)
    # `lumectl`'s opt-in to issuing the service TLS certificates as the
    # deploy's gcloud identity when `cas_access_token` is empty: set by
    # `cluster_command_library.buildDeployRequest` and `buildRedeployRequest`,
    # never by Cluster Manager. A per-call choice of the caller, never recorded.
    cas_token_from_gcloud: bool = False
    # Security Controller bootstrap. Both are secrets. They are dedicated fields,
    # not entries in `config`, because `config` renders into ConfigMaps in the
    # materialized manifest tree on disk.
    security_controller_bootstrap_token: str = ""
    security_controller_cluster_secret: str = ""   # base64 of >= 32 random bytes
    # Where the Security Controller reads its wrapping key (Security Controller
    # design section 5.1): exactly "dedicated" or "bootstrap". "bootstrap" -- the
    # default, and every cluster before the flag, `lumectl` and `fake` mode --
    # keeps `security_controller_cluster_secret` in the bootstrap Secret.
    # "dedicated" puts `security_controller_wrapping_key` into the immutable
    # `security-controller-wrapping-key` Secret, which the deploy creates once
    # and never replaces; the cluster secret must then be absent.
    security_controller_wrapping_key_source: str = "bootstrap"
    # Base64 of the 32 wrapping-key bytes; required in "dedicated" mode and
    # refused in "bootstrap" mode. A secret: kept out of `repr`, never recorded
    # as a deploy input, never logged, and never part of the materialize request.
    security_controller_wrapping_key: str | None = field(default=None, repr=False)
    # Base URL of the Service Identity Manager API frontend. Not a secret, and a
    # dedicated field rather than a `config` entry because it is what the
    # Security Controller dials. Who fills it depends on the knob below: in
    # "fake" mode the framework resolves it to the fake authority's in-cluster
    # Service and a caller may leave it empty, and in "lumesof" mode the caller
    # must supply the managed frontend's URL.
    sim_api_base_url: str = ""
    # The Security Controller's token environment (unified design §4.5;
    # Security Controller design §8.6 "Token configuration"): SIM's and CTS's
    # issuers and the ordinary, identity and `services` audiences, rendered as
    # its container environment under their `LUMESOF_*` names. Same ownership
    # as `sim_api_base_url`: "fake" mode resolves it to `FAKE_TOKEN_ENV` and
    # refuses any other, and "lumesof" mode requires all five, as the deploying
    # Cluster Manager read them through `readTokenEnv`.
    token_env: TokenEnv | None = None
    # Base URL of the Capability Token Service API frontend (`cts.api`), from
    # which the Security Controller discovers the capability verification
    # keys. Not a secret, and a dedicated field for the same reason as
    # `sim_api_base_url`. In "lumesof" mode the caller must supply the
    # frontend's URL; in "fake" mode it must be empty: the cluster has no
    # Capability Token Service and admits with its fixed token.
    cts_base_url: str = ""
    # Base URL of Cluster Manager's `cluster-manager-api`, from which the
    # Security Controller pulls the cluster's origin certificate
    # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 7). Not a secret, and a
    # dedicated field for the same reason as `sim_api_base_url`. Rendered as
    # `--cluster-manager-api-base-url` only when non-empty.
    cluster_manager_api_base_url: str = ""
    # The environment domain the cluster's origin hostname is derived under
    # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 6.1), Cluster Manager's
    # own. Rendered as the Security Controller's `--origin-environment-domain`
    # only when non-empty; with it the controller pulls its origin certificate.
    origin_environment_domain: str = ""
    # Render the hibernation runtime flags (`hibernation.runtime_flags`): the
    # substrate's claim name and opnet-server's replica targets. Cluster
    # Manager sets it from its `--hibernation-runtime-flags` once `stable`'s
    # images carry the flags; `lumectl` and `fake` mode never do.
    hibernation_runtime_flags: bool = False
    # Which identity authority this cluster uses (Security Controller design
    # §8.7): "fake" -- the default -- materializes a fake identity authority in
    # the control namespace and points `sim_api_base_url` at it, and "lumesof"
    # uses the managed backends and requires `sim_api_base_url` to be supplied.
    # Fixed at cluster creation like the default workload identity.
    service_identity_authority: str = "fake"
    # UUID of the organization that owns this cluster. Required in "fake" mode,
    # where the fake authority registers the cluster under it and refuses a
    # request naming another; unused in "lumesof" mode, where Service Identity
    # Manager already holds the cluster-to-organization mapping.
    organization_id: str = ""
    # The workload identity an operator runs as when neither it nor its graph
    # names one (identity design §6.1). Fixed at cluster creation and required
    # whenever a Security Controller is deployed: every operator that names no
    # identity resolves to it, so a cluster without one could not admit a job
    # with a single unannotated operator.
    cluster_default_workload_identity: str = ""
    # Public verification material for the Security Controller (SC design §8.6).
    # Required whenever a Security Controller is deployed.
    security_controller_trust: SecurityControllerTrust = SecurityControllerTrust()
    # Explicit OCI registry base URL. When non-empty, overrides the env-resolved
    # registry (dev or prod based on `build`). Used to point smoke/integration
    # tests at the dev registry without triggering a Bazel image build.
    registry_base: str = ""
    # The value stamped on every mutable-tag pod template as
    # `lumesof.dev/deploy-revision` (see `components.DEPLOY_REVISION_ANNOTATION`).
    # `DeployOrchestrator.deploy` overwrites it with a fresh value once per run,
    # so a caller never needs to set it; it is a field only so that one value
    # reaches every materialization within that run.
    deploy_revision: str = ""
    config: dict[str, object] = field(default_factory=dict)
    # The cluster's shape (CLUSTER_SHAPES_DESIGN.md section 4.4), which every
    # deploy renders from: per-component resources, the OpNet quorum, the Flow
    # DB profile and the default operator resources. Required: the default is
    # None only because the fields above have defaults, and
    # `DeployOrchestrator.deploy` refuses a request without one before its
    # first command. `lumectl` passes the stored document of the cluster's
    # record and Cluster Manager the built-in `test` shape (#8467 stores
    # its own). Never recorded among the deploy inputs: the record holds its
    # hash, and the document is in the shapes table.
    shape: ClusterShape | None = None


@dataclass(frozen=True)
class KubeApiEndpoint:
    """One address and TCP port of the cluster's `default/kubernetes` Endpoints:
    where the Kubernetes API server really answers, which is the address and
    port a NetworkPolicy engine judges after it translates the `kubernetes`
    Service's ClusterIP (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13)."""

    ip: str
    port: int


@dataclass(frozen=True)
class MaterializeClusterManifestsRequest:
    profile: str
    output_dir: str
    require_tls: bool = False
    cluster_id: str = "11111111-1111-1111-1111-111111111111"
    cluster_name: str = "lumeflow-local-cluster"
    namespace: str = "actgraph"
    image_tag: str = "PLACEHOLDER_IMAGE_TAG"
    public_host: str = "localhost"
    external_hosts: tuple[str, ...] = ()
    internal_hosts: tuple[str, ...] = ()
    oci_registry_type: str = "none"
    # Rendered as `oci_registry.lore_host`; see `DeployRequest`.
    oci_registry_lore_host: str = ""
    registry_base: str = ""
    # Where the images come from (RELEASE_DESIGN.md §6): "tag" or "release".
    image_source: str = "tag"
    # The release tag in release mode, "" in tag mode.
    release_tag: str = ""
    # `--image KEY=REF` overrides, as ((key, ref), ...) sorted by key.
    image_overrides: tuple[tuple[str, str], ...] = ()
    # Resolve release tags to digests before rendering (§5).
    pin_images: bool = True
    # Digests the deploy resolved, as ((key, "sha256:..."), ...). The
    # materializer does no network I/O; a key with no digest renders its tag.
    pinned_digests: tuple[tuple[str, str], ...] = ()
    executor_type: str = "kubernetes"
    emit_merged_bundle: bool = True
    # Root log level for the runtime services, published through the
    # lumeflow-runtime-config ConfigMap as LUMESOF_LOG_LEVEL.
    log_level: str = "INFO"
    # OpNet substrate raft storage. "balanced"/"ssd" are provider-neutral
    # tiers; fsync off trades a bounded recovery window for per-hop latency.
    substrate_disk_type: str = "balanced"
    substrate_disk_size: str = "20Gi"
    substrate_fsync: bool = False
    # Maximum deliveries of one OpNet message before the queue drops it. 0 means no cap.
    substrate_max_delivery_attempts: int = DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS
    flow_db_wal_archive_uri: str = ""
    # Render policy the `kubeconfig` profile cannot know on its own. Neither
    # is a knob an operator sets by hand: ActGraph does not create a
    # bring-your-own cluster, so its usable StorageClass and whether that
    # class can back the substrate's raft volume are read by the preflight
    # and handed here. Blank/False is what every provisioning provider
    # renders with today, so `local` and `gke` ignore both.
    stateful_storage_class: str = ""
    ephemeral_substrate: bool = False
    topology_region: str = ""
    topology_requested_zones: tuple[str, ...] = ()
    topology_resolved_zones: tuple[str, ...] = ()
    # Kubernetes operator executor rendering options. The sidecar image is
    # digest-pinned and cluster-controlled; the operator resources come from
    # the shape; the four sidecar ones are optional and left unset so the
    # executor applies the design's documented defaults rather than having
    # them restated here. The Pod range is recorded so the provisioned name
    # survives the trip from provisioning into the rendered cluster
    # configuration.
    executor_sidecar_image: str = ""
    executor_runtime_class: str = ""
    executor_sidecar_cpu_request: str = ""
    executor_sidecar_memory_request: str = ""
    executor_sidecar_cpu_limit: str = ""
    executor_sidecar_memory_limit: str = ""
    # Optional sidecar verbosity opt-in. Empty or 0 renders no `-v` flag at
    # all, so a normal cluster's sidecar argv is unchanged.
    executor_sidecar_vlog_level: str = ""
    executor_operator_pod_range_name: str = ""
    # sha256 of the Security Controller bootstrap token, or "" when no token was
    # supplied. The hash is not a secret; it exists so the Security Controller's
    # Deployment can carry an annotation that changes when the token is replaced,
    # forcing a rollout. Neither the token nor the cluster secret is ever carried
    # here: this request renders to ConfigMaps on disk.
    security_controller_bootstrap_hash: str = ""
    # Rendered as `security_controller.wrapping_key_source`, and so as the
    # Security Controller's `--wrapping-key-source`; see `DeployRequest`. The
    # source only: the key itself never travels here.
    security_controller_wrapping_key_source: str = "bootstrap"
    # Base URL of the Service Identity Manager API frontend. In "fake" mode the
    # materializer fills it in with the in-cluster URL of the fake authority it
    # renders, so a caller either leaves it empty or supplies exactly that URL;
    # in "lumesof" mode it is required.
    sim_api_base_url: str = ""
    # The Security Controller's token environment (DeployRequest.token_env),
    # rendered as its container environment and, in "fake" mode, the fake
    # authority's. "fake" resolves it to `FAKE_TOKEN_ENV` and refuses any
    # other; "lumesof" requires SIM's and CTS's issuers and the three audiences.
    token_env: TokenEnv | None = None
    # Base URL of the Capability Token Service API frontend (`cts.api`),
    # rendered onto the Security Controller's argv as `--cts-base-url`. In
    # "lumesof" mode the caller supplies it; in "fake" mode it must be empty:
    # the cluster has no Capability Token Service and admits with its fixed
    # token.
    cts_base_url: str = ""
    # Base URL of Cluster Manager's `cluster-manager-api`, rendered onto the
    # Security Controller's argv as `--cluster-manager-api-base-url` only when
    # non-empty (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 7).
    cluster_manager_api_base_url: str = ""
    # Rendered onto the Security Controller's argv as
    # `--origin-environment-domain` only when non-empty
    # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 6.1).
    origin_environment_domain: str = ""
    # Sets `hibernation.runtime_flags`, which renders the substrate's and
    # opnet-server's hibernation flags; false renders neither.
    hibernation_runtime_flags: bool = False
    # `cluster_api.reachability` (`public` or `private`), from the deploy
    # request's `config`; empty renders the gateway's default, `private`
    # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 6.3).
    cluster_api_reachability: str = ""
    # `cluster_api.cors_origins`, comma-separated browser origins the gateway
    # answers CORS for, from the deploy request's `config`; empty renders none
    # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 9).
    cluster_api_cors_origins: str = ""
    # The cluster's `default/kubernetes` Endpoints, which the deploy reads with
    # kubectl just before it renders (`DeployOrchestrator`); the gateway's
    # egress admits exactly these addresses (`/32`) on their port, for
    # `GET /v1/podhealth` (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13).
    # Empty renders no API-server egress at all, never an any-address rule.
    cluster_api_kube_api_endpoints: tuple[KubeApiEndpoint, ...] = ()
    # Which identity authority this cluster uses (Security Controller design
    # §8.7). "fake" renders `FakeIdentityAuthorityComponent` and resolves
    # `sim_api_base_url` to its Service; "lumesof" renders neither.
    service_identity_authority: str = "fake"
    # UUID of the organization that owns this cluster, rendered onto the fake
    # authority's argv. Only "fake" mode reads it.
    organization_id: str = ""
    # The cluster's default workload identity, rendered into the runtime
    # ConfigMap and onto Flow Server's argv. Required in both modes: every
    # cluster renders a Security Controller now, and the orchestrator refuses a
    # deploy that leaves this empty before any kubectl call. The deploy caller
    # supplies it in both modes, through `--cluster-default-workload-identity`
    # on `lumectl clusters create` and on the materialize binary; only the
    # authority that has to honour the principal differs -- a real Service
    # Identity Manager in `lumesof` mode, the cluster's own fake authority in
    # `fake` mode. The default is empty rather than absent only so a partly
    # filled request can be constructed; a deploy never gets past validation
    # with it.
    cluster_default_workload_identity: str = ""
    # The `security-controller-trust` ConfigMap's contents. Public material, so
    # unlike the bootstrap token it may travel here and render to disk.
    security_controller_trust: SecurityControllerTrust = SecurityControllerTrust()
    # The per-deploy revision of `components.DEPLOY_REVISION_ANNOTATION`. Empty
    # renders the fixed sentinel, which keeps a pure render deterministic; the
    # deploy orchestrator always supplies a fresh value.
    deploy_revision: str = ""
    # The shape the manifests are rendered from (DeployRequest.shape). Required;
    # `buildCluster` refuses a request without one.
    shape: ClusterShape | None = None


@dataclass(frozen=True)
class TlsServerRequirement:
    component_id: str
    requirement_id: str
    secret_name: str
    service_names: tuple[str, ...] = ()
    include_external_hosts: bool = False
    include_internal_hosts: bool = False
    port: int = 0
    labels: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ApplyDeploymentPlanRequest:
    manifest_root_dir: str
    plan_path: str = ""
    kubectl_bin: str = "kubectl"
    context: str = ""
    namespace: str = ""
    access_token: str = ""
    max_parallelism: int = 4
    # Passed to the executor as `kubeconfig`; empty leaves kubectl's default.
    kubeconfig: str = ""


@dataclass(frozen=True)
class BuildContext:
    provider: Provider
    cluster_id: str = ""
    cluster_name: str = ""
    namespace: str = ""
    config: dict[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class MaterializedFile:
    path: str
    resource_count: int
    sha256: str = ""
    bytes_written: int = 0


@dataclass(frozen=True)
class MaterializedComponent:
    component_id: str
    resource_count: int
    export_count: int


@dataclass(frozen=True)
class MaterializedCluster:
    provider_id: str
    output_dir: str
    files: tuple[MaterializedFile, ...] = ()
    components: tuple[MaterializedComponent, ...] = ()
    resources: tuple[K8sResource, ...] = ()
    exports: tuple[ExportEntry, ...] = ()


#: The cluster API gateway's Service and port (`components.CLUSTER_API_SERVICE_NAME`
#: and `components.CLUSTER_API_SERVICE_PORT`, restated because `components`
#: imports this module), and the local port the guidance forwards it to.
CLUSTER_API_SERVICE_NAME = "cluster-api"
CLUSTER_API_SERVICE_PORT = 80
CLUSTER_API_LOCAL_PORT = 8080


def clusterApiConnectionGuidance(*, kube_context: str, namespace: str) -> str:
    """How a user reaches a deployed cluster: its cluster API, through a port-forward.

    The cluster API (managed cluster API boundary design §14) is the one way in
    for jobs: the SDK, lumectl and the smoke apps take its URL and dial no Flow
    Server, Config Query or NodePort target. A local or self-hosted cluster
    exposes the gateway's Service to nothing outside the cluster, so the URL
    is a port-forward's: lumectl opens one per command for a cluster named with
    `--cluster`, and the SDK and the smoke apps take the URL of one the user
    runs.
    """
    context = f" --context={kube_context}" if kube_context else ""
    return (
        f"Cluster API: lumectl jobs and requests commands reach it with --cluster <name>, "
        f"forwarding the gateway themselves.\n"
        f"For the SDK or the smoke apps, forward the gateway with\n"
        f"  kubectl{context} -n {namespace} port-forward svc/{CLUSTER_API_SERVICE_NAME} "
        f"{CLUSTER_API_LOCAL_PORT}:{CLUSTER_API_SERVICE_PORT}\n"
        f"then use http://127.0.0.1:{CLUSTER_API_LOCAL_PORT}\n"
    )
