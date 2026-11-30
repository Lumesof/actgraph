from __future__ import annotations

import dataclasses
from dataclasses import dataclass, replace
import getpass
import json
import os
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from lumecode.iam.common.token_env import TokenEnv
from lumecode.actgraph.cluster.deploy_orchestration import DeployOrchestrator
from lumecode.actgraph.cluster.cluster_shape import DEFAULT_SHAPE_NAME, ClusterShape, loadBuiltinShape, resolveShape
from lumecode.actgraph.cluster.gke_provisioner import (
    DEFAULT_GKE_CLUSTER_NAME,
    GkeProvisioner,
)
from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.kubeconfig_provisioner import KubeconfigProvisioner
from lumecode.actgraph.cluster.local_provisioner import LocalProvisioner
from lumecode.actgraph.cluster.local_state_recorder import LocalStateDeployRecorder
from lumecode.actgraph.local_state.local_state import configDir
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    DEFAULT_SERVICE_IDENTITY_AUTHORITY,
    requireShape,
)
from lumecode.actgraph.cluster.oci_registry import validateOciRegistryLoreHost
from lumecode.actgraph.cluster.models import (
    DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
    ClusterRuntimeContext,
    DeployRequest,
    ProvisionRequest,
    SecurityControllerTrust,
)
from lumecode.actgraph.cluster.providers import GkeProvider, KubeconfigProvider, LocalProvider
from lumecode.actgraph.cluster.release_images import overridableKeys
from lumecode.actgraph.cluster.provisioner import ClusterProvisioner
from lumecode.actgraph.cluster.topology import sortZonesDeterministically


DeployOrchestratorFactory = Callable[[], DeployOrchestrator]


def lumectlDeployOrchestrator() -> DeployOrchestrator:
    """The orchestrator `lumectl clusters create` and `redeploy` run: it
    records the cluster in `lumectl`'s local state database (lumectl design,
    *Local state*). Cluster Manager builds its own, with no recorder."""
    return DeployOrchestrator(recorder=LocalStateDeployRecorder(configDir(os.environ)))


ProvisionerFactory = Callable[[str], ClusterProvisioner]
RuntimeContextDeployRequestFactory = Callable[[ClusterRuntimeContext], DeployRequest]

#: `ProvisionRequest` fields never recorded as provision inputs: the GCP access
#: token is a credential, passed on each call and never stored (lumectl
#: design, *Local state*), and the shape's document is kept in the shapes table
#: under the hash on the cluster's row (CLUSTER_SHAPES_DESIGN.md section 4.5).
PROVISION_INPUT_EXCLUDED_FIELDS = frozenset({"gcloud_access_token", "shape"})


def provisionInputsFromRequest(request: ProvisionRequest) -> dict[str, object]:
    """The provision request's non-credential fields as a JSON object.

    Every field but `PROVISION_INPUT_EXCLUDED_FIELDS`; tuples become lists,
    and a value JSON cannot hold is recorded as its `str`.
    """
    fields = {
        name: value
        for name, value in dataclasses.asdict(request).items()
        if name not in PROVISION_INPUT_EXCLUDED_FIELDS
    }
    return json.loads(json.dumps(fields, sort_keys=True, default=str))

DEFAULT_DEPLOY_IMAGE_TAG = f"{getpass.getuser()}-latest"
DEFAULT_DEPLOY_IMAGE_TAG_NO_BUILD = "latest"
_EXECUTOR_TYPE_KUBERNETES = kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES
PROVIDER_KUBECONFIG = "kubeconfig"
#: Every provider `lumectl clusters` knows, and the `--provider` choices.
CLUSTER_PROVIDERS = ("local", "gke", PROVIDER_KUBECONFIG)
# Every provider that can host a cluster can host the Kubernetes operator
# executor, so this is every provider. It stays a named constant because the
# refusal message below has to agree with it.
_KUBERNETES_EXECUTOR_PROVIDERS = CLUSTER_PROVIDERS
# The kubeconfig provider's own flags, as they travel in a request's `config`.
# The key is the config key `KubeconfigProvisioner` reads; the value is the flag
# the refusal below names.
KUBECONFIG_CONFIG_KEY_BY_FLAG = {
    "--storage-class": "kubeconfig.storage_class",
    "--pod-cidr": "kubeconfig.pod_cidr",
    "--service-cidr": "kubeconfig.service_cidr",
    "--ephemeral-substrate": "kubeconfig.ephemeral_substrate",
    "--allow-no-egress": "kubeconfig.allow_no_egress",
}
# The Kubernetes operator executor's rendering options, as they travel in a
# request's `config`. They are named here so a value passed under a different
# executor type is refused rather than silently dropped on the floor.
KUBERNETES_RENDER_CONFIG_KEYS = (
    "executor_sidecar_image",
    "executor_runtime_class",
    "executor_sidecar_cpu_request",
    "executor_sidecar_memory_request",
    "executor_sidecar_cpu_limit",
    "executor_sidecar_memory_limit",
    "executor_sidecar_vlog_level",
)


def _defaultRequireTlsForProvider(provider_id: str) -> bool:
    cleanedProviderId = provider_id.strip()
    if cleanedProviderId == "local":
        return LocalProvider().defaultRequireTls()
    if cleanedProviderId == "gke":
        return GkeProvider().defaultRequireTls()
    if cleanedProviderId == PROVIDER_KUBECONFIG:
        return KubeconfigProvider().defaultRequireTls()
    raise ValueError(f"Unsupported provider_id={provider_id!r}.")


def _resolveRequireTlsForProvider(*, provider_id: str, require_tls: bool | str) -> bool:
    if isinstance(require_tls, bool):
        return require_tls
    if require_tls is None:
        return _defaultRequireTlsForProvider(provider_id)
    cleanedValue = str(require_tls).strip().lower()
    if cleanedValue in {"", "auto"}:
        return _defaultRequireTlsForProvider(provider_id)
    if cleanedValue in {"true", "1", "yes"}:
        return True
    if cleanedValue in {"false", "0", "no"}:
        return False
    raise ValueError("--require-tls must be true, false, or auto.")


def _readSecretFile(*, path: str) -> str:
    """Read a secret from a file, or return "" when no path was given.

    Whitespace is stripped so a file written with a trailing newline -- which is
    what every editor and `openssl rand ... > file` produces -- carries the same
    value as one written without.
    """
    if not path.strip():
        return ""
    return Path(path).read_text(encoding="utf-8").strip()


def _readPublicMaterialFile(*, path: str) -> str:
    """Read a public trust file verbatim, or return "" when no path was given.

    No stripping, unlike `_readSecretFile`. These are file contents rather than
    values: the ConfigMap this ends up in has to reproduce the bytes the backend
    published, and the Security Controller parses them as PEM and as JSON.
    """
    if not path.strip():
        return ""
    return Path(path).read_text(encoding="utf-8")


def _isKubeconfig(provider_id: str) -> bool:
    return str(provider_id).strip().lower() == PROVIDER_KUBECONFIG


def _booleanConfigText(value: bool) -> str:
    """A flag as the `"true"`/`"false"` text `KubeconfigProvisioner` reads."""
    return "true" if bool(value) else "false"


def buildKubeconfigConfig(
    *,
    provider_id: str,
    storage_class: str = "",
    pod_cidr: str = "",
    service_cidr: str = "",
    ephemeral_substrate: bool = False,
    allow_no_egress: bool = False,
) -> dict[str, object]:
    """The kubeconfig flags as config entries, or refuse them on another provider.

    The keys are the ones `KubeconfigProvisioner` reads. Every other provider
    ignores all of them, so a value supplied there is refused by name, not
    dropped.
    """
    valueByFlag = {
        "--storage-class": str(storage_class).strip(),
        "--pod-cidr": str(pod_cidr).strip(),
        "--service-cidr": str(service_cidr).strip(),
        "--ephemeral-substrate": _booleanConfigText(ephemeral_substrate),
        "--allow-no-egress": _booleanConfigText(allow_no_egress),
    }
    if _isKubeconfig(provider_id):
        return {
            KUBECONFIG_CONFIG_KEY_BY_FLAG[flag]: value
            for flag, value in valueByFlag.items()
        }
    # `"false"` is what a switch reads as when it was not given, so it does not
    # count as a value the caller supplied.
    suppliedFlags = sorted(
        flag
        for flag, value in valueByFlag.items()
        if value and value != _booleanConfigText(False)
    )
    if suppliedFlags:
        raise ValueError(
            f"{', '.join(suppliedFlags)} require --provider={PROVIDER_KUBECONFIG}."
        )
    return {}


IMAGE_SOURCE_TAG = "tag"
IMAGE_SOURCE_RELEASE = "release"
DEFAULT_RELEASE_TAG = "stable"
_SIDECAR_IMAGE_KEY = "braft_opnet_sidecar"


@dataclass(frozen=True)
class ImageSelection:
    """Where a deploy's images come from (RELEASE_DESIGN.md §4, §6)."""

    image_source: str
    release_tag: str
    image_overrides: tuple[tuple[str, str], ...]
    pin_images: bool


def _parseImageOverrides(
    *,
    image: list[str] | tuple[str, ...],
    executor_sidecar_image: str,
    warn: Callable[[str], None],
) -> tuple[tuple[str, str], ...]:
    """Parse `--image KEY=REF` entries and fold in `--executor-sidecar-image`."""
    allowed = overridableKeys()
    overrides: dict[str, str] = {}
    for entry in image:
        key, separator, ref = str(entry).partition("=")
        key = key.strip()
        ref = ref.strip()
        if not separator or not key or not ref:
            raise ValueError(f"--image expects KEY=REF, got {entry!r}")
        if key not in allowed:
            raise ValueError(
                f"--image: unknown or non-overridable key {key}; allowed: {', '.join(allowed)}"
            )
        if key in overrides:
            raise ValueError(f"--image: key {key} given more than once")
        overrides[key] = ref
    # `--executor-sidecar-image` is an alias for `--image braft_opnet_sidecar=`.
    sidecar = str(executor_sidecar_image).strip()
    if sidecar and overrides.get(_SIDECAR_IMAGE_KEY, sidecar) != sidecar:
        raise ValueError(
            "--executor-sidecar-image and --image braft_opnet_sidecar= name different refs"
        )
    if sidecar:
        overrides[_SIDECAR_IMAGE_KEY] = sidecar
    for key, ref in sorted(overrides.items()):
        if "@sha256:" not in ref:
            warn(
                f"==> WARNING: --image {key}={ref} names a tag; what it names can "
                "change after this deploy."
            )
    return tuple(sorted(overrides.items()))


def resolveImageSelection(
    *,
    provider_id: str,
    build: bool,
    image_tag: str,
    release: str,
    image: list[str] | tuple[str, ...],
    no_pin: bool,
    executor_sidecar_image: str,
    warn: Callable[[str], None] = print,
) -> ImageSelection:
    """Pick tag mode or release mode from the deploy flags.

    Release mode needs no `--build`, no `--image-tag`, and a provider other
    than gke. `--release` and `--no-pin` only mean something in release mode,
    so they are refused in tag mode. `--image` overrides apply in both modes.
    """
    overrides = _parseImageOverrides(
        image=image, executor_sidecar_image=executor_sidecar_image, warn=warn
    )
    release_tag = str(release).strip()
    tag_mode_requested = (
        bool(build) or bool(str(image_tag).strip()) or str(provider_id).strip() == "gke"
    )
    if tag_mode_requested and (release_tag or bool(no_pin)):
        raise ValueError(
            "--release and --no-pin need release mode; drop --build and --image-tag "
            "and use --provider=local or kubeconfig"
        )
    if tag_mode_requested:
        return ImageSelection(IMAGE_SOURCE_TAG, "", overrides, True)
    return ImageSelection(
        IMAGE_SOURCE_RELEASE, release_tag or DEFAULT_RELEASE_TAG, overrides, not bool(no_pin)
    )


def _resolvedImageTag(*, image_selection: ImageSelection, image_tag: str, build: bool) -> str:
    """The `image_tag` a deploy renders: the release tag in release mode."""
    if image_selection.image_source == IMAGE_SOURCE_RELEASE:
        # Every existing reader of `image_tag` then sees the release tag.
        return image_selection.release_tag
    if image_tag:
        return image_tag
    return DEFAULT_DEPLOY_IMAGE_TAG if build else DEFAULT_DEPLOY_IMAGE_TAG_NO_BUILD


class RecordedDeployInputsError(ValueError):
    """A cluster record's `deploy_inputs` are not a deploy request this code can rebuild."""


#: `DeployRequest` fields a redeploy never takes from the record's deploy
#: inputs: the credentials, which are passed on each call and never stored, the
#: issuing-identity choice (`cas_token_from_gcloud`), which the rebuild sets, the
#: per-run revision, the two per-run actions (`build` publishes images and
#: `clean` deletes the namespaces first), which a redeploy runs only when asked,
#: and the shape, which is the stored document the record's hash names.
_REDEPLOY_PER_CALL_FIELDS = frozenset(
    {
        "gcloud_access_token",
        "cas_access_token",
        "cas_token_from_gcloud",
        "security_controller_bootstrap_token",
        "security_controller_cluster_secret",
        "deploy_revision",
        "build",
        "clean",
        "shape",
    }
)
_DEPLOY_REQUEST_FIELDS = {field.name: field for field in dataclasses.fields(DeployRequest)}
#: Request fields this code no longer has but an older record may still hold.
#: A record is read without them. `flow_server_gcp_service_account_email` named
#: the Flow Server's Google service account, which nothing used and which is
#: gone; records written before its removal carry it in both their deploy and
#: their provision inputs.
RETIRED_RECORDED_INPUT_FIELDS = frozenset({"flow_server_gcp_service_account_email"})
_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")


def _sidecarImageOverride(image: Sequence[str]) -> str:
    """The ref this call's `--image braft_opnet_sidecar=<ref>` names, or ""."""
    for entry in image:
        key, separator, ref = str(entry).partition("=")
        if separator and key.strip() == _SIDECAR_IMAGE_KEY:
            return ref.strip()
    return ""


def _recordedField(name: str, value: Any) -> Any:
    """A recorded JSON value as its `DeployRequest` field holds it."""
    if name == "security_controller_trust":
        if not isinstance(value, Mapping):
            raise RecordedDeployInputsError(
                f"the recorded security_controller_trust is not an object: {value!r}"
            )
        return SecurityControllerTrust(**dict(value))
    if name == "token_env":
        if value is None:
            return None
        if not isinstance(value, Mapping):
            raise RecordedDeployInputsError(
                f"the recorded token_env is not an object: {value!r}"
            )
        try:
            return TokenEnv(**dict(value))
        except TypeError as exc:
            raise RecordedDeployInputsError(
                f"the recorded token_env is not a token environment: {exc}"
            ) from exc
    if isinstance(value, list) and "tuple" in str(_DEPLOY_REQUEST_FIELDS[name].type):
        return tuple(tuple(item) if isinstance(item, list) else item for item in value)
    return value


def buildRedeployRequest(
    *,
    recorded_inputs: Mapping[str, Any],
    cluster_id: str,
    shape: ClusterShape,
    gcloud_access_token: str = "",
    security_controller_bootstrap_token_file: str = "",
    security_controller_cluster_secret_file: str = "",
    image_tag: str = "",
    build: bool = False,
    release: str = "",
    image: Sequence[str] = (),
    no_pin: bool = False,
    clean: bool = False,
    log_level: str = "",
) -> DeployRequest:
    """The deploy request `clusters redeploy` runs, rebuilt from a cluster's record.

    `recorded_inputs` are the record's `deploy_inputs`
    (`deploy_orchestration.deployInputsFromRequest`), and `shape` the stored
    document the record's shape hash names, which the redeploy renders
    (CLUSTER_SHAPES_DESIGN.md section 4.4): never the built-in file of the same
    name, which a later release may have edited. Everything else comes from
    the inputs except what is passed on every call: the credentials (the GCP access
    token and the two Security Controller token files), and `build` and
    `clean`, which run only when this call asks. The image flags and
    `log_level` override the recorded values when given; the image source is
    re-resolved with the same rules `buildDeployRequest` applies, so a
    `--release` replaces a recorded tag and an `--image-tag` or `--build`
    replaces a recorded release.

    The recorded `registry_base` (the registry the recorded deploy resolved
    its images from) is replayed, so a bare redeploy of a `--build` create
    renders the same refs it did. A `--build`, or an override that changes the
    image source, clears it and the deploy resolves it again; a successful
    redeploy records what it resolved.

    An `--image braft_opnet_sidecar=<ref>` on this call replaces the recorded
    `config.executor_sidecar_image` (the `--executor-sidecar-image` alias
    `create` took), and the new ref is what a successful redeploy records.

    Raises:
        RecordedDeployInputsError: the record holds an input this code does
            not know, or one it cannot rebuild.
        ValueError: an override is refused (the same refusals `create` makes).
        OSError: a token file cannot be read, as `buildDeployRequest`.
    """
    unknown = sorted(
        set(recorded_inputs) - set(_DEPLOY_REQUEST_FIELDS) - RETIRED_RECORDED_INPUT_FIELDS
    )
    if unknown:
        raise RecordedDeployInputsError(
            f"the record holds deploy inputs this lumectl does not know: {', '.join(unknown)}"
        )
    fields: dict[str, Any] = {
        name: _recordedField(name, value)
        for name, value in recorded_inputs.items()
        if name not in _REDEPLOY_PER_CALL_FIELDS and name not in RETIRED_RECORDED_INPUT_FIELDS
    }
    provider_id = str(fields.get("provider_id", "")).strip()
    if not provider_id:
        raise RecordedDeployInputsError("the record's deploy inputs name no provider")
    recorded_source = str(fields.get("image_source", IMAGE_SOURCE_TAG))
    tag_requested = bool(build) or bool(str(image_tag).strip())
    release_requested = bool(str(release).strip()) or bool(no_pin)
    carried_tag = (
        str(fields.get("image_tag", ""))
        if recorded_source == IMAGE_SOURCE_TAG and not release_requested
        else ""
    )
    carried_release = (
        str(fields.get("release_tag", ""))
        if recorded_source == IMAGE_SOURCE_RELEASE and not tag_requested
        else ""
    )
    carried_no_pin = (
        recorded_source == IMAGE_SOURCE_RELEASE
        and not bool(fields.get("pin_images", True))
        and not tag_requested
    )
    images = list(image) or [
        f"{key}={ref}" for key, ref in fields.get("image_overrides", ())
    ]
    config = dict(fields.get("config", {}) or {})
    sidecar_override = _sidecarImageOverride(image)
    if sidecar_override:
        config["executor_sidecar_image"] = sidecar_override
    selection = resolveImageSelection(
        provider_id=provider_id,
        build=bool(build),
        image_tag=str(image_tag).strip() or carried_tag,
        release=str(release).strip() or carried_release,
        image=images,
        no_pin=bool(no_pin) or carried_no_pin,
        # This call's `--image braft_opnet_sidecar=` wins over the recorded alias.
        executor_sidecar_image=(
            "" if sidecar_override else str(config.get("executor_sidecar_image", ""))
        ),
    )
    if bool(build) or selection.image_source != recorded_source:
        fields["registry_base"] = ""
    resolved_log_level = str(log_level).strip().upper() or str(fields.get("log_level", "INFO"))
    if resolved_log_level not in _LOG_LEVELS:
        raise ValueError(f"Unsupported log level: {log_level}")
    fields.update(
        cluster_id=str(cluster_id),
        shape=shape,
        image_source=selection.image_source,
        release_tag=selection.release_tag,
        image_overrides=selection.image_overrides,
        pin_images=selection.pin_images,
        image_tag=_resolvedImageTag(
            image_selection=selection,
            image_tag=str(image_tag).strip() or carried_tag,
            build=bool(build),
        ),
        log_level=resolved_log_level,
        config=config,
        build=bool(build),
        clean=bool(clean),
        gcloud_access_token=str(gcloud_access_token),
        # `lumectl` issues the service TLS certificates as the deploy's gcloud
        # identity (`DeployRequest.cas_token_from_gcloud`), on every call.
        cas_token_from_gcloud=True,
        security_controller_bootstrap_token=_readSecretFile(
            path=str(security_controller_bootstrap_token_file)
        ),
        security_controller_cluster_secret=_readSecretFile(
            path=str(security_controller_cluster_secret_file)
        ),
    )
    try:
        return DeployRequest(**fields)
    except TypeError as exc:
        raise RecordedDeployInputsError(f"the record's deploy inputs are incomplete: {exc}") from exc


#: Printed when a kubeconfig deploy is pointed at the Lumesof dev registry.
KUBECONFIG_DEVELOPER_REGISTRY_WARNING = (
    "==> --oci-registry-type=gcr pulls control-plane images from the Lumesof "
    "dev registry. This is a developer flow; the self-hosted download uses the "
    "public SDK registry."
)


def _resolveOciRegistryTypeForProvider(
    *,
    provider_id: str,
    oci_registry_type: str | None,
    provisioning_default: str,
    image_source: str = IMAGE_SOURCE_TAG,
) -> str:
    """Resolve `--oci-registry-type`, which defaults differently per provider.

    `None` means the caller named no value. A kubeconfig cluster defaults to
    `none`, because the cluster it deploys onto is not promised to reach any
    Lumesof registry. `gcr` is still accepted there, for a developer pointing a
    kubeconfig deploy at the same dev registry a local run pulls from, and it
    warns so that flow is not mistaken for the self-hosted one.

    Release mode pulls from the public SDK registry, so it defaults to `none`
    on every provider.
    """
    named = "" if oci_registry_type is None else str(oci_registry_type).strip()
    if not named and image_source == IMAGE_SOURCE_RELEASE:
        return "none"
    if _isKubeconfig(provider_id):
        if named == "gcr":
            print(KUBECONFIG_DEVELOPER_REGISTRY_WARNING)
            return named
        return named or "none"
    return named or provisioning_default


def resolveShapeForProvider(*, provider_id: str, shape: ClusterShape | None) -> ClusterShape:
    """The request's shape; None is the built-in `test`, as an absent `--shape` is.

    Every provider takes every shape (CLUSTER_SHAPES_DESIGN.md section 8).
    Where a provider cannot run one as written, the caller has already adjusted
    it (`shape_adjustments.adjustShapeForProvider`, section 8.1) before storing
    it, and a redeploy renders the stored, adjusted document; nothing here
    adjusts.
    """
    _ = provider_id
    if shape is None:
        shape = loadBuiltinShape(DEFAULT_SHAPE_NAME)
    if not isinstance(shape, ClusterShape):
        raise ValueError(f"a cluster create needs a cluster shape; got {type(shape).__name__}")
    return shape


def _refuseTlsOnKubeconfig(*, provider_id: str, require_tls: bool) -> None:
    """Refuse `--require-tls` on kubeconfig.

    The only certificate issuer ActGraph reaches is GCP Certificate Authority
    Service, which a bring-your-own cluster must not have to call.
    """
    if require_tls and _isKubeconfig(provider_id):
        raise ValueError(
            f"TLS is not available with --provider={PROVIDER_KUBECONFIG}: the "
            "only certificate issuer is GCP Certificate Authority Service."
        )


def _resolveInsecureRegistries(
    *, provider_id: str, insecure_registries: list[str] | tuple[str, ...]
) -> tuple[str, ...]:
    """Check the `--insecure-registry` values and refuse them off `local`.

    Each value goes to `minikube start` as one `--insecure-registry` flag, so a
    value may not be empty or hold a space or a comma. `host:port` and CIDR
    values are passed as given.
    """
    values = tuple(str(value) for value in insecure_registries)
    if not values:
        return ()
    if str(provider_id).strip().lower() != "local":
        raise ValueError("--insecure-registry requires --provider=local.")
    for value in values:
        if not value or any(character.isspace() or character == "," for character in value):
            raise ValueError(
                f"--insecure-registry value '{value}' must be one host:port or CIDR, "
                "with no spaces or commas. Repeat the flag for more than one."
            )
    return values


def _requireKubeContextForKubeconfig(*, provider_id: str, kube_context: str) -> None:
    """Refuse an unnamed kubectl context on kubeconfig.

    Every kubeconfig command reads the cluster through this context, and there
    is no default: a guess would read, or deploy to, another cluster.
    """
    if _isKubeconfig(provider_id) and not str(kube_context).strip():
        raise ValueError(f"--context is required with --provider={PROVIDER_KUBECONFIG}")


def buildDeployRequest(
    *,
    provider_id: str,
    kube_context: str,
    namespace: str,
    public_host: str,
    external_hosts: tuple[str, ...] = (),
    internal_hosts: tuple[str, ...] = (),
    executor_type: str = _EXECUTOR_TYPE_KUBERNETES,
    # The cluster's shape (CLUSTER_SHAPES_DESIGN.md section 4.4); None is the
    # built-in `test`, the shape an absent `--shape` names.
    shape: ClusterShape | None = None,
    image_tag: str = "",
    cluster_id: str = "",
    cluster_name: str = "",
    # `None` means the caller named no value, so the provider's own default
    # applies: `none` on kubeconfig, `gcr` everywhere else.
    oci_registry_type: str | None = None,
    oci_registry_lore_host: str = "",
    build: bool = False,
    release: str = "",
    image: list[str] | tuple[str, ...] = (),
    no_pin: bool = False,
    clean: bool = False,
    max_parallelism: int | str = 4,
    log_level: str = "INFO",
    substrate_disk_type: str = "balanced",
    substrate_disk_size: str = "20Gi",
    substrate_fsync: bool = False,
    substrate_max_delivery_attempts: int = DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
    # The kubeconfig provider's own flags. Refused on every other provider.
    storage_class: str = "",
    pod_cidr: str = "",
    service_cidr: str = "",
    ephemeral_substrate: bool = False,
    allow_no_egress: bool = False,
    require_tls: bool | str = "auto",
    topology_region: str = "",
    gcloud_access_token: str = "",
    security_controller_bootstrap_token_file: str = "",
    security_controller_cluster_secret_file: str = "",
    sim_api_base_url: str = "",
    token_env: TokenEnv | None = None,
    service_identity_authority: str = DEFAULT_SERVICE_IDENTITY_AUTHORITY,
    organization_id: str = "",
    cluster_default_workload_identity: str = "",
    sim_anchors_file: str = "",
    cts_base_url: str = "",
    config: dict[str, object] | None = None,
    runtime_context: ClusterRuntimeContext | None = None,
) -> DeployRequest:
    if not 0 <= int(substrate_max_delivery_attempts) <= 2147483647:
        raise ValueError("--substrate-max-delivery-attempts must be between 0 and 2147483647.")

    def _normalizeHosts(*, hosts: tuple[str, ...] | list[str] | None) -> tuple[str, ...]:
        if hosts is None:
            return ()
        return tuple(dict.fromkeys(str(host).strip() for host in hosts if str(host).strip()))

    resolved_executor_type = _normalizeExecutorType(
        runtime_context.executor_type if runtime_context is not None else str(executor_type)
    )
    resolved_public_host = runtime_context.public_host if runtime_context is not None else str(public_host)
    resolved_external_hosts = (
        _normalizeHosts(hosts=runtime_context.external_hosts)
        if runtime_context is not None
        else _normalizeHosts(hosts=external_hosts)
    )
    resolved_internal_hosts = (
        _normalizeHosts(hosts=runtime_context.internal_hosts)
        if runtime_context is not None
        else _normalizeHosts(hosts=internal_hosts)
    )
    if not resolved_external_hosts and resolved_public_host.strip():
        resolved_external_hosts = (resolved_public_host.strip(),)
    # The provisioner's own name: no flag sets it.
    resolved_executor_operator_pod_range_name = (
        runtime_context.executor_operator_pod_range_name if runtime_context is not None else ""
    )
    resolved_kube_context = runtime_context.kube_context if runtime_context is not None else str(kube_context)
    resolved_namespace = runtime_context.namespace if runtime_context is not None else str(namespace)
    resolved_provider_id = runtime_context.provider_id if runtime_context is not None else str(provider_id)
    image_selection = resolveImageSelection(
        provider_id=resolved_provider_id,
        build=bool(build),
        image_tag=str(image_tag),
        release=str(release),
        image=tuple(image),
        no_pin=bool(no_pin),
        executor_sidecar_image=str((config or {}).get("executor_sidecar_image", "")),
    )
    resolved_oci_registry_type = (
        runtime_context.oci_registry_type
        if runtime_context is not None
        else _resolveOciRegistryTypeForProvider(
            provider_id=resolved_provider_id,
            oci_registry_type=oci_registry_type,
            provisioning_default="gcr",
            image_source=image_selection.image_source,
        )
    )
    resolved_shape = resolveShapeForProvider(provider_id=resolved_provider_id, shape=shape)
    _requireKubeContextForKubeconfig(
        provider_id=resolved_provider_id,
        kube_context=resolved_kube_context,
    )
    resolved_topology_region = (
        runtime_context.topology_region
        if runtime_context is not None and runtime_context.topology_region
        else str(topology_region).strip()
    )
    # The zones the provisioner resolved: on GKE the shape's control pool
    # zones, which the substrate spreads over (CLUSTER_SHAPES_DESIGN.md
    # section 6.1). No flag names them.
    resolved_topology_requested_zones = (
        runtime_context.topology_requested_zones if runtime_context is not None else ()
    )
    resolved_topology_resolved_zones = (
        runtime_context.topology_resolved_zones if runtime_context is not None else ()
    )
    if not resolved_topology_resolved_zones:
        resolved_topology_resolved_zones = sortZonesDeterministically(resolved_topology_requested_zones)
    resolved_require_tls = (
        runtime_context.require_tls
        if runtime_context is not None and runtime_context.require_tls is not None
        else _resolveRequireTlsForProvider(
            provider_id=resolved_provider_id,
            require_tls=require_tls,
        )
    )
    _refuseTlsOnKubeconfig(
        provider_id=resolved_provider_id, require_tls=resolved_require_tls
    )

    # The render policy the preflight resolved. `create` takes it from the
    # runtime context the provisioner just produced; a request built without
    # one takes the flags, and `_normalizeDeployRequest` replaces them with the
    # preflight's own.
    resolved_stateful_storage_class = (
        runtime_context.stateful_storage_class
        if runtime_context is not None
        else str(storage_class).strip()
    )
    resolved_ephemeral_substrate = (
        runtime_context.ephemeral_substrate
        if runtime_context is not None
        else bool(ephemeral_substrate)
    )
    resolved_config = dict(config or {})
    resolved_config.update(
        buildKubeconfigConfig(
            provider_id=resolved_provider_id,
            storage_class=storage_class,
            pod_cidr=pod_cidr,
            service_cidr=service_cidr,
            ephemeral_substrate=ephemeral_substrate,
            allow_no_egress=allow_no_egress,
        )
    )

    _validateExecutorModeConfig(
        provider_id=resolved_provider_id,
        executor_type=resolved_executor_type,
    )

    _validateKubernetesRenderConfig(
        executor_type=resolved_executor_type,
        config=config or {},
    )

    # File paths, never inline values: an inline secret would sit in the
    # operator's shell history and in the process argument list of every
    # `lumectl` in the pipeline. A path that is set but unreadable raises
    # rather than deploying a Security Controller with no bootstrap token.
    resolved_security_controller_bootstrap_token = _readSecretFile(
        path=str(security_controller_bootstrap_token_file)
    )
    resolved_security_controller_cluster_secret = _readSecretFile(
        path=str(security_controller_cluster_secret_file)
    )

    # The trust material is public, not secret, and it is read *verbatim*: a PEM
    # block is parsed byte for byte at the other end, and `_readSecretFile`
    # strips whitespace, which is right for a token on one line and wrong for a
    # file whose content is multi-line. A path that is set but unreadable raises
    # rather than deploying a Security Controller that cannot verify anything.
    resolved_security_controller_trust = SecurityControllerTrust(
        sim_anchors_pem=_readPublicMaterialFile(path=str(sim_anchors_file)),
    )

    resolved_oci_registry_lore_host = validateOciRegistryLoreHost(
        str(oci_registry_lore_host)
    )

    resolved_max_parallelism = int(str(max_parallelism))
    if resolved_max_parallelism < 1:
        raise ValueError("--max_parallelism must be an integer greater than 0.")

    resolved_substrate_disk_type = str(substrate_disk_type).strip().lower() or "balanced"
    if resolved_substrate_disk_type not in ("balanced", "ssd"):
        raise ValueError(f"Unsupported substrate disk type: {substrate_disk_type}")
    resolved_log_level = str(log_level).strip().upper() or "INFO"
    if resolved_log_level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
        raise ValueError(f"Unsupported log level: {log_level}")

    resolved_image_tag = _resolvedImageTag(
        image_selection=image_selection, image_tag=str(image_tag), build=bool(build)
    )

    return DeployRequest(
        provider_id=resolved_provider_id,
        require_tls=resolved_require_tls,
        kube_context=resolved_kube_context,
        namespace=resolved_namespace,
        public_host=resolved_public_host,
        external_hosts=resolved_external_hosts,
        internal_hosts=resolved_internal_hosts,
        executor_type=resolved_executor_type,
        executor_operator_pod_range_name=resolved_executor_operator_pod_range_name,
        image_tag=resolved_image_tag,
        cluster_id=str(cluster_id),
        cluster_name=str(cluster_name),
        oci_registry_type=resolved_oci_registry_type,
        oci_registry_lore_host=resolved_oci_registry_lore_host,
        build=bool(build),
        clean=bool(clean),
        image_source=image_selection.image_source,
        release_tag=image_selection.release_tag,
        image_overrides=image_selection.image_overrides,
        pin_images=image_selection.pin_images,
        max_parallelism=resolved_max_parallelism,
        log_level=resolved_log_level,
        substrate_disk_type=resolved_substrate_disk_type,
        substrate_disk_size=str(substrate_disk_size).strip() or "20Gi",
        substrate_fsync=bool(substrate_fsync),
        substrate_max_delivery_attempts=int(substrate_max_delivery_attempts),
        stateful_storage_class=resolved_stateful_storage_class,
        ephemeral_substrate=resolved_ephemeral_substrate,
        topology_region=resolved_topology_region,
        topology_requested_zones=sortZonesDeterministically(resolved_topology_requested_zones),
        topology_resolved_zones=sortZonesDeterministically(resolved_topology_resolved_zones),
        gcloud_access_token=str(gcloud_access_token),
        # `lumectl` issues the service TLS certificates as the deploy's gcloud
        # identity: no CA Service token of its own (`cas_access_token`).
        cas_token_from_gcloud=True,
        security_controller_bootstrap_token=resolved_security_controller_bootstrap_token,
        security_controller_cluster_secret=resolved_security_controller_cluster_secret,
        sim_api_base_url=str(sim_api_base_url).strip(),
        # Validated against the knob by `DeployOrchestrator.deploy`, through
        # `resolveTokenEnv`: the fake set in `fake` mode, all five variables
        # of the Security Controller in `lumesof` mode.
        token_env=token_env,
        # Validated against the knob by `DeployOrchestrator.deploy`, through
        # `resolveCtsBaseUrl`, the same way `sim_api_base_url` is.
        cts_base_url=str(cts_base_url).strip(),
        # Not normalized here: `DeployOrchestrator.deploy` normalizes and
        # validates the knob before its first command, and a second normalizer
        # is a second place the two values could be spelled differently.
        service_identity_authority=str(service_identity_authority).strip(),
        organization_id=str(organization_id).strip(),
        cluster_default_workload_identity=str(cluster_default_workload_identity).strip(),
        security_controller_trust=resolved_security_controller_trust,
        config=resolved_config,
        shape=resolved_shape,
    )


def buildProvisionRequest(
    *,
    provider_id: str,
    cluster_name: str = "",
    namespace: str = "",
    kube_context: str = "",
    public_host: str = "",
    executor_type: str = _EXECUTOR_TYPE_KUBERNETES,
    # The cluster's shape (CLUSTER_SHAPES_DESIGN.md section 4.4); None is the
    # built-in `test`, the shape an absent `--shape` names.
    shape: ClusterShape | None = None,
    # `None` means the caller named no value, so the provider's own default
    # applies: `none` on kubeconfig, and `none` on the providers that build
    # their own launch commands.
    oci_registry_type: str | None = None,
    image_tag: str = "",
    build: bool = False,
    release: str = "",
    image: list[str] | tuple[str, ...] = (),
    no_pin: bool = False,
    clean: bool = False,
    minikube_docker_network: str = "",
    project_id: str = "",
    zone: str = "",
    region: str = "",
    firewall_rule_name: str = "",
    network_name: str = "",
    subnetwork_name: str = "",
    pod_secondary_range_name: str = "",
    pod_secondary_range_cidr: str = "",
    service_secondary_range_name: str = "",
    service_secondary_range_cidr: str = "",
    vm_subnet_name: str = "",
    vm_subnet_cidr: str = "",
    ilb_subnet_name: str = "",
    ilb_subnet_cidr: str = "",
    cloud_router_name: str = "",
    cloud_nat_name: str = "",
    vm_firewall_rule_name: str = "",
    vm_network_tag: str = "",
    topology_region: str = "",
    gcloud_access_token: str = "",
    require_tls: bool | str = "auto",
    # The kubeconfig provider's own flags. Refused on every other provider.
    storage_class: str = "",
    pod_cidr: str = "",
    service_cidr: str = "",
    ephemeral_substrate: bool = False,
    allow_no_egress: bool = False,
    insecure_registries: list[str] | tuple[str, ...] = (),
    kubernetes_render_options: dict[str, object] | None = None,
) -> ProvisionRequest:
    resolved_insecure_registries = _resolveInsecureRegistries(
        provider_id=str(provider_id),
        insecure_registries=insecure_registries,
    )
    resolved_executor_type = _normalizeExecutorType(str(executor_type))
    # Provisioning does not consume the rendering options, but it has to *refuse*
    # them under another executor type. `create` provisions and deploys in one
    # invocation, and validating only in the deploy builder would let a create
    # carrying a misplaced flag get as far as provisioning before the same value
    # was rejected.
    _validateKubernetesRenderConfig(
        executor_type=resolved_executor_type,
        config=dict(kubernetes_render_options or {}),
    )
    _validateExecutorModeConfig(
        provider_id=str(provider_id),
        executor_type=resolved_executor_type,
    )
    resolved_shape = resolveShapeForProvider(provider_id=str(provider_id), shape=shape)
    _requireKubeContextForKubeconfig(provider_id=provider_id, kube_context=kube_context)
    image_selection = resolveImageSelection(
        provider_id=str(provider_id),
        build=bool(build),
        image_tag=str(image_tag),
        release=str(release),
        image=tuple(image),
        no_pin=bool(no_pin),
        executor_sidecar_image=str(
            (kubernetes_render_options or {}).get("executor_sidecar_image", "")
        ),
    )
    resolved_oci_registry_type = _resolveOciRegistryTypeForProvider(
        provider_id=provider_id,
        oci_registry_type=oci_registry_type,
        provisioning_default="none",
        image_source=image_selection.image_source,
    )
    if image_selection.image_source == IMAGE_SOURCE_RELEASE:
        resolved_image_tag = image_selection.release_tag
    else:
        resolved_image_tag = str(image_tag) if str(image_tag) else DEFAULT_DEPLOY_IMAGE_TAG
    resolved_cluster_name = str(cluster_name)
    if not resolved_cluster_name:
        if provider_id == "gke":
            resolved_cluster_name = DEFAULT_GKE_CLUSTER_NAME

    config = {
        "minikube_docker_network": str(minikube_docker_network),
        "project_id": str(project_id),
        # Carried so that `create`, which builds a provision request and a deploy
        # request from one set of arguments, cannot end up rendering from
        # different values than it validated.
        **{
            configKey: str(value)
            for configKey, value in (kubernetes_render_options or {}).items()
            if configKey in KUBERNETES_RENDER_CONFIG_KEYS
        },
        "zone": str(zone),
        "region": str(region),
        "firewall_rule_name": str(firewall_rule_name),
        "network_name": str(network_name),
        "subnetwork_name": str(subnetwork_name),
        "pod_secondary_range_name": str(pod_secondary_range_name),
        "pod_secondary_range_cidr": str(pod_secondary_range_cidr),
        "service_secondary_range_name": str(service_secondary_range_name),
        "service_secondary_range_cidr": str(service_secondary_range_cidr),
        "vm_subnet_name": str(vm_subnet_name),
        "vm_subnet_cidr": str(vm_subnet_cidr),
        "ilb_subnet_name": str(ilb_subnet_name),
        "ilb_subnet_cidr": str(ilb_subnet_cidr),
        "cloud_router_name": str(cloud_router_name),
        "cloud_nat_name": str(cloud_nat_name),
        "vm_firewall_rule_name": str(vm_firewall_rule_name),
        "vm_network_tag": str(vm_network_tag),
        # The shape's Flow DB profile, read by the kubeconfig preflight, which
        # refuses the HA profile.
        "flow_db_ha_profile": resolveShape(resolved_shape).spec.flowDb.profile,
    }
    config.update(
        buildKubeconfigConfig(
            provider_id=provider_id,
            storage_class=storage_class,
            pod_cidr=pod_cidr,
            service_cidr=service_cidr,
            ephemeral_substrate=ephemeral_substrate,
            allow_no_egress=allow_no_egress,
        )
    )
    resolved_topology_region = str(topology_region).strip() or str(region).strip()
    resolved_require_tls = _resolveRequireTlsForProvider(
        provider_id=str(provider_id),
        require_tls=require_tls,
    )
    _refuseTlsOnKubeconfig(provider_id=provider_id, require_tls=resolved_require_tls)

    return ProvisionRequest(
        provider_id=str(provider_id),
        require_tls=resolved_require_tls,
        cluster_name=resolved_cluster_name,
        namespace=str(namespace),
        kube_context=str(kube_context),
        public_host=str(public_host).strip(),
        executor_type=resolved_executor_type,
        oci_registry_type=resolved_oci_registry_type,
        image_tag=resolved_image_tag,
        build=bool(build),
        clean=bool(clean),
        image_source=image_selection.image_source,
        release_tag=image_selection.release_tag,
        image_overrides=image_selection.image_overrides,
        pin_images=image_selection.pin_images,
        topology_region=resolved_topology_region,
        gcloud_access_token=str(gcloud_access_token),
        insecure_registries=resolved_insecure_registries,
        config=config,
        shape=resolved_shape,
    )


class ClusterCommandExecutor:
    def __init__(
        self,
        *,
        deploy_orchestrator_factory: DeployOrchestratorFactory = lumectlDeployOrchestrator,
        provisioner_factory: ProvisionerFactory | None = None,
        ) -> None:
        self._deployOrchestratorFactory = deploy_orchestrator_factory
        self._provisionerFactory = provisioner_factory or defaultProvisionerFactory

    def deploy(self, *, request: DeployRequest) -> None:
        """Preflight the cluster, fill the request in from it, then deploy.

        What `clusters redeploy` runs, on the request rebuilt from the
        cluster's record (`buildRedeployRequest`).

        One provisioner for the whole deploy, and the preflight before the
        runtime context. The kubeconfig preflight is what resolves the
        StorageClass and the ephemeral-substrate decision, and
        `resolveRuntimeContext` on that same object is what carries them into
        the request; a second instance would answer from the flags instead, and
        the render would then refuse a cluster that had just passed.
        """
        self._requireGkeAccessToken(
            provider_id=request.provider_id, token=request.gcloud_access_token
        )
        provisioner = self._provisionerFactory(request.provider_id)
        self._preflightKubernetesExecutorOptIn(request=request, provisioner=provisioner)
        normalizedRequest = self._normalizeDeployRequest(request=request, provisioner=provisioner)
        self._deployOrchestratorFactory().deploy(request=normalizedRequest)

    def create(
        self,
        *,
        provision_request: ProvisionRequest,
        runtime_context_deploy_request_factory: RuntimeContextDeployRequestFactory,
    ) -> None:
        """Provision the cluster, then deploy onto it.

        The provider's `provision` is the preflight: it creates the cluster
        (local, gke) or checks the one the context names (kubeconfig, which
        provisions nothing). The deploy request is built from the runtime
        context it returns; `lumectl` records the cluster there
        (`clusters/commands.py`), so a provision that fails records nothing.
        """
        self._requireGkeAccessToken(
            provider_id=provision_request.provider_id,
            token=provision_request.gcloud_access_token,
        )
        result = self._provisionerFactory(provision_request.provider_id).provision(request=provision_request)
        deploy_request = runtime_context_deploy_request_factory(result.runtime_context)
        self._deployOrchestratorFactory().deploy(request=deploy_request)

    def delete(self, *, request: ProvisionRequest) -> None:
        self._requireGkeAccessToken(provider_id=request.provider_id, token=request.gcloud_access_token)
        self._provisionerFactory(request.provider_id).teardown(request=request)

    def printLaunchCommand(self, *, request: ProvisionRequest) -> str:
        self._requireGkeAccessToken(provider_id=request.provider_id, token=request.gcloud_access_token)
        return self._provisionerFactory(request.provider_id).prepareLaunchCommand(request=request)

    def reconcileHostRouting(self, *, request: ProvisionRequest) -> None:
        if request.provider_id != "local":
            raise ValueError("reconcile-host-routing is only supported with --provider=local")
        local_provisioner = self._provisionerFactory("local")
        local_provisioner.reconcileHostRouting(request=request)

    def runCommand(
        self,
        *,
        command: str,
        provision_request: ProvisionRequest | None = None,
        deploy_request: DeployRequest | None = None,
        runtime_context_deploy_request_factory: RuntimeContextDeployRequestFactory | None = None,
    ) -> str | None:
        if command == "create":
            if provision_request is None:
                raise ValueError("provision_request is required for create.")
            if runtime_context_deploy_request_factory is None:
                raise ValueError("runtime_context_deploy_request_factory is required for create.")
            self.create(
                provision_request=provision_request,
                runtime_context_deploy_request_factory=runtime_context_deploy_request_factory,
            )
            return None

        if command == "redeploy":
            if deploy_request is None:
                raise ValueError("deploy_request is required for redeploy.")
            self.deploy(request=deploy_request)
            return None

        if command == "delete":
            if provision_request is None:
                raise ValueError("provision_request is required for delete.")
            self.delete(request=provision_request)
            return None

        if command == "print-launch-command":
            if provision_request is None:
                raise ValueError("provision_request is required for print-launch-command.")
            return self.printLaunchCommand(request=provision_request)

        if command == "reconcile-host-routing":
            if provision_request is None:
                raise ValueError("provision_request is required for reconcile-host-routing.")
            self.reconcileHostRouting(request=provision_request)
            return None

        raise ValueError(f"Unsupported command: {command}")

    @staticmethod
    def _provisionerConfig(*, request: DeployRequest) -> dict[str, object]:
        """A deploy request's `config`, plus the fields a provisioner reads there.

        The provisioners resolve the operator Pod range and the flow database
        profile (the shape's) from `config`, the same way they resolve every
        other provider network name, so a `DeployRequest`'s top-level fields are
        mapped back onto those keys. Both the preflight and
        `resolveRuntimeContext` read them, and they read the same dictionary.
        """
        config = dict(request.config)
        config["executor_operator_pod_range_name"] = request.executor_operator_pod_range_name
        config["flow_db_ha_profile"] = requireShape(request.shape).spec.flowDb.profile
        return config

    def _normalizeDeployRequest(
        self,
        *,
        request: DeployRequest,
        provisioner: ClusterProvisioner,
    ) -> DeployRequest:
        """Fill a redeploy in from the provisioner that owns the cluster.

        `local` and `kubeconfig` both resolve values a deploy cannot know on its
        own: the minikube profile on one, the preflight's StorageClass and
        ephemeral-substrate decision on the other. A GKE deploy needs neither.

        `provisioner` is the one that ran the preflight, so the answers it
        resolved there are the answers read here.
        """
        if str(request.provider_id).strip() not in ("local", PROVIDER_KUBECONFIG):
            return request
        runtimeContext = provisioner.resolveRuntimeContext(
            request=ProvisionRequest(
                provider_id=request.provider_id,
                require_tls=bool(request.require_tls),
                cluster_name=request.cluster_name,
                namespace=request.namespace,
                kube_context=request.kube_context,
                public_host=request.public_host,
                executor_type=request.executor_type,
                oci_registry_type=request.oci_registry_type,
                image_tag=request.image_tag,
                build=request.build,
                clean=request.clean,
                image_source=request.image_source,
                release_tag=request.release_tag,
                image_overrides=request.image_overrides,
                pin_images=request.pin_images,
                max_parallelism=request.max_parallelism,
                topology_region=request.topology_region,
                topology_requested_zones=request.topology_requested_zones,
                topology_resolved_zones=request.topology_resolved_zones,
                config=self._provisionerConfig(request=request),
                shape=request.shape,
            )
        )

        return replace(
            request,
            require_tls=runtimeContext.require_tls if runtimeContext.require_tls is not None else request.require_tls,
            kube_context=runtimeContext.kube_context or request.kube_context,
            namespace=runtimeContext.namespace or request.namespace,
            public_host=runtimeContext.public_host or request.public_host,
            executor_type=runtimeContext.executor_type or request.executor_type,
            executor_operator_pod_range_name=(
                runtimeContext.executor_operator_pod_range_name
                or request.executor_operator_pod_range_name
            ),
            oci_registry_type=runtimeContext.oci_registry_type or request.oci_registry_type,
            cluster_name=runtimeContext.cluster_name or request.cluster_name,
            topology_region=runtimeContext.topology_region or request.topology_region,
            topology_requested_zones=(
                runtimeContext.topology_requested_zones or request.topology_requested_zones
            ),
            topology_resolved_zones=runtimeContext.topology_resolved_zones or request.topology_resolved_zones,
            stateful_storage_class=(
                runtimeContext.stateful_storage_class or request.stateful_storage_class
            ),
            # Not `or`: False is the provisioner's answer, not the absence of
            # one, and keeping the caller's flag here would render claims the
            # preflight said this cluster cannot bind.
            ephemeral_substrate=runtimeContext.ephemeral_substrate,
        )

    def _preflightKubernetesExecutorOptIn(
        self,
        *,
        request: DeployRequest,
        provisioner: ClusterProvisioner,
    ) -> None:
        """Run the existing-cluster preflight before any manifest is deployed.

        Every provider runs its own. A redeploy runs with no `provision` in the
        same invocation, so the preflight cannot live only in provisioning: a
        deploy-only run would otherwise render operator
        manifests onto a cluster that never passed it. GKE checks the node pool,
        the Pod range and the cluster version; kubeconfig checks everything it
        did not create; local's is a no-op, because the provisioner made the
        cluster to spec.

        `create` does not run this. Its provision step is the preflight, and
        repeating the check against a cluster that is still finishing creation
        would risk a false rejection.

        Read-only on GKE and local. The kubeconfig preflight creates the
        operator namespace and runs one probe Pod, and reports both.
        """
        if not kubernetesExecutor.isKubernetesExecutorType(request.executor_type):
            return
        provisioner.preflightKubernetesExecutorOptIn(
            request=ProvisionRequest(
                provider_id=request.provider_id,
                require_tls=request.require_tls,
                cluster_name=request.cluster_name,
                namespace=request.namespace,
                kube_context=request.kube_context,
                public_host=request.public_host,
                executor_type=request.executor_type,
                # The kubeconfig egress probe picks its image from these.
                image_source=request.image_source,
                release_tag=request.release_tag,
                image_overrides=request.image_overrides,
                pin_images=request.pin_images,
                topology_region=request.topology_region,
                topology_requested_zones=request.topology_requested_zones,
                topology_resolved_zones=request.topology_resolved_zones,
                gcloud_access_token=request.gcloud_access_token,
                config=self._provisionerConfig(request=request),
                shape=request.shape,
            )
        )

    def _requireGkeAccessToken(self, *, provider_id: str, token: str) -> None:
        if provider_id.strip() == "gke" and not token.strip():
            raise ValueError("--gcloud-access-token is required with --provider=gke.")


def defaultProvisionerFactory(provider_id: str) -> ClusterProvisioner:
    if provider_id == "local":
        return LocalProvisioner()
    if provider_id == "gke":
        return GkeProvisioner()
    if provider_id == PROVIDER_KUBECONFIG:
        return KubeconfigProvisioner()
    raise ValueError(f"Unsupported provider: {provider_id}")


def _validateKubernetesRenderConfig(
    *,
    executor_type: str,
    config: dict[str, object],
) -> None:
    if _normalizeExecutorType(executor_type) == _EXECUTOR_TYPE_KUBERNETES:
        return
    suppliedKeys = sorted(
        configKey
        for configKey in KUBERNETES_RENDER_CONFIG_KEYS
        if str(config.get(configKey, "")).strip()
    )
    if not suppliedKeys:
        return
    suppliedFlags = ", ".join(
        f"--{configKey.replace('_', '-')}" for configKey in suppliedKeys
    )
    raise ValueError(
        f"{suppliedFlags} require the {_EXECUTOR_TYPE_KUBERNETES} executor, "
        "which every cluster runs."
    )


_SUPPORTED_EXECUTOR_TYPES = (_EXECUTOR_TYPE_KUBERNETES,)


def _normalizeExecutorType(raw_value: str) -> str:
    normalized = raw_value.strip().lower() if raw_value.strip() else _EXECUTOR_TYPE_KUBERNETES
    if normalized not in _SUPPORTED_EXECUTOR_TYPES:
        raise ValueError(
            f"Unsupported executor type: {raw_value}. "
            f"Supported executor types: {', '.join(_SUPPORTED_EXECUTOR_TYPES)}."
        )
    return normalized


def _validateExecutorModeConfig(
    *,
    provider_id: str,
    executor_type: str,
) -> None:
    normalized_provider_id = provider_id.strip()
    normalized_executor_type = _normalizeExecutorType(executor_type)

    if normalized_executor_type == _EXECUTOR_TYPE_KUBERNETES:
        if normalized_provider_id not in _KUBERNETES_EXECUTOR_PROVIDERS:
            supportedFlags = ", ".join(
                f"--provider={provider}" for provider in _KUBERNETES_EXECUTOR_PROVIDERS
            )
            raise ValueError(
                f"Kubernetes executor mode is only supported with {supportedFlags}."
            )
        return

    # Unreachable: `_normalizeExecutorType` admits only `kubernetes`, which the
    # branch above returns from. Kept so a second executor type added later
    # cannot silently inherit the Kubernetes branch's acceptance rules.
    raise ValueError(
        f"Unsupported executor type: {normalized_executor_type}."
    )
