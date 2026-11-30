from __future__ import annotations

from pathlib import Path
import logging

from lumecode.iam.common.token_env import (
    CTS_ISSUER_ENV,
    IDENTITY_AUDIENCE_ENV,
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
    TokenEnv,
    readTokenEnv,
)
from lumecode.actgraph.cluster.builder import ClusterBuilder
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.components import (
    CLUSTER_API_CORS_ORIGINS_CONFIG_KEY,
    CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY,
    CLUSTER_API_REACHABILITY_CONFIG_KEY,
    TOKEN_ENV_CONFIG_KEY,
    DEFAULT_SERVICE_IDENTITY_AUTHORITY,
    DEPLOY_REVISION_CONFIG_KEY,
    ORIGIN_ENVIRONMENT_DOMAIN_CONFIG_KEY,
    OPNET_DELIVERY_LEASE_MS_CONFIG_KEY,
    OPNET_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY,
    HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY,
    SERVICE_IDENTITY_AUTHORITIES,
    SERVICE_IDENTITY_AUTHORITY_FAKE,
    SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    SHAPE_COMPONENT_NAMES,
    CNPG_OPERATOR_CAPABILITY,
    CNPG_OPERATOR_IMAGE_DIGEST_REF,
    FLOW_DB_HA_DEFAULT_IMAGE,
    FLOW_DB_PROFILE_DURABLE,
    FLOW_DB_PROFILE_HA,
    requireCnpgImageName,
    BraftOpnetSubstrateComponent,
    ClusterApiGatewayComponent,
    CnpgOperatorComponent,
    ControlNamespaceNetworkPolicyComponent,
    ConfigQueryExportBundleComponent,
    ConfigQueryServerComponent,
    ExecutorControlComponent,
    FakeIdentityAuthorityComponent,
    FlowDbBootstrapComponent,
    FlowDbComponent,
    FlowDbMigrationComponent,
    FlowServerComponent,
    HpaComponent,
    KubernetesOperatorExecutorComponent,
    KubernetesOperatorNamespaceComponent,
    NamespaceComponent,
    OpnetServerComponent,
    RuntimeConfigComponent,
    SecurityControllerComponent,
    SecurityDbCreateComponent,
    SecurityDbMigrationComponent,
    fakeIdentityAuthorityBaseUrl,
    shapeResourcesConfigKey,
)
from lumecode.actgraph.cluster.cluster_shape import ClusterShape, ResourceRequirements, resolveShape
from lumecode.actgraph.cluster.shape_types import Reference, ScalarType, ShapeError, parseLiteral
from lumecode.actgraph.cluster.oci_registry import (
    joinRegistryImage,
    resolveClusterOciRegistryBase,
    validateOciRegistryLoreHost,
)
from lumecode.actgraph.cluster.models import (
    MaterializeClusterManifestsRequest,
    MaterializedCluster,
)
from lumecode.actgraph.cluster.provider import Provider
from lumecode.actgraph.cluster.providers import GkeProvider, KubeconfigProvider, LocalProvider
# Re-exported at its old name for existing importers.
from lumecode.actgraph.cluster.release_images import (
    BRAFT_OPNET_SIDECAR_IMAGE_PATH,
    RELEASE_IMAGES,
    STANDARD_IMAGE_ROLES,
    MirroredImage,
    ReleaseImage,
    StandardImageRole,
    mirroredImageByKey,
    releaseImageByKey,
    standardImageRoleByName,
    standardImageRoleBySymbol,
)
# The in-cluster OpNet Service names and ports. They live in the executor's
# concrete-values module because Flow Server's launch path resolves the
# workload's OpNet targets to the same values; a local copy here is how the
# rendered policy and the address the sidecar dials come to disagree.
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)


logger = logging.getLogger(__name__)

DEFAULT_CLUSTER_ID = "11111111-1111-1111-1111-111111111111"
DEFAULT_CLUSTER_NAME = "lumeflow-local-cluster"
DEFAULT_NAMESPACE = "actgraph"
DEFAULT_IMAGE_TAG = "PLACEHOLDER_IMAGE_TAG"
DEFAULT_PUBLIC_HOST = "localhost"
EXECUTOR_TYPE_KUBERNETES = kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES
# Kubernetes is the only executor a cluster can be configured for, and so also
# the one it gets when nothing asks for another.
SUPPORTED_EXECUTOR_TYPES = (EXECUTOR_TYPE_KUBERNETES,)
DEFAULT_EXECUTOR_TYPE = EXECUTOR_TYPE_KUBERNETES
DEFAULT_TLS_TRUST_BUNDLE_SECRET_NAME = "lumeflow-tls-trust"


def normalizeExecutorType(*, executor_type: str) -> str:
    normalized = executor_type.strip().lower() if executor_type.strip() else DEFAULT_EXECUTOR_TYPE
    if normalized not in SUPPORTED_EXECUTOR_TYPES:
        raise ValueError(
            f"Unsupported executor type: {executor_type}. "
            f"Supported executor types: {', '.join(SUPPORTED_EXECUTOR_TYPES)}."
        )
    return normalized


def normalizeServiceIdentityAuthority(*, service_identity_authority: str) -> str:
    """Normalize the knob of Security Controller design §8.7, or refuse it.

    Blank is the default rather than an error: every request predating the knob
    carries no value, and the default is what those clusters get. Anything else
    that is not one of the two values is refused by name -- the knob decides
    whether a cluster runs its own identity authority, and a typo silently
    treated as `lumesof` would deploy a Security Controller pointed at nothing.
    """
    normalized = str(service_identity_authority).strip().lower()
    if not normalized:
        return DEFAULT_SERVICE_IDENTITY_AUTHORITY
    if normalized not in SERVICE_IDENTITY_AUTHORITIES:
        raise ValueError(
            f"Unsupported service identity authority: {service_identity_authority}. "
            f"Supported values: {', '.join(SERVICE_IDENTITY_AUTHORITIES)}."
        )
    return normalized


def resolveSimApiBaseUrl(
    *,
    service_identity_authority: str,
    sim_api_base_url: str,
    namespace: str,
) -> str:
    """The URL the Security Controller dials, decided by the knob.

    The knob owns this value in `fake` mode: the framework renders the
    authority, so it is the only thing that knows the Service it will answer
    on. A caller that supplies a different URL alongside `fake` has asked for
    two different backends at once, and the honest answer is to refuse rather
    than to silently prefer one -- the cluster that resulted would run a fake
    authority nothing dials and a Security Controller enrolled somewhere else.
    An identical URL is accepted so a request that has already been resolved
    once can be resolved again.

    Both callers -- the deploy orchestrator, before its first kubectl call, and
    materialization -- go through here, so a deploy validates its trust and
    bootstrap material against the same URL the manifests are rendered with.
    """
    authority = normalizeServiceIdentityAuthority(
        service_identity_authority=service_identity_authority
    )
    supplied = str(sim_api_base_url).strip()
    if authority == SERVICE_IDENTITY_AUTHORITY_FAKE:
        resolved = fakeIdentityAuthorityBaseUrl(namespace=str(namespace))
        if supplied and supplied != resolved:
            raise ValueError(
                f"sim_api_base_url {supplied!r} cannot be combined with "
                f"service_identity_authority={SERVICE_IDENTITY_AUTHORITY_FAKE!r}, "
                f"which serves the Service Identity Manager API from the "
                f"cluster's own fake identity authority at {resolved!r}. Pass "
                f"service_identity_authority="
                f"{SERVICE_IDENTITY_AUTHORITY_LUMESOF!r} to point this cluster "
                f"at a Service Identity Manager of your own."
            )
        return resolved
    if not supplied:
        raise ValueError(
            f"sim_api_base_url is required when service_identity_authority is "
            f"{SERVICE_IDENTITY_AUTHORITY_LUMESOF!r}: that mode reaches the "
            f"managed Service Identity Manager over the network and renders no "
            f"authority in the cluster. Pass service_identity_authority="
            f"{SERVICE_IDENTITY_AUTHORITY_FAKE!r} to run one in the cluster "
            f"instead."
        )
    return supplied


def resolveCtsBaseUrl(
    *,
    service_identity_authority: str,
    cts_base_url: str,
) -> str:
    """The Capability Token Service URL the Security Controller dials, by knob.

    `lumesof` mode discovers the capability verification keys from the
    `cts.api` frontend, so it needs the URL; `fake` mode has no Capability
    Token Service and admits with the cluster's fixed token, so a URL there
    asks for a backend the cluster will never use (SC design §8.7; CTS design
    §9). The Security Controller enforces the same rule on its own flags; this
    refuses the deploy before any kubectl call instead of rendering a pod that
    exits at startup.

    Both callers -- the deploy orchestrator, before its first kubectl call, and
    materialization -- go through here, beside `resolveSimApiBaseUrl`.
    """
    authority = normalizeServiceIdentityAuthority(
        service_identity_authority=service_identity_authority
    )
    supplied = str(cts_base_url).strip()
    if authority == SERVICE_IDENTITY_AUTHORITY_FAKE:
        if supplied:
            raise ValueError(
                f"cts_base_url {supplied!r} cannot be combined with "
                f"service_identity_authority={SERVICE_IDENTITY_AUTHORITY_FAKE!r}, "
                f"which has no Capability Token Service; the cluster admits "
                f"with its fixed token."
            )
        return ""
    if not supplied:
        raise ValueError(
            f"cts_base_url is required when service_identity_authority is "
            f"{SERVICE_IDENTITY_AUTHORITY_LUMESOF!r}: the Security Controller "
            f"discovers the capability verification keys from it."
        )
    return supplied


#: The variables of unified design §4.5 the Security Controller reads, as the
#: `TokenEnv` fields that carry them (Security Controller design §8.6, "Token
#: configuration").
SECURITY_CONTROLLER_TOKEN_VARIABLES = (
    (SIM_ISSUER_ENV, "simIssuer"),
    (CTS_ISSUER_ENV, "ctsIssuer"),
    (ORDINARY_AUDIENCE_ENV, "ordinaryAudience"),
    (IDENTITY_AUDIENCE_ENV, "identityAudience"),
    (SERVICES_AUDIENCE_ENV, "servicesAudience"),
)


def resolveTokenEnv(
    *,
    service_identity_authority: str,
    token_env: TokenEnv | None,
) -> TokenEnv:
    """The token environment the Security Controller is rendered with, by the
    knob (unified design §4.5; Security Controller design §8.6, §8.7).

    The same ownership as `resolveSimApiBaseUrl`: in `fake` mode the framework
    renders the authority and owns the values -- `FAKE_TOKEN_ENV`, the
    consistent fake set, given to both pods -- so a different supplied
    environment is refused and an identical one is accepted. In `lumesof` mode
    the values are the managed environment's and all five are required: SIM's
    and CTS's issuers and the ordinary, identity and `services` audiences, as
    the deploying Cluster Manager read them, and they are read back through
    `readTokenEnv` here, held to its form and consistency rules. Only those
    five are rendered; any other variable the caller read stays with the
    caller.
    """
    authority = normalizeServiceIdentityAuthority(
        service_identity_authority=service_identity_authority
    )
    if token_env is not None and not isinstance(token_env, TokenEnv):
        raise ValueError(
            f"token_env must be a TokenEnv, got {type(token_env).__name__}"
        )
    if authority == SERVICE_IDENTITY_AUTHORITY_FAKE:
        if token_env is not None and _securityControllerTokenEnv(token_env) != FAKE_TOKEN_ENV:
            raise ValueError(
                f"token_env {token_env} cannot be combined with "
                f"service_identity_authority={SERVICE_IDENTITY_AUTHORITY_FAKE!r}, "
                f"whose fake identity authority uses the fake set {FAKE_TOKEN_ENV}. "
                f"Pass service_identity_authority="
                f"{SERVICE_IDENTITY_AUTHORITY_LUMESOF!r} to point this cluster "
                f"at a Service Identity Manager of your own."
            )
        return FAKE_TOKEN_ENV
    if token_env is None:
        raise ValueError(
            f"token_env is required when service_identity_authority is "
            f"{SERVICE_IDENTITY_AUTHORITY_LUMESOF!r}: the managed environment's "
            f"{', '.join(name for name, _ in SECURITY_CONTROLLER_TOKEN_VARIABLES)}."
        )
    # Read back through the reader, as the Security Controller will read it:
    # a variable missing, malformed or inconsistent is refused here, naming
    # it, rather than in a pod that exits at startup (`TokenEnvError` is a
    # `ValueError`).
    return readTokenEnv(
        _securityControllerTokenEnv(token_env).asEnvironment(),
        simIssuer=True,
        ctsIssuer=True,
        ordinary=True,
        identity=True,
        services=True,
    )


def _securityControllerTokenEnv(token_env: TokenEnv) -> TokenEnv:
    """`token_env` narrowed to the five variables the Security Controller reads."""
    return TokenEnv(
        **{
            attribute: getattr(token_env, attribute)
            for _, attribute in SECURITY_CONTROLLER_TOKEN_VARIABLES
        }
    )


def _imageRef(*, registry_base: str, image_path: str, image_tag: str) -> str:
    return joinRegistryImage(registry_base=registry_base, image_path=image_path, image_tag=image_tag)


IMAGE_SOURCE_RELEASE = "release"
#: The mirrored images every cluster renders, beside the bundle images.
RENDERED_MIRRORED_IMAGE_KEYS = ("flow_db",)


def renderedImageKeys() -> tuple[str, ...]:
    """Every image key a cluster renders, in table order. Every provider renders the same keys."""
    return tuple(image.key for image in RELEASE_IMAGES) + RENDERED_MIRRORED_IMAGE_KEYS


def releaseImageTagRef(*, key: str, registry_base: str, release_tag: str) -> str:
    """`<registry>/<path>:<tag>` for one image key in release mode."""
    try:
        image_path = releaseImageByKey(key).image_path
    except KeyError:
        image_path = mirroredImageByKey(key).sdk_repository
    return _imageRef(registry_base=registry_base, image_path=image_path, image_tag=release_tag)


def _resolveImageForKey(
    key: str,
    *,
    registry_base: str,
    image_tag: str,
    overrides: dict[str, str],
    pinned: dict[str, str],
    release_mode: bool,
) -> str:
    """The ref one image renders as: the override, else the pinned digest, else the tag.

    In tag mode a mirrored image keeps its source ref, such as `postgres:16`.
    """
    if key in overrides:
        return overrides[key]
    try:
        image_path = releaseImageByKey(key).image_path
    except KeyError:
        mirrored = mirroredImageByKey(key)
        if not release_mode:
            return mirrored.source_ref
        image_path = mirrored.sdk_repository
    if key in pinned:
        return f"{str(registry_base).rstrip('/')}/{image_path}@{pinned[key]}"
    return _imageRef(registry_base=registry_base, image_path=image_path, image_tag=image_tag)


def buildProvider(
    *,
    profile: str,
    stateful_storage_class: str = "",
    ephemeral_substrate: bool = False,
) -> Provider:
    """The render policy for a profile.

    The two keyword arguments are read only by the `kubeconfig` profile, whose
    render policy comes from a read-only preflight rather than from a class
    name ActGraph provisioned itself. They have defaults because callers that
    only want the TLS default -- `_resolveRequireTls` in `deploy_orchestration`
    -- name the profile and nothing else.
    """
    if profile == "local":
        return LocalProvider()
    if profile == "gke":
        return GkeProvider()
    if profile == "kubeconfig":
        return KubeconfigProvider(
            stateful_storage_class=str(stateful_storage_class).strip() or None,
            ephemeral_substrate=bool(ephemeral_substrate),
        )
    raise ValueError(f"Unsupported profile: {profile}")


def _rejectKubeconfigOnlyRenderPolicy(
    *,
    profile: str,
    stateful_storage_class: str,
    ephemeral_substrate: bool,
) -> None:
    """Refuse the two preflight-supplied settings on a profile that ignores them.

    `buildProvider` reads `stateful_storage_class` and `ephemeral_substrate`
    only for `kubeconfig`: `local` and `gke` provision their own storage and
    know their own classes. Accepted and dropped, they would be the worst kind
    of flag -- `--ephemeral-substrate` on `local` would render claims the caller
    explicitly asked not to have, and the substrate would then fail exactly the
    way the flag exists to prevent, with nothing in the output to say why.

    Materialization is reachable without lumectl, so a value refused at one
    entry point and silently ignored at the other is worse than either.
    """
    cleaned_profile = profile.strip().lower()
    if cleaned_profile == "kubeconfig":
        return
    offending = []
    if stateful_storage_class.strip():
        offending.append("--stateful-storage-class")
    if ephemeral_substrate:
        offending.append("--ephemeral-substrate")
    if not offending:
        return
    raise ValueError(
        f"{' and '.join(offending)} require --profile=kubeconfig; "
        f"--profile={cleaned_profile} provisions its own storage and resolves "
        f"its own StorageClass, so the value would be silently dropped. Remove "
        f"the flag, or render with --profile=kubeconfig."
    )


def requireShape(shape: ClusterShape | None) -> ClusterShape:
    """The render's shape, or refuse: no render falls back to a default shape.

    Every deploy renders from its cluster's shape (CLUSTER_SHAPES_DESIGN.md
    section 4.4): `lumectl` passes the stored document, Cluster Manager the
    built-in it deploys, and `materialize_cluster_manifests_main` its `--shape`.

    Returns the resolved view (`cluster_shape.resolveShape`), which is what
    every reader of a spec value here consumes; the caller keeps the symbolic
    shape it stores and hashes.
    """
    if not isinstance(shape, ClusterShape):
        raise ValueError(
            "a cluster render needs a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4); "
            f"this request carries {type(shape).__name__}"
        )
    resolved = resolveShape(shape)
    _requireNoExtensions(resolved)
    return resolved


def _requireNoExtensions(shape: ClusterShape) -> None:
    """Refuse an extension: no extension contract exists, so none is rendered
    (CLUSTER_SHAPE_SCHEMA_DESIGN.md sections 7.3 and 12)."""
    if shape.spec.extensions:
        raise ValueError(
            f"shape {shape.metadata.name!r}: spec.extensions holds "
            f"{', '.join(extension.id for extension in shape.spec.extensions)}; no extension is recognized"
        )


#: The provider values of the two CloudNativePG roles no release carries, by
#: config key, when no override names their `override_key`: each component's
#: recorded digest (CLUSTER_SHAPE_SCHEMA_DESIGN.md section 7.1). An operation
#: Cluster Manager checkpointed with the twelve keyed entries only renders these.
_UNKEYED_ROLE_PROVIDER_IMAGES: dict[str, str] = {
    "images.flow_db_ha": FLOW_DB_HA_DEFAULT_IMAGE,
    "images.cnpg_operator": CNPG_OPERATOR_IMAGE_DIGEST_REF,
}


def recordedRoleImage(role: StandardImageRole) -> str:
    """The recorded digest ref a CloudNativePG role (no `image_key`) binds to
    when no override names it. Raises KeyError for a keyed role."""
    return _UNKEYED_ROLE_PROVIDER_IMAGES[role.config_key]


def _providerImage(
    role: StandardImageRole,
    reference: Reference,
    *,
    registry_base: str,
    image_tag: str,
    overrides: dict[str, str],
    pinned: dict[str, str],
    release_mode: bool,
) -> str:
    """The value this (unmanaged) provider binds `reference` to (sections 6 and 9.4).

    The role whose symbol the reference names supplies the value: the override
    under its `override_key` (for a keyed role its image key, so `--image`;
    for a CloudNativePG role `flow_db_ha` / `cnpg_operator`, which Cluster
    Manager's snapshot carries), else for a keyed role a pinned digest, else
    tag or mirrored source; for a CloudNativePG role its component's recorded
    digest.
    """
    if not reference.provider:
        raise AssertionError(
            f"spec.images.{role.role}: user reference {reference.text} survived resolveShape"
        )
    try:
        bound = standardImageRoleBySymbol(reference.name)
    except KeyError:
        # The loader's provider registry refuses any other name.
        raise AssertionError(
            f"spec.images.{role.role}: {reference.text} is not a standard image symbol"
        ) from None
    if bound.override_key in overrides:
        return overrides[bound.override_key]
    if bound.image_key is not None:
        return _resolveImageForKey(
            bound.image_key,
            registry_base=registry_base,
            image_tag=image_tag,
            overrides=overrides,
            pinned=pinned,
            release_mode=release_mode,
        )
    return recordedRoleImage(bound)


#: The image key `--executor-sidecar-image` overrides: it is an alias of
#: `--image braft_opnet_sidecar=`.
_SIDECAR_IMAGE_KEY = "braft_opnet_sidecar"
#: The role an `ha` render names as the CloudNativePG `Cluster.imageName`, and
#: its override key.
_FLOW_DB_HA_ROLE = "flowDbHa"
_FLOW_DB_HA_OVERRIDE_KEY = standardImageRoleByName(_FLOW_DB_HA_ROLE).override_key


def _requireOciImage(value: object, *, source: str, path: str, origin: str = "") -> str:
    """`value` as an `ociImage`, else `ShapeError`; `origin` names the flag that set it."""
    try:
        return str(parseLiteral(ScalarType.OCI_IMAGE, value, source=source, path=path))
    except ShapeError as error:
        if not origin:
            raise
        raise ShapeError(source, f"{error.reason} (set by {origin})") from None


def _overrideOrigins(
    overrides: dict[str, str], *, sidecar_alias: str
) -> tuple[dict[str, str], dict[str, str]]:
    """The effective overrides and, per key, the flag that set it.

    A non-empty `--executor-sidecar-image` is the `braft_opnet_sidecar`
    override and wins over `--image braft_opnet_sidecar=`, as it always won
    for the executor's sidecar setting.
    """
    effective = dict(overrides)
    origins = {key: f"--image {key}={value}" for key, value in overrides.items()}
    alias = str(sidecar_alias).strip()
    if alias:
        effective[_SIDECAR_IMAGE_KEY] = alias
        origins[_SIDECAR_IMAGE_KEY] = f"--executor-sidecar-image {alias}"
    return effective, origins


def _bindShapeImages(
    shape: ClusterShape,
    *,
    registry_base: str,
    image_tag: str,
    overrides: dict[str, str],
    pinned: dict[str, str],
    release_mode: bool,
    sidecar_alias: str = "",
) -> tuple[tuple[StandardImageRole, str], ...]:
    """Each standard role and the image it renders as, from the shape (section 8, layer 5).

    A provider reference is bound by `_providerImage`; `--executor-sidecar-image`
    (`sidecar_alias`) is the `braft_opnet_sidecar` override. A literal (or a
    user variable `resolveShape` substitutes) is the value as written: neither
    overrides, the alias nor pinning touch it, since they act on provider
    variables only (section 9.4). Every bound value must then be an `ociImage`,
    else `ShapeError` naming the role (and, for an override, its flag and
    symbol), before anything renders.
    """
    shape = resolveShape(shape)
    effective, origins = _overrideOrigins(overrides, sidecar_alias=sidecar_alias)
    bound: list[tuple[StandardImageRole, str]] = []
    for role in STANDARD_IMAGE_ROLES:
        value = getattr(shape.spec.images, role.role)
        origin = ""
        if isinstance(value, Reference):
            reference = value
            value = _providerImage(
                role,
                reference,
                registry_base=registry_base,
                image_tag=image_tag,
                overrides=effective,
                pinned=pinned,
                release_mode=release_mode,
            )
            # `_providerImage` has already refused a non-standard symbol.
            boundKey = standardImageRoleBySymbol(reference.name).override_key
            if boundKey in origins:
                origin = f"{origins[boundKey]} for {reference.text}"
        image = _requireOciImage(
            value, source="provider binding", path=f"spec.images.{role.role}", origin=origin
        )
        # An `ha` render names this image as the CloudNativePG `Cluster.imageName`,
        # which the operator admits only with a PostgreSQL version tag.
        if role.role == _FLOW_DB_HA_ROLE and shape.spec.flowDb.profile == FLOW_DB_PROFILE_HA:
            try:
                requireCnpgImageName(image)
            except ValueError as error:
                suffix = f" (set by {origin})" if origin else ""
                raise ShapeError(
                    "provider binding", f"spec.images.{role.role}: {error}{suffix}"
                ) from None
        bound.append((role, image))
    return tuple(bound)


def validateImageOverrides(
    *,
    shape: ClusterShape,
    image_overrides: tuple[tuple[str, str], ...],
    executor_sidecar_image: str = "",
) -> None:
    """Refuse an image override the render would reject or ignore, before a deploy acts.

    Every `--image` value and a non-empty `--executor-sidecar-image` must be an
    `ociImage`. An override of a rendered key must be taken by some role of the
    resolved shape, i.e. some role's image is that key's standard symbol;
    otherwise the override would be silently ignored. The two CloudNativePG
    keys (`flow_db_ha`, `cnpg_operator`, their roles' `override_key`) are held
    to the same rule. Keys no cluster renders (`egress_probe`, read by the
    kubeconfig preflight) are not bound by the shape and are only
    grammar-checked. Raises `ShapeError`.
    """
    resolved = requireShape(shape)
    roleByKey = {role.override_key: role for role in STANDARD_IMAGE_ROLES}
    rendered = set(roleByKey)
    referenced = _referencedProviderSymbols(resolved)
    taken = {key for key, role in roleByKey.items() if role.symbol in referenced}
    for key, value in image_overrides:
        _requireOciImage(value, source="image override", path=f"--image {key}={value}")
        if key == _FLOW_DB_HA_OVERRIDE_KEY:
            # CloudNativePG's image-name rule, shared with the render and Cluster Manager.
            try:
                requireCnpgImageName(value)
            except ValueError as error:
                raise ShapeError("image override", f"--image {key}={value}: {error}") from None
    alias = str(executor_sidecar_image).strip()
    if alias:
        _requireOciImage(alias, source="image override", path=f"--executor-sidecar-image {alias}")
    flags = {key: f"--image {key}" for key, _ in image_overrides}
    if alias:
        flags[_SIDECAR_IMAGE_KEY] = "--executor-sidecar-image"
    for key, flag in flags.items():
        if key in rendered and key not in taken:
            raise ShapeError(
                "image override",
                f"{flag}: no role of shape {resolved.metadata.name!r} takes "
                f"$${roleByKey[key].symbol}; the override would be ignored",
            )


def _referencedProviderSymbols(shape: ClusterShape) -> set[str]:
    """The standard symbols some role of the resolved `shape` names."""
    return {
        value.name
        for value in (getattr(shape.spec.images, role.role) for role in STANDARD_IMAGE_ROLES)
        if isinstance(value, Reference) and value.provider
    }


def providerPinnedImageKeys(shape: ClusterShape) -> tuple[str, ...]:
    """The rendered image keys whose provider value the shape renders, in
    `renderedImageKeys()` order.

    A key's value reaches the render only when some role's image is that key's
    standard symbol. A key whose own role holds a literal (or another role's
    symbol) and that no role names is left out, so a pin never replaces a value
    the author chose. For a built-in shape, every role its own symbol, this is
    every `renderedImageKeys()` key.
    """
    referenced = _referencedProviderSymbols(resolveShape(shape))
    keys = {
        role.image_key
        for role in STANDARD_IMAGE_ROLES
        if role.image_key is not None and role.symbol in referenced
    }
    return tuple(key for key in renderedImageKeys() if key in keys)


def _resourceRequirementsConfig(resources: ResourceRequirements) -> dict[str, dict[str, str]]:
    return {
        "requests": {"cpu": resources.requests.cpu, "memory": resources.requests.memory},
        "limits": {"cpu": resources.limits.cpu, "memory": resources.limits.memory},
    }


def shapeResourcesConfig(shape: ClusterShape) -> dict[str, dict[str, dict[str, str]]]:
    """Every shape component's per-pod resources, by `shapeResourcesConfigKey` (section 5).

    The cluster config entries a render reads them from; a component built on
    its own (a test) takes the same entries.
    """
    shape = resolveShape(shape)
    return {
        shapeResourcesConfigKey(component): _resourceRequirementsConfig(
            getattr(shape.spec.components, component)
        )
        for component in SHAPE_COMPONENT_NAMES
    }


def _applyShapeResources(builder: ClusterBuilder[Provider], *, shape: ClusterShape) -> None:
    for config_key, resources in shapeResourcesConfig(shape).items():
        builder.setConfig(config_key, resources)


def applyDefaultConfig(
    builder: ClusterBuilder[Provider],
    *,
    request: MaterializeClusterManifestsRequest,
) -> None:
    def _normalizeHosts(*, hosts: tuple[str, ...] | list[str]) -> tuple[str, ...]:
        return tuple(dict.fromkeys(str(host).strip() for host in hosts if str(host).strip()))

    shape = requireShape(request.shape)
    _rejectKubeconfigOnlyRenderPolicy(
        profile=str(request.profile),
        stateful_storage_class=str(request.stateful_storage_class),
        ephemeral_substrate=bool(request.ephemeral_substrate),
    )

    external_hosts = _normalizeHosts(hosts=request.external_hosts)
    internal_hosts = _normalizeHosts(hosts=request.internal_hosts)
    public_host = str(request.public_host).strip() or (
        external_hosts[0] if external_hosts else DEFAULT_PUBLIC_HOST
    )
    if not external_hosts and public_host:
        external_hosts = (public_host,)
    registry_base = str(request.registry_base).strip() or resolveClusterOciRegistryBase(build=False)
    provider_id = builder.provider.providerId()
    executor_type = normalizeExecutorType(executor_type=str(request.executor_type))
    grpc_scheme = "tls" if request.require_tls else "tcp"
    ca_secret_name = DEFAULT_TLS_TRUST_BUNDLE_SECRET_NAME

    builder.setConfig("materialize.emit_merged_bundle", bool(request.emit_merged_bundle))
    builder.setConfig("cluster.tls.enabled", bool(request.require_tls))
    builder.setConfig("cluster.public_host", public_host)
    builder.setConfig("cluster.external_hosts", external_hosts)
    builder.setConfig("cluster.internal_hosts", internal_hosts)
    builder.setConfig("cluster.tls.trust_bundle_name", DEFAULT_TLS_TRUST_BUNDLE_SECRET_NAME)
    builder.setConfig("tls.ca_secret_name", ca_secret_name)
    builder.setConfig("tls.config-query-server.secret_name", "config-query-server-tls")
    builder.setConfig("tls.opnet-server.secret_name", "opnet-server-tls")
    builder.setConfig("tls.executor-control.secret_name", "executor-control-tls")
    builder.setConfig("tls.flow-server.secret_name", "flow-server-tls")
    builder.setConfig("tls.opnet-substrate.secret_name", "opnet-substrate-tls")
    builder.setConfig("config_query_server.tls.secret_name", "config-query-server-tls")
    builder.setConfig("opnet_server.tls.secret_name", "opnet-server-tls")
    builder.setConfig("flow_server.tls.secret_name", "flow-server-tls")
    builder.setConfig("executor_control.tls.secret_name", "executor-control-tls")
    builder.setConfig("images.registry_base", registry_base)
    builder.setConfig("oci_registry.type", str(request.oci_registry_type))
    oci_registry_lore_host = validateOciRegistryLoreHost(str(request.oci_registry_lore_host))
    if oci_registry_lore_host:
        builder.setConfig("oci_registry.lore_host", oci_registry_lore_host)
    # Every OpNet and Config Query address the cluster publishes is its
    # in-cluster Service, namespace-qualified so a Pod in an identity namespace
    # resolves it, on every provider: nothing outside the cluster reaches these
    # services (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13).
    builder.setConfig(
        "cluster.config_service.url",
        kubernetesIdentity.buildInClusterTarget(
            scheme=grpc_scheme,
            host="config-query-server",
            port=50074,
            namespace=str(request.namespace),
        ),
    )
    builder.setConfig(
        "security_controller.bootstrap_hash",
        str(request.security_controller_bootstrap_hash),
    )
    # The wrapping key's source (Security Controller design section 5.1), set
    # beside the bootstrap hash: the source, never the key.
    builder.setConfig(
        SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY,
        str(request.security_controller_wrapping_key_source).strip(),
    )
    deploy_revision = str(request.deploy_revision).strip()
    if deploy_revision:
        builder.setConfig(DEPLOY_REVISION_CONFIG_KEY, deploy_revision)
    service_identity_authority = normalizeServiceIdentityAuthority(
        service_identity_authority=str(request.service_identity_authority)
    )
    builder.setConfig("cluster.service_identity_authority", service_identity_authority)
    builder.setConfig("cluster.organization_id", str(request.organization_id).strip())
    builder.setConfig(
        "sim_api.base_url",
        resolveSimApiBaseUrl(
            service_identity_authority=service_identity_authority,
            sim_api_base_url=str(request.sim_api_base_url),
            namespace=str(request.namespace),
        ),
    )
    builder.setConfig(
        TOKEN_ENV_CONFIG_KEY,
        resolveTokenEnv(
            service_identity_authority=service_identity_authority,
            token_env=request.token_env,
        ),
    )
    builder.setConfig(
        "cluster.default_workload_identity",
        str(request.cluster_default_workload_identity).strip(),
    )
    # Set only when supplied, so a cluster without it renders exactly as before
    # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 7).
    cluster_manager_api_base_url = str(request.cluster_manager_api_base_url).strip()
    if cluster_manager_api_base_url:
        builder.setConfig("cluster_manager_api.base_url", cluster_manager_api_base_url)
    # Both only when supplied, likewise (design sections 6.1 and 6.3): Cluster
    # Manager supplies them from its configuration and its cluster row.
    origin_environment_domain = str(request.origin_environment_domain).strip()
    if origin_environment_domain:
        builder.setConfig(ORIGIN_ENVIRONMENT_DOMAIN_CONFIG_KEY, origin_environment_domain)
    # Only when the deploy asks: a `stable` image older than the hibernation
    # runtime flags exits on them (`HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY`).
    if request.hibernation_runtime_flags:
        builder.setConfig(HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY, True)
    cluster_api_reachability = str(request.cluster_api_reachability).strip()
    if cluster_api_reachability:
        builder.setConfig(CLUSTER_API_REACHABILITY_CONFIG_KEY, cluster_api_reachability)
    # Likewise only when supplied: the gateway's website CORS origins
    # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 9); empty renders none.
    cluster_api_cors_origins = str(request.cluster_api_cors_origins).strip()
    if cluster_api_cors_origins:
        builder.setConfig(CLUSTER_API_CORS_ORIGINS_CONFIG_KEY, cluster_api_cors_origins)
    # The `default/kubernetes` Endpoints the deploy read, which the gateway's
    # API-server egress admits (design section 13); none renders no such rule.
    if request.cluster_api_kube_api_endpoints:
        builder.setConfig(
            CLUSTER_API_KUBE_API_ENDPOINTS_CONFIG_KEY,
            [
                {"ip": endpoint.ip, "port": endpoint.port}
                for endpoint in request.cluster_api_kube_api_endpoints
            ],
        )
    builder.setConfig(
        "cts_api.base_url",
        resolveCtsBaseUrl(
            service_identity_authority=service_identity_authority,
            cts_base_url=str(request.cts_base_url),
        ),
    )
    # Verbatim, not stripped: a PEM block is file content the Security
    # Controller parses, and the ConfigMap has to reproduce the bytes Cluster
    # Manager published rather than a normalized form of them.
    builder.setConfig(
        "security_controller.trust.sim_anchors_pem",
        request.security_controller_trust.sim_anchors_pem,
    )
    builder.setConfig("otel.operator_log_level", "INFO")
    opnet_operator_target = kubernetesIdentity.buildInClusterTarget(
        scheme=grpc_scheme,
        host=kubernetesIdentity.OPNET_CONTROLLER_SERVICE_HOST,
        port=kubernetesIdentity.OPNET_CONTROLLER_SERVICE_PORT,
        namespace=str(request.namespace),
    )
    opnet_substrate_node_target = kubernetesIdentity.buildInClusterTarget(
        scheme=grpc_scheme,
        host=kubernetesIdentity.OPNET_SUBSTRATE_NODE_SERVICE_HOST,
        port=kubernetesIdentity.OPNET_SUBSTRATE_NODE_SERVICE_PORT,
        namespace=str(request.namespace),
    )
    builder.setConfig("opnet.operator_target", opnet_operator_target)
    builder.setConfig("opnet.substrate.manager_target", f"{grpc_scheme}://opnet-substrate-manager:50061")
    builder.setConfig("opnet.substrate.node_target", f"{grpc_scheme}://opnet-substrate-node:50062")
    builder.setConfig("opnet.substrate.node_control_target", opnet_substrate_node_target)
    builder.setConfig("opnet.substrate.data_plane_target", opnet_substrate_node_target)
    builder.setConfig("opnet.substrate.raft_group_id", "opnet-substrate")
    builder.setConfig("opnet.substrate.quorum", shape.spec.opnet.quorum)
    builder.setConfig("LUMESOF_LOG_LEVEL", str(request.log_level))
    builder.setConfig("opnet.substrate.disk_type", str(request.substrate_disk_type))
    builder.setConfig("opnet.substrate.disk_size", str(request.substrate_disk_size))
    builder.setConfig("opnet.substrate.fsync", bool(request.substrate_fsync))
    builder.setConfig(
        "opnet.substrate.max_delivery_attempts", int(request.substrate_max_delivery_attempts)
    )
    builder.setConfig("flow_db.ha_profile", shape.spec.flowDb.profile)
    builder.setConfig("flow_db.wal_archive_uri", str(request.flow_db_wal_archive_uri))
    builder.setConfig("topology.region", str(request.topology_region))
    builder.setConfig("topology.requested_zones", tuple(request.topology_requested_zones))
    builder.setConfig("topology.resolved_zones", tuple(request.topology_resolved_zones))
    builder.setConfig("OPNET_MANAGER_TARGET", f"{grpc_scheme}://opnet-server:50053")
    builder.setConfig("EXECUTOR_CONTROL_TARGET", f"{grpc_scheme}://executor-control:50071")
    builder.setConfig("OPNET_SUBSTRATE_MANAGER_TARGET", f"{grpc_scheme}://opnet-substrate-manager:50061")
    builder.setConfig("OPNET_SUBSTRATE_NODE_TARGET", f"{grpc_scheme}://opnet-substrate-node:50062")
    builder.setConfig("OPNET_SUBSTRATE_RAFT_GROUP_ID", "opnet-substrate")
    builder.setConfig("OPNET_SUBSTRATE_QUORUM", shape.spec.opnet.quorum)
    _applyShapeResources(builder, shape=shape)
    # The shape's delivery lease (CLUSTER_SHAPES_DESIGN.md section 5), the
    # one source the runtime ConfigMap, the OpNet server, Flow Server and the
    # gateway's export read. A shape without one sets no key: the cluster gets
    # `DEFAULT_OPNET_DELIVERY_LEASE_MS`.
    delivery_lease_ms = shape.spec.opnet.timing.deliveryLeaseMillis()
    if delivery_lease_ms is not None:
        builder.setConfig(OPNET_DELIVERY_LEASE_MS_CONFIG_KEY, str(delivery_lease_ms))
    # The shape's reconnect attempt deadline, for the gateway's sync client on
    # every executor (the sidecar's copy is set below, for Kubernetes only). A
    # shape without one sets no key: the client keeps its default.
    shape_reconnect_deadline_ms = shape.spec.opnet.timing.reconnectAttemptDeadlineMillis()
    if shape_reconnect_deadline_ms is not None:
        builder.setConfig(
            OPNET_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY, str(shape_reconnect_deadline_ms)
        )
    builder.setConfig("executor.type", executor_type)
    # The sidecar key, override included, must be set before
    # `_applyKubernetesExecutorConfig`, which reads it.
    _applyImageConfig(builder, request=request, registry_base=registry_base)
    if executor_type == EXECUTOR_TYPE_KUBERNETES:
        _applyKubernetesExecutorConfig(builder, request=request, provider_id=provider_id)
        # The shape's sidecar reconnect attempt deadline (CLUSTER_SHAPES_DESIGN.md
        # section 5). A shape without one sets no key: the sidecar keeps its flag
        # default.
        reconnect_deadline_ms = shape.spec.opnet.timing.reconnectAttemptDeadlineMillis()
        if reconnect_deadline_ms is not None:
            builder.setConfig(
                kubernetesIdentity.SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY,
                str(reconnect_deadline_ms),
            )


def _applyImageConfig(
    builder: ClusterBuilder[Provider],
    *,
    request: MaterializeClusterManifestsRequest,
    registry_base: str,
) -> None:
    """Set every standard role's `images.*` key through `_bindShapeImages`."""
    image_tag = str(request.image_tag)
    release_mode = str(request.image_source) == IMAGE_SOURCE_RELEASE
    if release_mode and str(request.release_tag).strip():
        image_tag = str(request.release_tag).strip()
    bound = _bindShapeImages(
        requireShape(request.shape),
        registry_base=registry_base,
        image_tag=image_tag,
        overrides=dict(request.image_overrides),
        pinned=dict(request.pinned_digests),
        release_mode=release_mode,
        sidecar_alias=str(request.executor_sidecar_image),
    )
    builder.setConfig("images.source", str(request.image_source))
    builder.setConfig("images.release_tag", str(request.release_tag))
    for role, image in bound:
        builder.setConfig(role.config_key, image)


def _applyKubernetesExecutorConfig(
    builder: ClusterBuilder[Provider],
    *,
    request: MaterializeClusterManifestsRequest,
    provider_id: str,
) -> None:
    """Set the cluster settings the Kubernetes launch path reads.

    The key names come from the executor's concrete-values module rather than
    being written out here, for the same reason the export bundle reads them from
    there: the launch path has no fallback, so a key spelled differently on the
    two sides fails every Kubernetes job with FAILED_PRECONDITION.

    Operator resources are the shape's default operator resources, never a
    default invented here. Sidecar resources are left unset unless the cluster
    overrides them, so the executor applies the design's documented defaults and
    this renderer does not restate them.
    """
    # The bound `braftOpnetSidecar` image, and only it: `--executor-sidecar-image`
    # is already folded in as that role's override (`_bindShapeImages`), so a
    # literal in the shape is never replaced here.
    builder.setConfig(
        kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY, str(builder.config["images.braft_opnet_sidecar"])
    )
    _raw_runtime_class = str(request.executor_runtime_class).strip()
    if _raw_runtime_class.lower() == "none":
        runtime_class = ""
    elif _raw_runtime_class:
        runtime_class = _raw_runtime_class
    else:
        runtime_class = kubernetesExecutor.resolveOperatorRuntimeClass(provider_id=provider_id)
    builder.setConfig(kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY, runtime_class)
    # Provider placement (operator execution design §14.4): decided by the
    # provider, never by a caller, and read by Flow Server into every operator
    # workload.
    builder.setConfig(
        kubernetesIdentity.OPERATOR_NODE_CLASS_CONFIG_KEY,
        kubernetesExecutor.resolveOperatorNodeClass(provider_id=provider_id),
    )
    builder.setConfig(
        kubernetesIdentity.IDENTITY_ANTI_AFFINITY_CONFIG_KEY,
        kubernetesExecutor.resolveIdentityAntiAffinity(provider_id=provider_id),
    )

    # The shape's default operator resources, the same for every operator of
    # the cluster (CLUSTER_SHAPES_DESIGN.md section 6.3); node auto-provisioning
    # sizes operator nodes to the requests.
    operator_resources = requireShape(request.shape).spec.operators.defaultResources
    for config_key, value in (
        (kubernetesIdentity.OPERATOR_CPU_REQUEST_CONFIG_KEY, operator_resources.requests.cpu),
        (kubernetesIdentity.OPERATOR_MEMORY_REQUEST_CONFIG_KEY, operator_resources.requests.memory),
        (kubernetesIdentity.OPERATOR_CPU_LIMIT_CONFIG_KEY, operator_resources.limits.cpu),
        (kubernetesIdentity.OPERATOR_MEMORY_LIMIT_CONFIG_KEY, operator_resources.limits.memory),
    ):
        builder.setConfig(config_key, value)

    for config_key, value in (
        (
            kubernetesIdentity.SIDECAR_CPU_REQUEST_CONFIG_KEY,
            str(request.executor_sidecar_cpu_request).strip(),
        ),
        (
            kubernetesIdentity.SIDECAR_MEMORY_REQUEST_CONFIG_KEY,
            str(request.executor_sidecar_memory_request).strip(),
        ),
        (
            kubernetesIdentity.SIDECAR_CPU_LIMIT_CONFIG_KEY,
            str(request.executor_sidecar_cpu_limit).strip(),
        ),
        (
            kubernetesIdentity.SIDECAR_MEMORY_LIMIT_CONFIG_KEY,
            str(request.executor_sidecar_memory_limit).strip(),
        ),
    ):
        if value:
            builder.setConfig(config_key, value)

    # Optional debugging opt-in, validated here rather than at launch time: a
    # cluster rendered with a malformed verbosity value should fail while the
    # operator is still looking at the render, not per job much later.
    sidecar_vlog_level = str(request.executor_sidecar_vlog_level).strip()
    if sidecar_vlog_level:
        try:
            parsed_vlog_level = int(sidecar_vlog_level)
        except ValueError as exc:
            raise ValueError(
                "--executor-sidecar-vlog-level must be a non-negative integer; got "
                f"{sidecar_vlog_level!r}."
            ) from exc
        if parsed_vlog_level < 0:
            raise ValueError(
                "--executor-sidecar-vlog-level must be a non-negative integer; got "
                f"{sidecar_vlog_level!r}."
            )
        if parsed_vlog_level:
            builder.setConfig(
                kubernetesIdentity.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
                str(parsed_vlog_level),
            )

    operator_pod_range_name = str(request.executor_operator_pod_range_name).strip()
    if operator_pod_range_name:
        builder.setConfig(
            "executor.kubernetes.operator_pod_range_name", operator_pod_range_name
        )


def buildCluster(
    *,
    request: MaterializeClusterManifestsRequest,
) -> ClusterBuilder[Provider]:
    provider = buildProvider(
        profile=str(request.profile),
        stateful_storage_class=str(request.stateful_storage_class),
        ephemeral_substrate=bool(request.ephemeral_substrate),
    )
    executor_type = normalizeExecutorType(executor_type=str(request.executor_type))
    builder = ClusterBuilder(provider=provider)
    builder.setClusterMetadata(
        cluster_id=str(request.cluster_id),
        cluster_name=str(request.cluster_name),
        namespace=str(request.namespace),
    )
    applyDefaultConfig(builder, request=request)
    builder.addComponent(NamespaceComponent())
    builder.addComponent(ControlNamespaceNetworkPolicyComponent())
    builder.addComponent(RuntimeConfigComponent())
    shape = requireShape(request.shape)
    substrate_component = BraftOpnetSubstrateComponent(quorum_profile=shape.spec.opnet.quorum)
    builder.addComponent(substrate_component)
    # The CloudNativePG operator is a plan step only when the Flow DB profile
    # is `ha` and the provider declares it can host one (CLUSTER_SHAPES_DESIGN.md
    # §3.4); the `ha` flow-db waits for it. A `single` plan carries no operator
    # and no wait on its rollout.
    cnpg_operator_planned = (
        shape.spec.flowDb.profile == FLOW_DB_PROFILE_HA
        and CNPG_OPERATOR_CAPABILITY in provider.capabilities()
    )
    if cnpg_operator_planned:
        builder.addComponent(CnpgOperatorComponent())
    # A regional disk spans two zones, and the pod runs on control nodes; a
    # one-zone control pool cannot honour `durable`, so it is refused, never
    # weakened (CLUSTER_SHAPE_SCHEMA_DESIGN.md sections 4.4 and 9.3).
    if shape.spec.flowDb.profile == FLOW_DB_PROFILE_DURABLE and shape.spec.controlPool.zones < 2:
        raise ValueError(
            f"flow-db profile {FLOW_DB_PROFILE_DURABLE!r} needs a control pool in at least "
            f"two zones (a regional disk spans two); shape {shape.metadata.name} has "
            f"{shape.spec.controlPool.zones}"
        )
    builder.addComponent(
        FlowDbComponent(
            ha_profile=shape.spec.flowDb.profile,
            # Per replica (CLUSTER_SHAPE_SCHEMA_DESIGN.md section 4.5): the
            # shape's canonical `flowDb.storage.size`.
            storage_size=shape.spec.flowDb.storage.size,
            wal_archive_uri=str(request.flow_db_wal_archive_uri),
            cnpg_operator_planned=cnpg_operator_planned,
        )
    )
    builder.addComponent(FlowDbMigrationComponent())
    builder.addComponent(FlowDbBootstrapComponent())
    builder.addComponent(SecurityDbCreateComponent())
    builder.addComponent(SecurityDbMigrationComponent())
    # Every cluster gets a Security Controller, because every cluster has an
    # identity authority: `applyDefaultConfig` has already resolved
    # `sim_api.base_url` from the knob, pointing it either at the fake authority
    # rendered just below or at the managed frontend the caller named, and it
    # refused the request outright if neither was available. The decision is
    # logged because which of the two a cluster got is otherwise visible only by
    # reading the rendered argv.
    service_identity_authority = str(
        builder.config.get(
            "cluster.service_identity_authority", DEFAULT_SERVICE_IDENTITY_AUTHORITY
        )
    )
    logger.info(
        "cluster %s uses the %s service identity authority at %s",
        request.cluster_id,
        service_identity_authority,
        builder.config.get("sim_api.base_url", ""),
    )
    if service_identity_authority == SERVICE_IDENTITY_AUTHORITY_FAKE:
        builder.addComponent(FakeIdentityAuthorityComponent())
    builder.addComponent(
        SecurityControllerComponent(
            service_identity_authority=service_identity_authority
        )
    )
    if executor_type == EXECUTOR_TYPE_KUBERNETES:
        # The legacy operator namespace, where Flow Server places operator Pods
        # while no Security Controller is configured (Security Controller design
        # §8.3, "Transitional bypass"). Conditional on the opt-in like every
        # other operator resource, which is what makes rollback cheap: clearing
        # the opt-in and redeploying returns the rendered output to its
        # pre-opt-in shape with no manifest surgery. Both components are removed
        # by the PR that removes the bypass.
        builder.addComponent(
            KubernetesOperatorNamespaceComponent(control_namespace=str(request.namespace))
        )
        builder.addComponent(
            KubernetesOperatorExecutorComponent(control_namespace=str(request.namespace))
        )
    builder.addComponent(ConfigQueryExportBundleComponent())
    builder.addComponent(ConfigQueryServerComponent())
    builder.addComponent(OpnetServerComponent(substrate=substrate_component))
    builder.addComponent(ExecutorControlComponent(executor_type=executor_type))
    builder.addComponent(FlowServerComponent())
    # Its reusable-capability mode follows the same authority as the Security
    # Controller's: `fake` leaves the protected routes open (boundary design
    # section 10.2).
    builder.addComponent(
        ClusterApiGatewayComponent(service_identity_authority=service_identity_authority)
    )
    builder.addComponent(HpaComponent())
    return builder


def _configKeyForImage(key: str) -> str:
    image: ReleaseImage | MirroredImage
    try:
        image = releaseImageByKey(key)
    except KeyError:
        image = mirroredImageByKey(key)
    if image.config_key is None:
        raise RuntimeError(f"{image.key} has no config key; it is not rendered by a cluster")
    return image.config_key


def renderedImageRefs(
    *,
    request: MaterializeClusterManifestsRequest,
) -> tuple[tuple[str, str], ...]:
    """Each rendered image key and the ref it renders as, in table order.

    Read back from the config `applyDefaultConfig` builds the images with, so
    it is what the manifests carry.
    """
    builder = ClusterBuilder(provider=buildProvider(profile=str(request.profile)))
    _applyImageConfig(
        builder,
        request=request,
        registry_base=str(request.registry_base).strip()
        or resolveClusterOciRegistryBase(build=False),
    )
    return tuple(
        (key, str(builder.config.get(_configKeyForImage(key), "")))
        for key in renderedImageKeys()
    )


def materializeClusterManifests(
    *,
    request: MaterializeClusterManifestsRequest,
) -> MaterializedCluster:
    output_dir = Path(request.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    builder = buildCluster(request=request)
    return builder.materialize(output_dir=str(output_dir))
