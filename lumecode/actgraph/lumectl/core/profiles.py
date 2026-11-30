from __future__ import annotations

import os
from argparse import Namespace
from typing import TYPE_CHECKING

from lumecode.actgraph.cluster.models import CLUSTER_API_LOCAL_PORT
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.types import ProfileConfig, RuntimeConfig
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    CAPABILITY_AUTHORITY_FAKE,
)

if TYPE_CHECKING:
    from lumecode.actgraph.lumectl.core.cluster_manager_client import ClusterManagerAccess
    from lumecode.actgraph.lumectl.core.gateway_tunnel import GatewayTunnelTarget

DEFAULT_PROFILE_NAME = "local"
DEFAULT_NAMESPACE = "actgraph"
DEFAULT_KUBE_CONTEXT = "minikube"
DEFAULT_EXECUTOR_CONTROL_TARGET = "tcp://127.0.0.1:50071"
DEFAULT_MANIFEST_PATH = ""
DEFAULT_SERVICE_IDENTITY_AUTHORITY = CAPABILITY_AUTHORITY_FAKE
#: The environment variable a cluster API URL is read from when
#: `--cluster-api-url` is not given, named as lumectl's other `LUMECTL_*`
#: overrides are (`clusters/local.py`).
CLUSTER_API_URL_ENV_VAR = "LUMECTL_CLUSTER_API_URL"
#: The flags that used to name Flow Server and Config Query directly, by the
#: argparse destination each one sets. They are still parsed so that a stale
#: invocation is refused with a message naming `--cluster-api-url`.
RETIRED_TARGET_FLAGS = (
    ("target", "--target"),
    ("flow_server", "--flow-server"),
    ("config_service", "--config-service"),
)


def _buildDefaultProfile() -> ProfileConfig:
    return ProfileConfig(
        name=DEFAULT_PROFILE_NAME,
        namespace=DEFAULT_NAMESPACE,
        kubeContext=DEFAULT_KUBE_CONTEXT,
        # No default cluster: `jobs submit` names its cluster with `--cluster`,
        # or with `--cluster-id` beside `--cluster-api-url`.
        clusterId="",
        executorControlTarget=DEFAULT_EXECUTOR_CONTROL_TARGET,
        localManifestPath=DEFAULT_MANIFEST_PATH,
        serviceIdentityAuthority=DEFAULT_SERVICE_IDENTITY_AUTHORITY,
    )


def loadProfiles(*, filePath: str | None = None) -> dict[str, ProfileConfig]:
    del filePath
    return {DEFAULT_PROFILE_NAME: _buildDefaultProfile()}


def resolveRuntimeConfig(
    args: Namespace, *, clusterManager: "ClusterManagerAccess | None" = None
) -> RuntimeConfig:
    """The profile the command runs with; `--cluster` resolved through `clusterManager`.

    `clusterManager` defaults to `ClusterManagerAccess.fromArgs(args)`, the
    process's own; a test passes one pointed at its own Cluster Manager.
    """
    profile = _buildDefaultProfile()

    namespaceFlag = getattr(args, "namespace", None) or ""
    kubeContextFlag = getattr(args, "kube_context", None) or ""
    namespace = namespaceFlag or profile.namespace
    kubeContext = kubeContextFlag or profile.kubeContext
    clusterId = getattr(args, "cluster_id", None) or profile.clusterId

    # The flag wins over the environment. Neither is validated here: only the
    # commands that talk to the cluster API need one, and they say so
    # (`core/cluster_api_client.py`).
    clusterApiUrl = (
        str(getattr(args, "cluster_api_url", None) or "").strip()
        or os.environ.get(CLUSTER_API_URL_ENV_VAR, "").strip()
    )
    recordedAuthority = ""
    clusterLabel = ""
    gatewayTunnel = None
    selected = _selectedCluster(args, clusterManager=clusterManager)
    if selected is not None:
        # The record supplies what the flags otherwise would; the URL flag and
        # variable still override its URL. The fixed token is read later, by
        # the submit path, under this UUID.
        clusterId = selected.clusterUuid
        recordedAuthority = selected.serviceIdentityAuthority or ""
        clusterLabel = f"{selected.provider}:{selected.clusterName}"
        gatewayTunnel = (
            None if clusterApiUrl else _gatewayTunnelTarget(selected, clusterLabel=clusterLabel)
        )
        if gatewayTunnel is None:
            clusterApiUrl = clusterApiUrl or (selected.clusterApiUrl or "")
        # The kubectl commands that take `--cluster` (`jobs logs`) run against
        # the namespace and context a direct cluster was deployed into, which
        # need not be today's profile default; the flags still win. `clusters
        # local status|logs|port-forward` take no `--cluster`, so they never
        # reach this branch: for a cluster recorded in an older namespace they
        # need `--namespace`.
        if _isDirectCluster(selected):
            namespace = namespaceFlag or selected.namespace or profile.namespace
            kubeContext = kubeContextFlag or selected.kubeContext or profile.kubeContext
    # Recorded, never expanded: no command derives a Flow Server or Config
    # Query target any more (managed cluster API boundary design §14).
    retiredTargetFlags = tuple(
        flagName
        for destination, flagName in RETIRED_TARGET_FLAGS
        if str(getattr(args, destination, None) or "").strip()
    )

    # Which authority the cluster was deployed with is the cluster's own
    # decision, recorded in its `lumeflow-runtime-config` ConfigMap as
    # SERVICE_IDENTITY_AUTHORITY. Reading it back would put a kubectl call in
    # front of every submission, so it is a flag on the commands that need it
    # instead, defaulting to `fake` -- which is the cluster framework's default
    # too, so a local cluster needs nothing.
    serviceIdentityAuthority = (
        str(getattr(args, "service_identity_authority", "") or "").strip()
        or recordedAuthority
        or profile.serviceIdentityAuthority
    )

    localManifestPath = getattr(args, "manifest_path", None) or profile.localManifestPath

    resolvedProfile = ProfileConfig(
        name=profile.name,
        namespace=namespace,
        kubeContext=kubeContext,
        clusterId=clusterId,
        executorControlTarget=profile.executorControlTarget,
        localManifestPath=localManifestPath,
        serviceIdentityAuthority=serviceIdentityAuthority,
        clusterApiUrl=clusterApiUrl,
        retiredTargetFlags=retiredTargetFlags,
        clusterLabel=clusterLabel,
        gatewayTunnel=gatewayTunnel,
        images=dict(profile.images),
        toolOverrides=dict(profile.toolOverrides),
    )
    return RuntimeConfig(
        profile=resolvedProfile,
        output=getattr(args, "output", "text"),
        capabilityTokenProvider=_capabilityTokenProvider(args, resolvedProfile),
    )


#: What a direct cluster's record held as its cluster API URL: the local port
#: the post-deploy guidance told the user to forward the gateway to, never an
#: address of the cluster itself. Read as no URL, so the command forwards the
#: gateway on its own.
_GUIDANCE_FORWARD_URL = f"http://127.0.0.1:{CLUSTER_API_LOCAL_PORT}"


def _gatewayTunnelTarget(selected, *, clusterLabel: str) -> "GatewayTunnelTarget | None":
    """The gateway a direct cluster's commands forward to, or None when they use a URL.

    A managed (`lumesof`) cluster has a public URL and no tunnel. A direct
    record's URL is used as recorded unless it is empty or the guidance's
    forward port (`_GUIDANCE_FORWARD_URL`), which every `clusters create`
    recorded: then the command forwards a port of its own to the gateway
    (`core/gateway_tunnel.py`).
    """
    from lumecode.actgraph.local_state.local_state import ClusterRow
    from lumecode.actgraph.lumectl.core.gateway_tunnel import GatewayTunnelTarget

    if not isinstance(selected, ClusterRow):
        return None
    recorded = (selected.clusterApiUrl or "").strip().rstrip("/")
    if recorded and recorded != _GUIDANCE_FORWARD_URL:
        return None
    return GatewayTunnelTarget(
        kubeContext=selected.kubeContext or "",
        namespace=selected.namespace or "",
        clusterLabel=clusterLabel,
        provider=selected.provider,
    )


def _isDirectCluster(selected) -> bool:
    """Whether `selected` is a cluster this machine records, not a managed one."""
    from lumecode.actgraph.local_state.local_state import ClusterRow

    return isinstance(selected, ClusterRow)


def _capabilityTokenProvider(args: Namespace, profile: ProfileConfig):
    """The reusable cluster capability's source for a cluster that is not `fake`, else None.

    The same test `jobs submit` makes for its launch token: any authority but
    `fake` is a `lumesof` cluster, whose list, get, start, cancel, delete and
    pod health need the capability (boundary design §10.2). Nothing is minted
    until a request asks for it.
    """
    if (profile.serviceIdentityAuthority or "").strip().lower() == CAPABILITY_AUTHORITY_FAKE:
        return None
    # Imported here: only a `lumesof` cluster's commands need the mint path.
    from lumecode.actgraph.lumectl.jobs.cluster_capability import ClusterCapabilitySource

    return ClusterCapabilitySource(args, profile.clusterId)


#: The flags `--cluster` supplies, by argparse destination, which may not be
#: given beside it.
_CLUSTER_SUPPLIED_FLAGS = (
    ("cluster_id", "--cluster-id"),
    ("service_identity_authority", "--service-identity-authority"),
)


def _selectedCluster(args: Namespace, *, clusterManager: "ClusterManagerAccess | None" = None):
    """The record `--cluster`/`--provider` resolve to; None on a command without them or without `--cluster`.

    `clusters podhealth` takes the cluster as its `CLUSTER` positional, into
    the same `cluster` attribute; its messages name it so.

    Raises:
        LumeCliError: (`validation.error`) for `--cluster` beside a flag the
            record supplies, or `--provider` without `--cluster`; and whatever
            `resolveCluster` raises.
    """
    if not hasattr(args, "cluster"):
        return None
    # Imported here: the profile module is loaded by every command, and only
    # the ones that take `--cluster` read the local state.
    from lumecode.actgraph.lumectl.core.cluster_manager_client import ClusterManagerAccess
    from lumecode.actgraph.lumectl.core.cluster_resolution import (
        CLUSTER_FLAG,
        PROVIDER_FLAG,
        clusterSelectorName,
        clusterSelectorUsage,
        resolveCluster,
    )

    commandPath = str(getattr(args, "commandPath", "") or "lumectl")
    # `--cluster` on the jobs and requests commands, the `CLUSTER` positional
    # on `clusters podhealth`: each message names it as the command takes it.
    selectorName = clusterSelectorName(args)
    selector = getattr(args, "cluster", None)
    provider = getattr(args, "provider", None)
    if selector is None:
        if str(provider or "").strip():
            raise makeError(
                ErrorType.validation,
                f"{commandPath}: {PROVIDER_FLAG} narrows {selectorName}; pass "
                f"{clusterSelectorUsage(selectorName)} with it.",
                details={"flag": PROVIDER_FLAG},
            )
        return None
    for destination, flagName in _CLUSTER_SUPPLIED_FLAGS:
        if str(getattr(args, destination, None) or "").strip():
            raise makeError(
                ErrorType.validation,
                f"{commandPath}: {selectorName} and {flagName} cannot be given "
                f"together: the cluster {selectorName} names supplies its "
                f"{flagName[2:].replace('-', ' ')}.",
                details=(
                    {"flags": [CLUSTER_FLAG, flagName]}
                    if selectorName == CLUSTER_FLAG
                    else {"argument": selectorName, "flags": [flagName]}
                ),
            )
    # A `lumesof` match supplies its cluster API URL (the one Cluster Manager
    # returns, empty for a private cluster), UUID and the `lumesof` authority,
    # whose submit mints its capability token.
    return resolveCluster(
        selector=str(selector),
        provider=provider,
        command=commandPath,
        clusterManager=clusterManager or ClusterManagerAccess.fromArgs(args),
        selectorName=selectorName,
    )
