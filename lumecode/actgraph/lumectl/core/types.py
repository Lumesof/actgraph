from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from lumecode.actgraph.lumectl.core.gateway_tunnel import GatewayTunnelTarget


@dataclass(frozen=True)
class ProfileConfig:
    name: str
    namespace: str
    kubeContext: str
    clusterId: str
    executorControlTarget: str
    localManifestPath: str
    # Which identity authority the target cluster was deployed with (Security
    # Controller design §8.7). It travels on the profile beside the service
    # targets because it is the same kind of value: a property of the cluster
    # this invocation is pointed at, resolved once so every command sees one
    # answer. The default matches the cluster framework's own knob default and
    # `CAPABILITY_AUTHORITY_FAKE`; `profiles.resolveRuntimeConfig` is where the
    # two are actually reconciled. Spelled here rather than imported so this
    # module stays free of the submit path's dependencies.
    serviceIdentityAuthority: str = "fake"
    # The cluster API base URL every `jobs` command and `requests submit-sync`
    # talk to (managed cluster API boundary design §14): the
    # only way lumectl reaches a cluster's jobs. Empty when none was given;
    # `core/cluster_api_client.py` refuses that, naming the flag.
    clusterApiUrl: str = ""
    # The retired direct-target flags (`--target`, `--flow-server`,
    # `--config-service`) this invocation passed, by flag name. They no longer
    # derive any target; a jobs command given one is refused, naming
    # `--cluster-api-url`, rather than silently ignoring it.
    retiredTargetFlags: tuple[str, ...] = ()
    # The cluster `--cluster` resolved to, as `<provider>:<name>`, for what a
    # command tells the user (`jobs submit`); empty without `--cluster`.
    clusterLabel: str = ""
    # A direct cluster `--cluster` resolved to with no URL flag or variable:
    # its gateway's kube context and namespace, which every cluster API
    # command forwards a local port to for as long as it runs
    # (`core/gateway_tunnel.py`). `clusterApiUrl` is then empty. None
    # otherwise.
    gatewayTunnel: "GatewayTunnelTarget | None" = None
    images: dict[str, str] = field(default_factory=dict)
    toolOverrides: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RuntimeConfig:
    profile: ProfileConfig
    output: str
    # The SDK `Client`'s `capability_token_provider` for the profile's
    # cluster: a `ClusterCapabilitySource` (`jobs/cluster_capability.py`)
    # when its authority is not `fake`, else None, so nothing is sent.
    # `profiles.resolveRuntimeConfig` decides; `core/cluster_api_client.py`
    # passes it to every `Client` it builds.
    capabilityTokenProvider: Callable[[str], Awaitable[str | None]] | None = None


@dataclass(frozen=True)
class CommandResponse:
    command: str
    success: bool
    message: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class RawOutput:
    """A command result printed verbatim to stdout.

    It bypasses the renderer and the `--output` mode: `runCli` writes `text`
    and nothing else, no added newline and no status line.
    """

    text: str
