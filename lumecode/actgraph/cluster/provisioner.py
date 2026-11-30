from __future__ import annotations

from abc import ABC, abstractmethod

from lumecode.actgraph.cluster.models import (
    ClusterRuntimeContext,
    ProvisionRequest,
    ProvisionResult,
)


class ClusterProvisioner(ABC):
    @abstractmethod
    def providerId(self) -> str:
        """Stable provider identity for orchestration."""

    @abstractmethod
    def provision(self, *, request: ProvisionRequest) -> ProvisionResult:
        """Create or reconcile provider-managed prerequisites."""

    @abstractmethod
    def teardown(self, *, request: ProvisionRequest) -> None:
        """Delete provider-managed resources for this request."""

    @abstractmethod
    def resolveRuntimeContext(self, *, request: ProvisionRequest) -> ClusterRuntimeContext:
        """Resolve the runtime context that deploy logic should use."""

    @abstractmethod
    def renderLaunchCommand(
        self,
        *,
        request: ProvisionRequest,
        context: ClusterRuntimeContext,
    ) -> str:
        """Render a provider-specific launch command summary."""

    @abstractmethod
    def prepareLaunchCommand(self, *, request: ProvisionRequest) -> str:
        """Resolve runtime details and render provider-specific launch guidance."""

    def preflightKubernetesExecutorOptIn(
        self,
        *,
        request: ProvisionRequest,
        resolved_region: str = "",
    ) -> None:
        """Reject a Kubernetes executor opt-in this provider cannot satisfy.

        Concrete and no-op by default rather than abstract: only providers with
        prerequisites that cannot be created on demand have anything to check,
        and both the provisioning and the deploy path call this unconditionally.
        Implementations must be read-only -- several prerequisites cannot be
        changed in place, so repairing one would mean replacing a node pool or
        recreating a cluster as a side effect of a flag.
        """
        _ = (request, resolved_region)
