from __future__ import annotations

from typing import Protocol

from lumecode.actgraph.cluster.models import (
    BuildContext,
    ComponentDeployPolicy,
    ExportEntry,
    TlsServerRequirement,
)
from lumecode.actgraph.cluster.resource_model import K8sResource


class Component(Protocol):
    def componentId(self) -> str:
        """Stable component identity."""

    def dependencies(self) -> tuple[str, ...]:
        """Component ids that must be materialized first."""
        return ()

    def requiredCapabilities(self) -> tuple[str, ...]:
        """Provider capabilities required by this component."""
        return ()

    def deployPolicy(self) -> ComponentDeployPolicy:
        """Deploy-time policy (waits/stabilization) for this component."""
        return ComponentDeployPolicy()

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        """Build base Kubernetes resources for this component."""

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        """Build config-query export records for this component."""
        return []

    def tlsServerRequirements(self, ctx: BuildContext) -> tuple[TlsServerRequirement, ...]:
        """Declare deploy-time TLS server identities for this component."""
        return ()
