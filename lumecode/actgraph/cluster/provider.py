from __future__ import annotations

from abc import ABC, abstractmethod

from lumecode.actgraph.cluster.models import BuildContext
from lumecode.actgraph.cluster.resource_model import K8sResource, ServiceExposure


class Provider(ABC):
    @abstractmethod
    def providerId(self) -> str:
        """Stable provider id."""

    @abstractmethod
    def capabilities(self) -> set[str]:
        """Capabilities this provider supports."""

    @abstractmethod
    def defaultServiceExposure(self, service_role: str) -> ServiceExposure:
        """Default service exposure policy for a workload role."""

    @abstractmethod
    def defaultStorageClass(self, workload_class: str) -> str | None:
        """Default storage class for a stateful workload class."""

    @abstractmethod
    def storageClassForDiskType(self, disk_type: str) -> str | None:
        """Storage class backing a logical disk type ("balanced" or "ssd").

        The logical name is provider-neutral: "balanced" is GCP pd-balanced and
        "ssd" is GCP pd-ssd. Returns None when the provider has no distinct
        class, in which case the cluster default applies.
        """

    def replicatedStorageClass(self) -> K8sResource | None:
        """A StorageClass whose volumes replicate across failure domains.

        The Flow DB's `durable` profile renders its claim on this class
        (CLUSTER_SHAPE_SCHEMA_DESIGN.md section 4.4). None, the default, means
        the provider has no replicated storage it can render, and `durable` is
        refused rather than weakened to an unreplicated volume.
        """
        return None

    @abstractmethod
    def defaultRequireTls(self) -> bool:
        """Default cluster-internal gRPC TLS policy for this provider."""

    @abstractmethod
    def applyResourcePolicy(
        self,
        *,
        component_id: str,
        resources: list[K8sResource],
        ctx: BuildContext,
    ) -> list[K8sResource]:
        """Apply provider-specific overlays/policy onto component resources."""
