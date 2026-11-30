class ClusterManifestBuilderError(Exception):
    """Base error for cluster manifest builder failures."""


class DuplicateComponentIdError(ClusterManifestBuilderError):
    """Raised when two components share the same component id."""


class ComponentDependencyError(ClusterManifestBuilderError):
    """Base error for component dependency graph validation failures."""


class MissingComponentDependencyError(ComponentDependencyError):
    """Raised when a component depends on a missing component id."""


class ComponentDependencyCycleError(ComponentDependencyError):
    """Raised when the dependency graph contains a cycle."""


class UnsupportedProviderCapabilityError(ClusterManifestBuilderError):
    """Raised when a component requires a capability the provider does not support."""


class ComponentDeployPolicyError(ClusterManifestBuilderError):
    """Base error for component deploy-policy validation failures."""


class InvalidComponentDeployPolicyError(ComponentDeployPolicyError):
    """Raised when a component deploy policy is malformed."""


class ConfigExportValidationError(ClusterManifestBuilderError):
    """Base error for config export validation failures."""


class DuplicateConfigExportKeyError(ConfigExportValidationError):
    """Raised when multiple components export the same config key."""


class MissingRequiredConfigExportKeyError(ConfigExportValidationError):
    """Raised when required config export keys are absent."""


class NodePortAllocationError(ClusterManifestBuilderError):
    """Raised when generated NodePort allocations collide."""


class MaterializationNotImplementedError(ClusterManifestBuilderError):
    """Raised while materialization pipeline is still scaffolding-only."""
