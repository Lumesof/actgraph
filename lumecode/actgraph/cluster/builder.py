from __future__ import annotations

from typing import Generic, TypeVar

from lumecode.actgraph.cluster.component import Component
from lumecode.actgraph.cluster.errors import (
    ComponentDependencyCycleError,
    DuplicateComponentIdError,
    InvalidComponentDeployPolicyError,
    MissingComponentDependencyError,
    UnsupportedProviderCapabilityError,
)
from lumecode.actgraph.cluster.materializer import materializeCluster
from lumecode.actgraph.cluster.models import (
    BuildContext,
    ComponentDeployPolicy,
    ComponentWaitRule,
    MaterializedCluster,
)
from lumecode.actgraph.cluster.provider import Provider

ProviderT = TypeVar("ProviderT", bound=Provider)
_ALLOWED_WAIT_TYPES = frozenset(
    ("deployment_rollout", "statefulset_rollout", "job_complete", "service_available")
)


class ClusterBuilder(Generic[ProviderT]):
    def __init__(self, *, provider: ProviderT) -> None:
        self._provider = provider
        self._components: list[Component] = []
        self._component_by_id: dict[str, Component] = {}
        self._config: dict[str, object] = {}
        self._cluster_id = ""
        self._cluster_name = ""
        self._namespace = ""

    def addComponent(self, component: Component) -> "ClusterBuilder[ProviderT]":
        component_id = component.componentId().strip()
        if not component_id:
            raise ValueError("componentId must be non-empty.")
        if component_id in self._component_by_id:
            raise DuplicateComponentIdError(f"Duplicate component id: {component_id}")
        self._components.append(component)
        self._component_by_id[component_id] = component
        return self

    def setConfig(self, key: str, value: object) -> "ClusterBuilder[ProviderT]":
        cleaned_key = key.strip()
        if not cleaned_key:
            raise ValueError("config key must be non-empty.")
        self._config[cleaned_key] = value
        return self

    def setClusterMetadata(
        self,
        *,
        cluster_id: str,
        cluster_name: str,
        namespace: str,
    ) -> "ClusterBuilder[ProviderT]":
        self._cluster_id = cluster_id.strip()
        self._cluster_name = cluster_name.strip()
        self._namespace = namespace.strip()
        return self

    def materialize(self, *, output_dir: str) -> MaterializedCluster:
        ordered_components = self.resolveComponentOrder()
        self.validateComponentCapabilities(ordered_components)
        self.validateComponentDeployPolicies(ordered_components)
        ctx = BuildContext(
            provider=self._provider,
            cluster_id=self._cluster_id,
            cluster_name=self._cluster_name,
            namespace=self._namespace,
            config=dict(self._config),
        )
        return materializeCluster(
            ctx=ctx,
            output_dir=output_dir,
            ordered_components=ordered_components,
        )

    def resolveComponentOrder(self) -> tuple[Component, ...]:
        visiting: set[str] = set()
        visited: set[str] = set()
        ordered_ids: list[str] = []

        def visit(component_id: str, path: tuple[str, ...]) -> None:
            if component_id in visited:
                return
            if component_id in visiting:
                cycle = " -> ".join(path + (component_id,))
                raise ComponentDependencyCycleError(f"Dependency cycle detected: {cycle}")

            component = self._component_by_id.get(component_id)
            if component is None:
                raise MissingComponentDependencyError(
                    f"Missing dependency '{component_id}' referenced by component graph."
                )

            visiting.add(component_id)
            next_path = path + (component_id,)
            for dependency_id in component.dependencies():
                cleaned_dependency_id = dependency_id.strip()
                if not cleaned_dependency_id:
                    continue
                if cleaned_dependency_id not in self._component_by_id:
                    raise MissingComponentDependencyError(
                        f"Component '{component_id}' requires missing dependency '{cleaned_dependency_id}'."
                    )
                visit(cleaned_dependency_id, next_path)
            visiting.remove(component_id)
            visited.add(component_id)
            ordered_ids.append(component_id)

        for component in self._components:
            visit(component.componentId(), ())

        return tuple(self._component_by_id[component_id] for component_id in ordered_ids)

    def validateComponentCapabilities(self, ordered_components: tuple[Component, ...]) -> None:
        provider_capabilities = self._provider.capabilities()
        for component in ordered_components:
            component_id = component.componentId()
            for capability in component.requiredCapabilities():
                cleaned_capability = capability.strip()
                if not cleaned_capability:
                    continue
                if cleaned_capability not in provider_capabilities:
                    raise UnsupportedProviderCapabilityError(
                        f"Component '{component_id}' requires unsupported capability '{cleaned_capability}' "
                        f"for provider '{self._provider.providerId()}'."
                    )

    def validateComponentDeployPolicies(self, ordered_components: tuple[Component, ...]) -> None:
        for component in ordered_components:
            component_id = component.componentId()
            deploy_policy = self._resolveComponentDeployPolicy(component)

            stabilization_seconds = int(deploy_policy.stabilization_seconds)
            if stabilization_seconds < 0:
                raise InvalidComponentDeployPolicyError(
                    f"Component '{component_id}' has invalid stabilization_seconds={stabilization_seconds}; "
                    "expected >= 0."
                )

            for wait_rule in deploy_policy.wait_rules:
                self._validateWaitRule(component_id=component_id, wait_rule=wait_rule)

    def _resolveComponentDeployPolicy(self, component: Component) -> ComponentDeployPolicy:
        deploy_policy_method = getattr(component, "deployPolicy", None)
        if deploy_policy_method is None:
            return ComponentDeployPolicy()
        if not callable(deploy_policy_method):
            raise InvalidComponentDeployPolicyError(
                f"Component '{component.componentId()}' deployPolicy is not callable."
            )

        deploy_policy = deploy_policy_method()
        if deploy_policy is None:
            return ComponentDeployPolicy()
        if not isinstance(deploy_policy, ComponentDeployPolicy):
            raise InvalidComponentDeployPolicyError(
                f"Component '{component.componentId()}' deployPolicy must return ComponentDeployPolicy."
            )
        return deploy_policy

    def _validateWaitRule(self, *, component_id: str, wait_rule: ComponentWaitRule) -> None:
        wait_type = wait_rule.wait_type.strip()
        if not wait_type:
            raise InvalidComponentDeployPolicyError(
                f"Component '{component_id}' has wait rule with empty wait_type."
            )
        if wait_type not in _ALLOWED_WAIT_TYPES:
            raise InvalidComponentDeployPolicyError(
                f"Component '{component_id}' has unsupported wait_type '{wait_type}'. "
                f"Allowed: {sorted(_ALLOWED_WAIT_TYPES)}."
            )

        resource_kind = wait_rule.resource_kind.strip()
        if not resource_kind:
            raise InvalidComponentDeployPolicyError(
                f"Component '{component_id}' has wait rule with empty resource_kind."
            )

        resource_name = wait_rule.resource_name.strip()
        if not resource_name:
            raise InvalidComponentDeployPolicyError(
                f"Component '{component_id}' has wait rule with empty resource_name."
            )

        timeout_seconds = int(wait_rule.timeout_seconds)
        if timeout_seconds <= 0:
            raise InvalidComponentDeployPolicyError(
                f"Component '{component_id}' has non-positive timeout_seconds={timeout_seconds}."
            )

    @property
    def provider(self) -> ProviderT:
        return self._provider

    @property
    def components(self) -> tuple[Component, ...]:
        return tuple(self._components)

    @property
    def config(self) -> dict[str, object]:
        return dict(self._config)
