from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path

from lumecode.actgraph.cluster.component import Component
from lumecode.actgraph.cluster.errors import (
    DuplicateConfigExportKeyError,
    MissingRequiredConfigExportKeyError,
)
from lumecode.actgraph.cluster.models import (
    BuildContext,
    ComponentDeployPolicy,
    ExportEntry,
    MaterializedCluster,
    MaterializedComponent,
    MaterializedFile,
)
from lumecode.actgraph.cluster.resource_model import K8sResource

_RESOURCE_CATEGORY_BY_KIND: dict[str, int] = {
    "namespace": 0,
    # Upstream release manifests (the CloudNativePG operator's) order CRDs and
    # cluster RBAC ahead of the Deployment that needs them, and the admission
    # webhook configurations after the Deployment and Service that serve them;
    # a component's manifest keeps that order.
    "customresourcedefinition": 5,
    "serviceaccount": 10,
    "clusterrole": 12,
    "clusterrolebinding": 14,
    "configmap": 20,
    "secret": 20,
    # Before the claims (and StatefulSet claim templates) that name it.
    "storageclass": 25,
    "persistentvolumeclaim": 30,
    "service": 40,
    "deployment": 50,
    "statefulset": 50,
    "mutatingwebhookconfiguration": 55,
    "validatingwebhookconfiguration": 55,
    "job": 60,
    "horizontalpodautoscaler": 70,
}

_REQUIRED_EXPORT_KEYS = (
    "cluster.id",
    "cluster.config_service.url",
)


def materializeCluster(
    *,
    ctx: BuildContext,
    output_dir: str,
    ordered_components: tuple[Component, ...],
) -> MaterializedCluster:
    output_path = Path(output_dir)
    manifests_path = output_path / "manifests"
    manifests_path.mkdir(parents=True, exist_ok=True)

    all_resources: list[K8sResource] = []
    all_exports: list[ExportEntry] = []
    component_resource_counts: dict[str, int] = {}
    component_export_counts: dict[str, int] = {}
    component_ids: set[str] = set()
    component_resources: dict[str, tuple[K8sResource, ...]] = {}
    component_deploy_policies: dict[str, ComponentDeployPolicy] = {}
    ordered_component_ids = tuple(component.componentId() for component in ordered_components)

    for component in ordered_components:
        component_id = component.componentId()
        component_ids.add(component_id)
        base_resources = list(component.buildResources(ctx))
        resources = ctx.provider.applyResourcePolicy(
            component_id=component_id,
            resources=base_resources,
            ctx=ctx,
        )
        component_resources[component_id] = tuple(sorted(resources, key=_resourceSortKey))
        component_resource_counts[component_id] = len(resources)
        component_deploy_policies[component_id] = _resolveComponentDeployPolicy(component)
        exports = list(component.buildConfigExports(ctx))
        component_export_counts[component_id] = len(exports)
        all_resources.extend(resources)
        all_exports.extend(exports)

    ordered_exports = _validateAndOrderExports(all_exports)
    if ordered_exports:
        _validateRequiredExportKeys(ordered_exports)
        registry_resource = _buildRegistryConfigMap(ctx=ctx, exports=ordered_exports)
        all_resources.append(registry_resource)
        generated_export_owner = _resolveGeneratedExportOwner(component_ids)
        _appendGeneratedResourceToComponent(
            component_resources=component_resources,
            component_resource_counts=component_resource_counts,
            owner_component_id=generated_export_owner,
            resource=registry_resource,
        )
        if "config-query-export-bundle" in component_ids:
            manifest_bundle_resource = _buildManifestBundleConfigMap(
                ctx=ctx,
                registry_resource=registry_resource,
            )
            all_resources.append(manifest_bundle_resource)
            _appendGeneratedResourceToComponent(
                component_resources=component_resources,
                component_resource_counts=component_resource_counts,
                owner_component_id=generated_export_owner,
                resource=manifest_bundle_resource,
            )

    component_summaries = tuple(
        MaterializedComponent(
            component_id=component_id,
            resource_count=component_resource_counts.get(component_id, 0),
            export_count=component_export_counts.get(component_id, 0),
        )
        for component_id in ordered_component_ids
    )

    ordered_resources = tuple(sorted(all_resources, key=_resourceSortKey))
    files: list[MaterializedFile] = []
    files.extend(_writeSplitManifests(manifests_path=manifests_path, resources=ordered_resources))
    if _shouldEmitMergedBundle(ctx):
        files.append(_writeMergedManifest(manifests_path=manifests_path, resources=ordered_resources))
    component_manifest_files, component_manifest_paths = _writeComponentManifests(
        manifests_path=manifests_path,
        ordered_component_ids=ordered_component_ids,
        component_resources=component_resources,
    )
    files.extend(component_manifest_files)
    deployment_plan_file = _writeDeploymentPlan(
        output_path=output_path,
        provider_id=ctx.provider.providerId(),
        ordered_components=ordered_components,
        component_deploy_policies=component_deploy_policies,
        component_manifest_paths=component_manifest_paths,
    )
    files.append(deployment_plan_file)

    manifest_file = _writeMaterializationManifest(
        output_path=output_path,
        provider_id=ctx.provider.providerId(),
        component_summaries=component_summaries,
        resource_files=tuple(files),
        resource_count=len(ordered_resources),
        export_count=len(all_exports),
        deployment_plan_file=deployment_plan_file,
        deployment_step_count=len(ordered_component_ids),
    )
    files.append(manifest_file)

    return MaterializedCluster(
        provider_id=ctx.provider.providerId(),
        output_dir=str(output_path),
        files=tuple(files),
        components=component_summaries,
        resources=ordered_resources,
        exports=ordered_exports,
    )


def _resolveGeneratedExportOwner(component_ids: set[str]) -> str | None:
    if "config-query-export-bundle" in component_ids:
        return "config-query-export-bundle"
    if "runtime-config" in component_ids:
        return "runtime-config"
    return None


def _appendGeneratedResourceToComponent(
    *,
    component_resources: dict[str, tuple[K8sResource, ...]],
    component_resource_counts: dict[str, int],
    owner_component_id: str | None,
    resource: K8sResource,
) -> None:
    if owner_component_id is None:
        return
    existing = list(component_resources.get(owner_component_id, ()))
    existing.append(resource)
    component_resources[owner_component_id] = tuple(sorted(existing, key=_resourceSortKey))
    component_resource_counts[owner_component_id] = component_resource_counts.get(owner_component_id, 0) + 1


def _resolveComponentDeployPolicy(component: Component) -> ComponentDeployPolicy:
    deploy_policy_method = getattr(component, "deployPolicy", None)
    if deploy_policy_method is None:
        return ComponentDeployPolicy()
    if not callable(deploy_policy_method):
        raise TypeError(f"Component '{component.componentId()}' deployPolicy is not callable.")
    deploy_policy = deploy_policy_method()
    if deploy_policy is None:
        return ComponentDeployPolicy()
    if not isinstance(deploy_policy, ComponentDeployPolicy):
        raise TypeError(
            f"Component '{component.componentId()}' deployPolicy returned {type(deploy_policy).__name__}, "
            "expected ComponentDeployPolicy."
        )
    return deploy_policy


def _validateAndOrderExports(exports: list[ExportEntry]) -> tuple[ExportEntry, ...]:
    ordered_exports = tuple(sorted(exports, key=lambda entry: entry.key))
    key_to_owner: dict[str, str] = {}
    for entry in ordered_exports:
        existing_owner = key_to_owner.get(entry.key)
        if existing_owner is not None:
            raise DuplicateConfigExportKeyError(
                f"Duplicate export key '{entry.key}' from components '{existing_owner}' and '{entry.owner_component}'."
            )
        key_to_owner[entry.key] = entry.owner_component
    return ordered_exports


def _validateRequiredExportKeys(exports: tuple[ExportEntry, ...]) -> None:
    available_keys = {entry.key for entry in exports}
    missing_keys = sorted(set(_REQUIRED_EXPORT_KEYS) - available_keys)
    if missing_keys:
        raise MissingRequiredConfigExportKeyError(
            f"Missing required exported keys: {', '.join(missing_keys)}"
        )


def _buildRegistryConfigMap(*, ctx: BuildContext, exports: tuple[ExportEntry, ...]) -> K8sResource:
    metadata: dict[str, object] = {"name": "cluster-config-export-registry"}
    if ctx.namespace:
        metadata["namespace"] = ctx.namespace
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": metadata,
        "data": {
            "registry.yaml": _renderRegistryPayload(exports),
        },
    }


def _buildManifestBundleConfigMap(*, ctx: BuildContext, registry_resource: K8sResource) -> K8sResource:
    metadata: dict[str, object] = {"name": "config-query-server-manifest-bundle"}
    if ctx.namespace:
        metadata["namespace"] = ctx.namespace
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": metadata,
        "data": {
            "manifest-bundle.yaml": _renderResources([registry_resource]),
        },
    }


def _resourceSortKey(resource: K8sResource) -> tuple[object, ...]:
    kind = str(resource.get("kind", "")).strip().lower()
    metadata = resource.get("metadata", {})
    namespace = _metadataValue(metadata=metadata, key="namespace")
    name = _metadataValue(metadata=metadata, key="name")
    api_version = str(resource.get("apiVersion", "")).strip()
    category = _RESOURCE_CATEGORY_BY_KIND.get(kind, 100)
    canonical = json.dumps(resource, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return (category, kind, namespace, name, api_version, canonical)


def _metadataValue(*, metadata: object, key: str) -> str:
    if not isinstance(metadata, dict):
        return ""
    value = metadata.get(key, "")
    if value is None:
        return ""
    return str(value).strip()


def _writeSplitManifests(
    *,
    manifests_path: Path,
    resources: tuple[K8sResource, ...],
) -> tuple[MaterializedFile, ...]:
    grouped_resources: dict[str, list[K8sResource]] = defaultdict(list)
    for resource in resources:
        grouped_resources[_kindFileKey(resource)].append(resource)

    files: list[MaterializedFile] = []
    for kind_key in sorted(grouped_resources):
        relative_path = f"manifests/{kind_key}.yaml"
        content = _renderResources(grouped_resources[kind_key])
        files.append(_writeFile(path=manifests_path / f"{kind_key}.yaml", relative_path=relative_path, content=content, resource_count=len(grouped_resources[kind_key])))
    return tuple(files)


def _kindFileKey(resource: K8sResource) -> str:
    kind = str(resource.get("kind", "")).strip().lower()
    cleaned = re.sub(r"[^a-z0-9]+", "-", kind).strip("-")
    return cleaned or "unknown"


def _writeMergedManifest(
    *,
    manifests_path: Path,
    resources: tuple[K8sResource, ...],
) -> MaterializedFile:
    relative_path = "manifests/all-resources.yaml"
    content = _renderResources(list(resources))
    return _writeFile(
        path=manifests_path / "all-resources.yaml",
        relative_path=relative_path,
        content=content,
        resource_count=len(resources),
    )


def _writeComponentManifests(
    *,
    manifests_path: Path,
    ordered_component_ids: tuple[str, ...],
    component_resources: dict[str, tuple[K8sResource, ...]],
) -> tuple[tuple[MaterializedFile, ...], dict[str, str]]:
    components_path = manifests_path / "components"
    components_path.mkdir(parents=True, exist_ok=True)

    files: list[MaterializedFile] = []
    manifest_paths: dict[str, str] = {}
    for component_id in ordered_component_ids:
        file_stem = _sanitizeComponentIdForFile(component_id)
        relative_path = f"manifests/components/{file_stem}.yaml"
        resources = list(component_resources.get(component_id, ()))
        files.append(
            _writeFile(
                path=components_path / f"{file_stem}.yaml",
                relative_path=relative_path,
                content=_renderResources(resources),
                resource_count=len(resources),
            )
        )
        manifest_paths[component_id] = relative_path
    return tuple(files), manifest_paths


def _sanitizeComponentIdForFile(component_id: str) -> str:
    cleaned = re.sub(r"[^a-z0-9._-]+", "-", component_id.strip().lower()).strip("-")
    return cleaned or "component"


def _writeDeploymentPlan(
    *,
    output_path: Path,
    provider_id: str,
    ordered_components: tuple[Component, ...],
    component_deploy_policies: dict[str, ComponentDeployPolicy],
    component_manifest_paths: dict[str, str],
) -> MaterializedFile:
    steps: list[dict[str, object]] = []
    for step_index, component in enumerate(ordered_components, start=1):
        component_id = component.componentId()
        deploy_policy = component_deploy_policies.get(component_id, ComponentDeployPolicy())
        dependencies = [dependency.strip() for dependency in component.dependencies() if dependency.strip()]
        wait_rules: list[dict[str, object]] = []
        for wait_rule in deploy_policy.wait_rules:
            wait_rules.append(
                {
                    "wait_type": wait_rule.wait_type.strip(),
                    "resource_kind": wait_rule.resource_kind.strip(),
                    "resource_name": wait_rule.resource_name.strip(),
                    "resource_namespace": wait_rule.resource_namespace.strip(),
                    "timeout_seconds": int(wait_rule.timeout_seconds),
                }
            )
        steps.append(
            {
                "step_index": step_index,
                "component_id": component_id,
                "dependencies": dependencies,
                "manifest_path": component_manifest_paths[component_id],
                "namespace": deploy_policy.namespace.strip(),
                "wait_rules": wait_rules,
                "stabilization_seconds": int(deploy_policy.stabilization_seconds),
                "server_side_apply": bool(deploy_policy.server_side_apply),
            }
        )

    content = f"{json.dumps({'provider_id': provider_id, 'steps': steps}, indent=2, sort_keys=True)}\n"
    return _writeFile(
        path=output_path / "deployment_plan.json",
        relative_path="deployment_plan.json",
        content=content,
        resource_count=0,
    )


def _renderResources(resources: list[K8sResource]) -> str:
    if not resources:
        return ""
    docs: list[str] = []
    for resource in resources:
        docs.append("\n".join(_renderYamlLines(value=resource, indent=0)))
    return "\n---\n".join(docs) + "\n"


def _renderYamlLines(*, value: object, indent: int) -> list[str]:
    indent_prefix = " " * indent
    if isinstance(value, dict):
        if not value:
            return [f"{indent_prefix}{{}}"]
        lines: list[str] = []
        for key in sorted(value):
            item_value = value[key]
            if isinstance(item_value, (dict, list, tuple)):
                if item_value:
                    lines.append(f"{indent_prefix}{key}:")
                    lines.extend(_renderYamlLines(value=item_value, indent=indent + 2))
                else:
                    empty_value = "{}" if isinstance(item_value, dict) else "[]"
                    lines.append(f"{indent_prefix}{key}: {empty_value}")
            else:
                lines.append(f"{indent_prefix}{key}: {_yamlScalar(item_value)}")
        return lines

    if isinstance(value, (list, tuple)):
        if not value:
            return [f"{indent_prefix}[]"]
        lines = []
        for item in value:
            if isinstance(item, (dict, list, tuple)):
                if item:
                    lines.append(f"{indent_prefix}-")
                    lines.extend(_renderYamlLines(value=item, indent=indent + 2))
                else:
                    empty_value = "{}" if isinstance(item, dict) else "[]"
                    lines.append(f"{indent_prefix}- {empty_value}")
            else:
                lines.append(f"{indent_prefix}- {_yamlScalar(item)}")
        return lines

    return [f"{indent_prefix}{_yamlScalar(value)}"]


def _renderRegistryPayload(exports: tuple[ExportEntry, ...]) -> str:
    lines = ["exports:"]
    for entry in exports:
        lines.extend(
            [
                "  - key: " + _yamlScalar(entry.key),
                "    description: " + _yamlScalar(entry.description),
                "    owner_component: " + _yamlScalar(entry.owner_component),
                "    value_type: " + _yamlScalar(entry.value_type),
                "    visibility: " + _yamlScalar(entry.visibility),
                "    deprecated: " + _yamlScalar(entry.deprecated),
                "    deprecation_message: " + _yamlScalar(entry.deprecation_message),
                "    value: " + _yamlScalar(entry.value),
            ]
        )
    return "\n".join(lines) + "\n"


def _yamlScalar(value: object) -> str:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return json.dumps(value, ensure_ascii=True)
    return json.dumps(str(value), ensure_ascii=True)


def _writeMaterializationManifest(
    *,
    output_path: Path,
    provider_id: str,
    component_summaries: tuple[MaterializedComponent, ...],
    resource_files: tuple[MaterializedFile, ...],
    resource_count: int,
    export_count: int,
    deployment_plan_file: MaterializedFile,
    deployment_step_count: int,
) -> MaterializedFile:
    payload = {
        "provider_id": provider_id,
        "component_metadata": [
            {
                "component_id": component.component_id,
                "resource_count": component.resource_count,
                "export_count": component.export_count,
            }
            for component in component_summaries
        ],
        "resource_count": resource_count,
        "export_count": export_count,
        "files": [
            {
                "path": file.path,
                "sha256": file.sha256,
                "resource_count": file.resource_count,
                "bytes_written": file.bytes_written,
            }
            for file in resource_files
        ],
        "deployment_plan": {
            "path": deployment_plan_file.path,
            "sha256": deployment_plan_file.sha256,
            "bytes_written": deployment_plan_file.bytes_written,
            "step_count": deployment_step_count,
        },
    }
    content = f"{json.dumps(payload, indent=2, sort_keys=True)}\n"
    return _writeFile(
        path=output_path / "materialization_manifest.json",
        relative_path="materialization_manifest.json",
        content=content,
        resource_count=0,
    )


def _writeFile(*, path: Path, relative_path: str, content: str, resource_count: int) -> MaterializedFile:
    path.write_text(content, encoding="utf-8")
    content_bytes = content.encode("utf-8")
    return MaterializedFile(
        path=relative_path,
        resource_count=resource_count,
        sha256=_sha256(content_bytes),
        bytes_written=len(content_bytes),
    )


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _shouldEmitMergedBundle(ctx: BuildContext) -> bool:
    raw_value = ctx.config.get("materialize.emit_merged_bundle", ctx.config.get("emitMergedBundle", True))
    return bool(raw_value)
