"""Parsing for the explicit export registry embedded in rendered manifests."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence

import yaml


REGISTRY_CONFIG_MAP_NAME = "cluster-config-export-registry"
REGISTRY_PAYLOAD_KEY = "registry.yaml"


class ExportRegistryError(ValueError):
    """Raised when the export registry cannot be parsed from the bundle."""


@dataclass(frozen=True)
class ExportRegistryEntry:
    key: str
    description: str
    owner_component: str
    value_type: str
    visibility: str
    deprecated: bool
    deprecation_message: str
    value: object


@dataclass(frozen=True)
class ExportRegistry:
    entries: tuple[ExportRegistryEntry, ...]


def parseExportRegistry(documents: Sequence[object]) -> ExportRegistry:
    registryDocuments = [
        document
        for document in documents
        if _isRegistryConfigMap(document)
    ]
    if not registryDocuments:
        raise ExportRegistryError(
            f"Manifest bundle is missing ConfigMap/{REGISTRY_CONFIG_MAP_NAME}."
        )
    if len(registryDocuments) > 1:
        raise ExportRegistryError(
            f"Manifest bundle contains multiple ConfigMap/{REGISTRY_CONFIG_MAP_NAME} objects."
        )

    data = registryDocuments[0]["data"]
    if not isinstance(data, Mapping):
        raise ExportRegistryError(
            f"ConfigMap/{REGISTRY_CONFIG_MAP_NAME} must contain a mapping in data."
        )
    payload = data.get(REGISTRY_PAYLOAD_KEY)
    if not isinstance(payload, str) or not payload.strip():
        raise ExportRegistryError(
            f"ConfigMap/{REGISTRY_CONFIG_MAP_NAME} must contain non-empty data.{REGISTRY_PAYLOAD_KEY}."
        )
    strippedPayload = payload.lstrip()
    if strippedPayload.startswith("{") or strippedPayload.startswith("["):
        raise ExportRegistryError("Registry payload must be YAML. JSON payloads are not supported.")

    try:
        parsedPayload = yaml.safe_load(payload)
    except yaml.YAMLError as exc:
        raise ExportRegistryError(f"Failed to parse registry payload YAML: {exc}") from exc

    if not isinstance(parsedPayload, Mapping):
        raise ExportRegistryError("Registry payload must be a YAML mapping.")
    rawEntries = parsedPayload.get("exports")
    if not isinstance(rawEntries, list):
        raise ExportRegistryError("Registry payload must define exports as a YAML list.")

    entries: list[ExportRegistryEntry] = []
    for index, rawEntry in enumerate(rawEntries):
        if not isinstance(rawEntry, Mapping):
            raise ExportRegistryError(f"Registry entry at index {index} must be a YAML mapping.")
        entries.append(
            ExportRegistryEntry(
                key=_requireStringField(rawEntry, "key", index),
                description=_requireStringField(rawEntry, "description", index),
                owner_component=_requireStringField(rawEntry, "owner_component", index),
                value_type=_requireStringField(rawEntry, "value_type", index),
                visibility=_requireStringField(rawEntry, "visibility", index),
                deprecated=_requireBoolField(rawEntry, "deprecated", index, default=False),
                deprecation_message=_requireStringField(
                    rawEntry,
                    "deprecation_message",
                    index,
                    default="",
                ),
                value=rawEntry.get("value"),
            )
        )
    return ExportRegistry(entries=tuple(entries))


def _isRegistryConfigMap(document: object) -> bool:
    if not isinstance(document, Mapping):
        return False
    if document.get("kind") != "ConfigMap":
        return False
    metadata = document.get("metadata")
    if not isinstance(metadata, Mapping):
        return False
    return metadata.get("name") == REGISTRY_CONFIG_MAP_NAME


def _requireStringField(
    rawEntry: Mapping[str, object],
    fieldName: str,
    entryIndex: int,
    *,
    default: str | None = None,
) -> str:
    if fieldName not in rawEntry:
        if default is not None:
            return default
        raise ExportRegistryError(
            f"Registry entry at index {entryIndex} is missing required field {fieldName!r}."
        )
    value = rawEntry[fieldName]
    if not isinstance(value, str):
        raise ExportRegistryError(
            f"Registry entry at index {entryIndex} field {fieldName!r} must be a string."
        )
    return value


def _requireBoolField(
    rawEntry: Mapping[str, object],
    fieldName: str,
    entryIndex: int,
    *,
    default: bool | None = None,
) -> bool:
    if fieldName not in rawEntry:
        if default is not None:
            return default
        raise ExportRegistryError(
            f"Registry entry at index {entryIndex} is missing required field {fieldName!r}."
        )
    value = rawEntry[fieldName]
    if not isinstance(value, bool):
        raise ExportRegistryError(
            f"Registry entry at index {entryIndex} field {fieldName!r} must be a bool."
        )
    return value
