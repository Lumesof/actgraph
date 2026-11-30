"""Validation and snapshot derivation for exported cluster config."""

from __future__ import annotations

import uuid
from pathlib import Path

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.config_query_server.export_registry import (
    ExportRegistry,
    ExportRegistryEntry,
    parseExportRegistry,
)
from lumecode.actgraph.runtime.v1.config_query_server.manifest_bundle_loader import loadManifestBundle
from lumecode.actgraph.runtime.v1.config_query_server.snapshot import (
    ConfigKeyMetadata,
    ConfigKeyRecord,
    ConfigListValue,
    ConfigObjectValue,
    ConfigSnapshot,
    ConfigValue,
    normalizeConfigValue,
)


REQUIRED_EXPORT_KEYS = (
    "cluster.id",
    "cluster.config_service.url",
)
SUPPORTED_VALUE_TYPES = frozenset(("string", "number", "bool", "list", "object"))
_VALID_LOG_LEVELS = frozenset(
    (
        "CRITICAL",
        "FATAL",
        "ERROR",
        "WARNING",
        "WARN",
        "INFO",
        "DEBUG",
    )
)
# The cluster-wide executor modes. "kubernetes" is the only one, and it is
# validated rather than assumed because the registry this snapshot is built from
# is the *whole* cluster configuration: a rejected entry does not degrade one
# key, it fails snapshot construction and leaves the config service unable to
# serve any key at all. On a Kubernetes cluster that is every operator launch,
# because the launch path reads its required settings through this service.
_VALID_EXECUTOR_TYPES = frozenset(("kubernetes",))


class SnapshotBuilderError(ValueError):
    """Raised when the manifest-backed export registry is invalid."""


def buildSnapshotFromManifestBundle(bundlePath: str | Path) -> ConfigSnapshot:
    return buildSnapshotFromRegistry(
        parseExportRegistry(loadManifestBundle(bundlePath))
    )


def buildSnapshotFromRegistry(registry: ExportRegistry) -> ConfigSnapshot:
    recordsByKey: dict[str, ConfigKeyRecord] = {}
    for entry in registry.entries:
        normalizedValue = _validateEntry(entry)
        record = ConfigKeyRecord(
            key=entry.key,
            value=normalizedValue,
            metadata=ConfigKeyMetadata(
                key=entry.key,
                description=entry.description,
                owner_component=entry.owner_component,
                value_type=entry.value_type,
                visibility=entry.visibility,
                deprecated=entry.deprecated,
                deprecation_message=entry.deprecation_message,
            ),
        )
        existingRecord = recordsByKey.get(entry.key)
        if existingRecord is not None:
            if existingRecord.metadata != record.metadata:
                raise SnapshotBuilderError(f"Conflicting metadata for exported key: {entry.key}")
            raise SnapshotBuilderError(f"Duplicate exported key: {entry.key}")
        recordsByKey[entry.key] = record

    missingKeys = sorted(set(REQUIRED_EXPORT_KEYS) - set(recordsByKey))
    if missingKeys:
        raise SnapshotBuilderError(
            f"Missing required exported keys: {', '.join(missingKeys)}"
        )

    return ConfigSnapshot.fromRecords(tuple(recordsByKey.values()))


def _validateEntry(entry: ExportRegistryEntry) -> ConfigValue:
    if not entry.key.strip():
        raise SnapshotBuilderError("Exported key must be non-empty.")
    if not entry.description.strip():
        raise SnapshotBuilderError(f"Exported key {entry.key} must include a description.")
    if not entry.owner_component.strip():
        raise SnapshotBuilderError(f"Exported key {entry.key} must include owner_component.")
    if not entry.value_type.strip():
        raise SnapshotBuilderError(f"Exported key {entry.key} must include value_type.")
    if not entry.visibility.strip():
        raise SnapshotBuilderError(f"Exported key {entry.key} must include visibility.")
    if entry.value_type not in SUPPORTED_VALUE_TYPES:
        raise SnapshotBuilderError(
            f"Exported key {entry.key} uses unsupported value_type={entry.value_type!r}."
        )

    try:
        normalizedValue = normalizeConfigValue(entry.value)
    except TypeError as exc:
        raise SnapshotBuilderError(f"Exported key {entry.key} has unsupported value: {exc}") from exc

    _validateValueType(entry.key, entry.value_type, normalizedValue)

    if entry.key == "rpc_bridge.grpc_replicas":
        _validateBridgeReplicas(entry.key, normalizedValue)
    elif entry.key == "cluster.id":
        _validateClusterId(normalizedValue)
    elif entry.key == "cluster.config_service.url":
        _validateConfigServiceUrl(normalizedValue)
    elif entry.key == "otel.operator_log_level":
        _validateLogLevelValue(entry.key, normalizedValue)
    elif entry.key == "opnet.operator_target":
        _validateOtelTarget(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.manager_target":
        _validateOtelTarget(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.node_target":
        _validateOtelTarget(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.node_control_target":
        _validateOtelTarget(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.data_plane_target":
        _validateOtelTarget(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.data_plane_targets":
        _validateTargetStringList(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.raft_group_id":
        _validateNonEmptyString(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.quorum":
        _validateSubstrateQuorum(entry.key, normalizedValue)
    elif entry.key == "opnet.substrate.replica_count":
        _validateReplicaCount(entry.key, normalizedValue)
    elif entry.key == "executor.type":
        _validateExecutorType(entry.key, normalizedValue)
    return normalizedValue


def _validateValueType(key: str, valueType: str, value: ConfigValue) -> None:
    isValid = (
        (valueType == "string" and isinstance(value, str))
        or (valueType == "number" and isinstance(value, float))
        or (valueType == "bool" and isinstance(value, bool))
        or (valueType == "list" and isinstance(value, ConfigListValue))
        or (valueType == "object" and isinstance(value, ConfigObjectValue))
    )
    if not isValid:
        raise SnapshotBuilderError(
            f"Exported key {key} value does not match declared value_type={valueType!r}."
        )


def _objectValueToDict(value: ConfigObjectValue) -> dict[str, ConfigValue]:
    return {fieldName: fieldValue for fieldName, fieldValue in value.fields}


def _requireNonEmptyString(key: str, fields: dict[str, ConfigValue], fieldName: str, index: int) -> str:
    fieldValue = fields.get(fieldName)
    if not isinstance(fieldValue, str) or not fieldValue.strip():
        raise SnapshotBuilderError(
            f"{key}[{index}].{fieldName} must be a non-empty string."
        )
    return fieldValue


def _validateBridgeReplicas(key: str, value: ConfigValue) -> None:
    """Validate the bridge replica list an RPC bridge client would route on.

    Forward-looking, not a live hole: nothing produces this key today. No
    cluster component emits `rpc_bridge.grpc_replicas` and it is not in
    `REQUIRED_EXPORT_KEYS`, so the only bundles carrying it are fixtures. What
    this closes is the gap between the module and its design doc, which has
    always listed this function; the two tests that specify it never ran,
    because their file had no entry point.

    The rules are the ones a client would need if the key were produced: it
    picks a replica by shard, so a duplicated `replica_id` or a non-integer
    `shard_index` would make routing ambiguous or impossible, and the failure
    would surface at the caller rather than here. Rejecting at snapshot
    construction fails the config service at startup, where the bad
    configuration is visible.
    """
    if not isinstance(value, ConfigListValue):
        raise SnapshotBuilderError(f"{key} must be a list of replica objects.")
    seenReplicaIds: set[str] = set()
    for index, item in enumerate(value.items):
        if not isinstance(item, ConfigObjectValue):
            raise SnapshotBuilderError(f"{key}[{index}] must be an object.")
        fields = _objectValueToDict(item)
        replicaId = _requireNonEmptyString(key, fields, "replica_id", index)
        # Parsed, not merely non-empty: every other target-valued key in this
        # module goes through `NetTarget.parseTarget`, and a bridge client would
        # dial this one exactly like it dials those.
        _validateOtelTarget(
            f"{key}[{index}].endpoint_address",
            _requireNonEmptyString(key, fields, "endpoint_address", index),
        )
        shardIndex = fields.get("shard_index")
        if not isinstance(shardIndex, float) or not shardIndex.is_integer():
            raise SnapshotBuilderError(f"{key}[{index}].shard_index must be an integer.")
        if replicaId in seenReplicaIds:
            raise SnapshotBuilderError(f"{key} has a Duplicate replica_id: {replicaId}.")
        seenReplicaIds.add(replicaId)


def _validateClusterId(value: ConfigValue) -> None:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotBuilderError("cluster.id must be a non-empty UUID string.")
    try:
        uuid.UUID(value)
    except ValueError as exc:
        raise SnapshotBuilderError("cluster.id must be a valid UUID string.") from exc


def _validateConfigServiceUrl(value: ConfigValue) -> None:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotBuilderError("cluster.config_service.url must be a non-empty string.")


def _validateOtelTarget(key: str, value: ConfigValue) -> None:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotBuilderError(f"{key} must be a non-empty string.")
    try:
        NetTarget.parseTarget(value)
    except ValueError as exc:
        raise SnapshotBuilderError(f"{key} must be a valid parseTarget string.") from exc


def _validateTargetStringList(key: str, value: ConfigValue) -> None:
    if not isinstance(value, ConfigListValue) or len(value.items) == 0:
        raise SnapshotBuilderError(f"{key} must be a non-empty list of target strings.")
    for item in value.items:
        if not isinstance(item, str):
            raise SnapshotBuilderError(f"{key} list items must be strings.")
        _validateOtelTarget(key, item)


def _validateLogLevelValue(key: str, value: ConfigValue) -> None:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotBuilderError(f"{key} must be a non-empty string.")
    normalizedValue = value.strip().upper()
    if normalizedValue not in _VALID_LOG_LEVELS:
        allowedValues = ", ".join(sorted(_VALID_LOG_LEVELS))
        raise SnapshotBuilderError(
            f"{key} must be one of: {allowedValues}."
        )


def _validateExecutorType(key: str, value: ConfigValue) -> None:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotBuilderError(f"{key} must be a non-empty string.")
    normalizedValue = value.strip().lower()
    if normalizedValue not in _VALID_EXECUTOR_TYPES:
        allowedValues = ", ".join(sorted(_VALID_EXECUTOR_TYPES))
        raise SnapshotBuilderError(f"{key} must be one of: {allowedValues}.")


def _validateNonEmptyString(key: str, value: ConfigValue) -> None:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotBuilderError(f"{key} must be a non-empty string.")


def _validateSubstrateQuorum(key: str, value: ConfigValue) -> None:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotBuilderError(f"{key} must be a non-empty string.")
    if value not in ("1/1", "2/3", "3/5"):
        raise SnapshotBuilderError(f"{key} must be one of: 1/1, 2/3, 3/5.")


def _validateReplicaCount(key: str, value: ConfigValue) -> None:
    if not isinstance(value, float) or not value.is_integer():
        raise SnapshotBuilderError(f"{key} must be an integer value.")
    if int(value) not in (1, 3, 5):
        raise SnapshotBuilderError(f"{key} must be one of: 1, 3, 5.")
