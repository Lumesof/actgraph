"""Immutable in-memory snapshot model for exported cluster config."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from google.protobuf import struct_pb2


@dataclass(frozen=True)
class ConfigListValue:
    items: tuple["ConfigValue", ...]


@dataclass(frozen=True)
class ConfigObjectValue:
    fields: tuple[tuple[str, "ConfigValue"], ...]


ConfigValue = None | bool | float | str | ConfigListValue | ConfigObjectValue


@dataclass(frozen=True)
class ConfigKeyMetadata:
    key: str
    description: str
    owner_component: str
    value_type: str
    visibility: str
    deprecated: bool = False
    deprecation_message: str = ""


@dataclass(frozen=True)
class ConfigKeyRecord:
    key: str
    value: ConfigValue
    metadata: ConfigKeyMetadata


@dataclass(frozen=True)
class ConfigSnapshot:
    orderedKeys: tuple[str, ...]
    entryByKey: Mapping[str, ConfigKeyRecord]

    @classmethod
    def fromRecords(
        cls,
        records: Sequence[ConfigKeyRecord],
        *,
        orderedKeys: Sequence[str] | None = None,
    ) -> "ConfigSnapshot":
        entryByKey: dict[str, ConfigKeyRecord] = {}
        for record in records:
            if record.key != record.metadata.key:
                raise ValueError(
                    f"Config record key must match metadata key. record_key={record.key} metadata_key={record.metadata.key}"
                )
            if record.key in entryByKey:
                raise ValueError(f"Duplicate config key in snapshot: {record.key}")
            entryByKey[record.key] = record

        stableKeys = tuple(orderedKeys) if orderedKeys is not None else tuple(sorted(entryByKey))
        if set(stableKeys) != set(entryByKey):
            raise ValueError("orderedKeys must contain exactly the keys present in records.")

        return cls(
            orderedKeys=stableKeys,
            entryByKey=MappingProxyType(dict(entryByKey)),
        )

    def getRecord(self, key: str) -> ConfigKeyRecord | None:
        return self.entryByKey.get(key)


def normalizeConfigValue(value: Any) -> ConfigValue:
    if isinstance(value, (ConfigListValue, ConfigObjectValue)):
        return value
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    if isinstance(value, Mapping):
        normalizedFields: list[tuple[str, ConfigValue]] = []
        for rawKey, rawValue in value.items():
            if not isinstance(rawKey, str):
                raise TypeError(f"Config object keys must be strings, got {type(rawKey).__name__}.")
            normalizedFields.append((rawKey, normalizeConfigValue(rawValue)))
        return ConfigObjectValue(fields=tuple(normalizedFields))
    if isinstance(value, (list, tuple)):
        return ConfigListValue(items=tuple(normalizeConfigValue(item) for item in value))
    raise TypeError(f"Unsupported config value type: {type(value).__name__}")


def configValueToProto(value: ConfigValue) -> struct_pb2.Value:
    if value is None:
        return struct_pb2.Value(null_value=struct_pb2.NullValue.NULL_VALUE)
    if isinstance(value, bool):
        return struct_pb2.Value(bool_value=value)
    if isinstance(value, str):
        return struct_pb2.Value(string_value=value)
    if isinstance(value, float):
        return struct_pb2.Value(number_value=value)
    if isinstance(value, ConfigListValue):
        listValue = struct_pb2.ListValue()
        for item in value.items:
            listValue.values.append(configValueToProto(item))
        return struct_pb2.Value(list_value=listValue)
    if isinstance(value, ConfigObjectValue):
        structValue = struct_pb2.Struct()
        for fieldName, fieldValue in value.fields:
            structValue.fields[fieldName].CopyFrom(configValueToProto(fieldValue))
        return struct_pb2.Value(struct_value=structValue)
    raise TypeError(f"Unsupported normalized config value type: {type(value).__name__}")
