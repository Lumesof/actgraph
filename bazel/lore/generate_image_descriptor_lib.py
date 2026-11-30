"""Generate a Python module that exposes an OperatorImageDescriptor."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any

_SCHEMA_VERSION_V1 = 1
_SCHEMA_VERSION_V2 = 2
_PORT_REQUIRED_KEYS = frozenset({"name", "serialization_format", "type_url"})
_SCATTER_PORT_REQUIRED_KEYS = frozenset({"name", "egress"})
_GATHER_PORT_REQUIRED_KEYS = frozenset({"name", "ingress"})
_BINDING_REQUIRED_KEYS = frozenset({"scatter_port", "gather_port"})
_CALL_PORT_REQUIRED_KEYS = frozenset({"name", "request", "response"})
_CALL_PAYLOAD_REQUIRED_KEYS = frozenset({"serialization_format", "type_url"})
# Dataflow model §6.1: a declared KV store name, as the substrate's AttachKv
# accepts it.
_KV_STORE_NAME_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,128}")


def _parseArgs() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ports-json", required=True)
    parser.add_argument("--digest-file", required=True)
    parser.add_argument("--image-repository", required=True)
    parser.add_argument("--module-path", required=True)
    parser.add_argument("--output", required=True)
    return parser.parse_args()


def _loadPorts(*, portsJsonPath: Path) -> dict[str, Any]:
    payload = json.loads(portsJsonPath.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("ports manifest must be a JSON object")
    schemaVersion = payload.get("schema_version", _SCHEMA_VERSION_V1)
    if schemaVersion not in (_SCHEMA_VERSION_V1, _SCHEMA_VERSION_V2):
        raise ValueError(f"unsupported ports manifest schema_version '{schemaVersion}'")
    return payload


def _readDigest(*, digestPath: Path) -> str:
    digest = digestPath.read_text(encoding="utf-8").strip()
    if not digest.startswith("sha256:"):
        raise ValueError(f"digest must start with 'sha256:', got '{digest}'")
    return digest


def _normalizePortEntries(*, portsPayload: dict[str, Any], key: str) -> list[dict[str, str]]:
    value = portsPayload.get(key)
    if not isinstance(value, list):
        raise ValueError(f"ports manifest key '{key}' must be a list")

    entries: list[dict[str, str]] = []
    for item in value:
        if not isinstance(item, dict):
            raise ValueError(f"ports manifest key '{key}' must contain objects")
        missingKeys = sorted(_PORT_REQUIRED_KEYS - set(item.keys()))
        extraKeys = sorted(set(item.keys()) - _PORT_REQUIRED_KEYS)
        if missingKeys or extraKeys:
            raise ValueError(
                f"ports manifest key '{key}' entries must use keys {sorted(_PORT_REQUIRED_KEYS)}; "
                f"missing={missingKeys} extra={extraKeys}"
            )
        name = item.get("name")
        serializationFormat = item.get("serialization_format")
        typeUrl = item.get("type_url")
        if (
            not isinstance(name, str)
            or not name
            or not isinstance(serializationFormat, str)
            or not serializationFormat
            or not isinstance(typeUrl, str)
            or not typeUrl
        ):
            raise ValueError(
                f"ports manifest key '{key}' entries must have non-empty string name/serialization_format/type_url"
            )
        entries.append(
            {
                "name": name,
                "direction": key,
                "serializationFormat": serializationFormat,
                "typeUrl": typeUrl,
            }
        )
    return sorted(entries, key=lambda entry: entry["name"])


def _normalizeScatterGatherEntries(
    *,
    portsPayload: dict[str, Any],
    key: str,
    subportKey: str,
    requiredKeys: frozenset[str],
) -> list[dict[str, Any]]:
    rawValue = portsPayload.get(key, [])
    if not isinstance(rawValue, list):
        raise ValueError(f"ports manifest key '{key}' must be a list")

    entries: list[dict[str, Any]] = []
    seenPortNames: set[str] = set()
    for index, item in enumerate(rawValue):
        if not isinstance(item, dict):
            raise ValueError(f"ports manifest key '{key}' must contain objects")
        missingKeys = sorted(requiredKeys - set(item.keys()))
        extraKeys = sorted(set(item.keys()) - requiredKeys)
        if missingKeys or extraKeys:
            raise ValueError(
                f"ports manifest key '{key}' entry index={index} must use keys {sorted(requiredKeys)}; "
                f"missing={missingKeys} extra={extraKeys}"
            )
        portName = item.get("name")
        if not isinstance(portName, str) or not portName:
            raise ValueError(f"ports manifest key '{key}' entry index={index} has invalid name")
        if portName in seenPortNames:
            raise ValueError(f"ports manifest key '{key}' has duplicate port '{portName}'")
        seenPortNames.add(portName)
        subportPayload = {subportKey: item[subportKey]}
        normalizedSubports = _normalizePortEntries(portsPayload=subportPayload, key=subportKey)
        subportNames = [subport["name"] for subport in normalizedSubports]
        if len(subportNames) != len(set(subportNames)):
            raise ValueError(f"ports manifest key '{key}' port '{portName}' has duplicate subport names")
        entries.append(
            {
                "name": portName,
                subportKey: normalizedSubports,
            }
        )
    return sorted(entries, key=lambda entry: entry["name"])


def _normalizeScatterGatherBindings(*, portsPayload: dict[str, Any]) -> list[dict[str, str]]:
    rawValue = portsPayload.get("scatter_gather_bindings", [])
    if not isinstance(rawValue, list):
        raise ValueError("ports manifest key 'scatter_gather_bindings' must be a list")

    entries: list[dict[str, str]] = []
    for index, item in enumerate(rawValue):
        if not isinstance(item, dict):
            raise ValueError("ports manifest key 'scatter_gather_bindings' must contain objects")
        missingKeys = sorted(_BINDING_REQUIRED_KEYS - set(item.keys()))
        extraKeys = sorted(set(item.keys()) - _BINDING_REQUIRED_KEYS)
        if missingKeys or extraKeys:
            raise ValueError(
                f"ports manifest key 'scatter_gather_bindings' entry index={index} must use keys "
                f"{sorted(_BINDING_REQUIRED_KEYS)}; missing={missingKeys} extra={extraKeys}"
            )
        scatterPort = item.get("scatter_port")
        gatherPort = item.get("gather_port")
        if (
            not isinstance(scatterPort, str)
            or not scatterPort
            or not isinstance(gatherPort, str)
            or not gatherPort
        ):
            raise ValueError(
                "ports manifest key 'scatter_gather_bindings' entries must have non-empty scatter_port/gather_port"
            )
        entries.append(
            {
                "scatter_port": scatterPort,
                "gather_port": gatherPort,
            }
        )
    return sorted(entries, key=lambda entry: (entry["scatter_port"], entry["gather_port"]))


def _normalizeCallPortEntries(*, portsPayload: dict[str, Any], key: str) -> list[dict[str, Any]]:
    """Return the `call` or `service` entries (dataflow model §7.1), sorted by name."""
    rawValue = portsPayload.get(key, [])
    if not isinstance(rawValue, list):
        raise ValueError(f"ports manifest key '{key}' must be a list")

    entries: list[dict[str, Any]] = []
    seenPortNames: set[str] = set()
    for index, item in enumerate(rawValue):
        # A call entry may carry a `description` string; a service entry may not.
        if not isinstance(item, dict) or set(item.keys()) - (
            {"description"} if key == "call" else set()
        ) != _CALL_PORT_REQUIRED_KEYS:
            raise ValueError(
                f"ports manifest key '{key}' entry index={index} must be an object with keys "
                f"{sorted(_CALL_PORT_REQUIRED_KEYS)}"
            )
        portName = item["name"]
        if not isinstance(portName, str) or not portName:
            raise ValueError(f"ports manifest key '{key}' entry index={index} has invalid name")
        if portName in seenPortNames:
            raise ValueError(f"ports manifest key '{key}' has duplicate port '{portName}'")
        seenPortNames.add(portName)
        if "description" in item and not isinstance(item["description"], str):
            raise ValueError(f"ports manifest key '{key}' entry index={index} description must be a string")
        entry: dict[str, Any] = {"name": portName}
        for payloadKey in ("request", "response"):
            payload = item[payloadKey]
            if (
                not isinstance(payload, dict)
                or set(payload.keys()) != _CALL_PAYLOAD_REQUIRED_KEYS
                or not all(isinstance(payload[field], str) and payload[field] for field in _CALL_PAYLOAD_REQUIRED_KEYS)
            ):
                raise ValueError(
                    f"ports manifest key '{key}' port '{portName}' {payloadKey} must be an object with "
                    f"non-empty string keys {sorted(_CALL_PAYLOAD_REQUIRED_KEYS)}"
                )
            entry[payloadKey] = {
                "serialization_format": payload["serialization_format"],
                "type_url": payload["type_url"],
            }
        if "description" in item:
            entry["description"] = item["description"]
        entries.append(entry)
    return sorted(entries, key=lambda entry: entry["name"])


def _normalizeKvStoreNames(*, portsPayload: dict[str, Any]) -> list[str]:
    """Return the declared KV store names (dataflow model §6.1), sorted."""
    rawValue = portsPayload.get("kv", [])
    if not isinstance(rawValue, list):
        raise ValueError("ports manifest key 'kv' must be a list")
    names: set[str] = set()
    for index, name in enumerate(rawValue):
        if not isinstance(name, str) or not _KV_STORE_NAME_PATTERN.fullmatch(name):
            raise ValueError(
                f"ports manifest key 'kv' entry index={index} must be 1 to 128 characters from [A-Za-z0-9_.-]"
            )
        if name in names:
            raise ValueError(f"ports manifest key 'kv' has duplicate KV store '{name}'")
        names.add(name)
    return sorted(names)


def _buildModuleSource(
    *,
    imageRepository: str,
    digest: str,
    portsPayload: dict[str, Any],
) -> str:
    imageUrl = f"{imageRepository}@{digest}"
    portEntries = _normalizePortEntries(portsPayload=portsPayload, key="ingress") + _normalizePortEntries(
        portsPayload=portsPayload,
        key="egress",
    )
    scatterPortEntries = _normalizeScatterGatherEntries(
        portsPayload=portsPayload,
        key="scatter",
        subportKey="egress",
        requiredKeys=_SCATTER_PORT_REQUIRED_KEYS,
    )
    gatherPortEntries = _normalizeScatterGatherEntries(
        portsPayload=portsPayload,
        key="gather",
        subportKey="ingress",
        requiredKeys=_GATHER_PORT_REQUIRED_KEYS,
    )
    scatterGatherBindings = _normalizeScatterGatherBindings(portsPayload=portsPayload)
    kvStoresJson = json.dumps(_normalizeKvStoreNames(portsPayload=portsPayload), indent=4)
    callPortsJson = json.dumps(_normalizeCallPortEntries(portsPayload=portsPayload, key="call"), indent=4, sort_keys=True)
    servicePortsJson = json.dumps(
        _normalizeCallPortEntries(portsPayload=portsPayload, key="service"), indent=4, sort_keys=True
    )
    portsJson = json.dumps(portEntries, indent=4, sort_keys=True)
    scatterPortsJson = json.dumps(scatterPortEntries, indent=4, sort_keys=True)
    gatherPortsJson = json.dumps(gatherPortEntries, indent=4, sort_keys=True)
    scatterGatherBindingsJson = json.dumps(scatterGatherBindings, indent=4, sort_keys=True)
    return (
        "from __future__ import annotations\n"
        "\n"
        "from lumesof.actgraph import OperatorImageDescriptor, OperatorPortDescriptor\n"
        "\n"
        "_PORT_ENTRIES = "
        f"{portsJson}\n"
        "_SCATTER_PORT_ENTRIES = "
        f"{scatterPortsJson}\n"
        "_GATHER_PORT_ENTRIES = "
        f"{gatherPortsJson}\n"
        "_SCATTER_GATHER_BINDINGS = "
        f"{scatterGatherBindingsJson}\n"
        "_CALL_PORT_ENTRIES = "
        f"{callPortsJson}\n"
        "_SERVICE_PORT_ENTRIES = "
        f"{servicePortsJson}\n"
        "_KV_STORES = "
        f"{kvStoresJson}\n"
        "\n"
        "_IMAGE_DESCRIPTOR = OperatorImageDescriptor(\n"
        f"    imageUrl={json.dumps(imageUrl)},\n"
        "    ports=tuple(\n"
        "        OperatorPortDescriptor(\n"
        "            name=entry[\"name\"],\n"
        "            direction=entry[\"direction\"],\n"
        "            serializationFormat=entry[\"serializationFormat\"],\n"
        "            typeUrl=entry[\"typeUrl\"],\n"
        "        )\n"
        "        for entry in _PORT_ENTRIES\n"
        "    ),\n"
        "    scatterPorts=tuple(entry for entry in _SCATTER_PORT_ENTRIES),\n"
        "    gatherPorts=tuple(entry for entry in _GATHER_PORT_ENTRIES),\n"
        "    scatterGatherBindings=tuple(entry for entry in _SCATTER_GATHER_BINDINGS),\n"
        "    callPorts=tuple(entry for entry in _CALL_PORT_ENTRIES),\n"
        "    servicePorts=tuple(entry for entry in _SERVICE_PORT_ENTRIES),\n"
        "    kvStores=tuple(_KV_STORES),\n"
        ")\n"
        "\n"
        "__all__ = [\"_IMAGE_DESCRIPTOR\"]\n"
    )


def main() -> None:
    args = _parseArgs()
    portsPayload = _loadPorts(portsJsonPath=Path(args.ports_json))
    digest = _readDigest(digestPath=Path(args.digest_file))
    source = _buildModuleSource(
        imageRepository=args.image_repository,
        digest=digest,
        portsPayload=portsPayload,
    )
    outputPath = Path(args.output)
    outputPath.parent.mkdir(parents=True, exist_ok=True)
    outputPath.write_text(source, encoding="utf-8")


if __name__ == "__main__":
    main()
