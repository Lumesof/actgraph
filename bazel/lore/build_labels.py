"""Build LORe OCI labels before image construction."""

from __future__ import annotations

import argparse
import json
import logging
import re
from pathlib import Path
from typing import Any

LOG = logging.getLogger(__name__)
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


def _loadPortsPayload(*, path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        LOG.error("missing ports manifest: %s", path)
        raise SystemExit(1) from exc
    except json.JSONDecodeError as exc:
        LOG.error("failed to parse ports manifest %s: %s", path, exc)
        raise SystemExit(1) from exc

    if not isinstance(payload, dict):
        LOG.error("ports manifest must be a JSON object")
        raise SystemExit(1)
    schemaVersion = payload.get("schema_version")
    if schemaVersion is None:
        schemaVersion = _SCHEMA_VERSION_V1
    if schemaVersion not in (_SCHEMA_VERSION_V1, _SCHEMA_VERSION_V2):
        LOG.error("unsupported ports manifest schema_version '%s'", schemaVersion)
        raise SystemExit(1)
    return payload


def _normalizePortEntries(*, payload: dict[str, Any], key: str) -> list[dict[str, str]]:
    value = payload.get(key)
    if not isinstance(value, list):
        LOG.error("ports manifest key '%s' must be a list", key)
        raise SystemExit(1)

    entries: list[dict[str, str]] = []
    for item in value:
        if not isinstance(item, dict):
            LOG.error("ports manifest key '%s' must contain objects", key)
            raise SystemExit(1)
        missingKeys = sorted(_PORT_REQUIRED_KEYS - set(item.keys()))
        extraKeys = sorted(set(item.keys()) - _PORT_REQUIRED_KEYS)
        if missingKeys or extraKeys:
            LOG.error(
                "ports manifest key '%s' entries must use keys %s; missing=%s extra=%s",
                key,
                sorted(_PORT_REQUIRED_KEYS),
                missingKeys,
                extraKeys,
            )
            raise SystemExit(1)
        portName = item["name"]
        serializationFormat = item["serialization_format"]
        typeUrl = item["type_url"]
        if (
            not isinstance(portName, str)
            or not portName
            or not isinstance(serializationFormat, str)
            or not serializationFormat
            or not isinstance(typeUrl, str)
            or not typeUrl
        ):
            LOG.error(
                "ports manifest key '%s' entries must have non-empty string name/serialization_format/type_url",
                key,
            )
            raise SystemExit(1)
        entries.append({
            "name": portName,
            "serialization_format": serializationFormat,
            "type_url": typeUrl,
        })

    return sorted(entries, key=lambda entry: entry["name"])


def _buildPortLabel(*, payload: dict[str, Any], key: str) -> str:
    entries = _normalizePortEntries(payload=payload, key=key)
    return ",".join(
        f"{entry['name']}:{entry['serialization_format']}:{entry['type_url']}"
        for entry in entries
    )


def _normalizeScatterGatherEntries(
    *,
    payload: dict[str, Any],
    key: str,
    subportKey: str,
    requiredKeys: frozenset[str],
) -> list[dict[str, Any]]:
    rawValue = payload.get(key, [])
    if not isinstance(rawValue, list):
        LOG.error("ports manifest key '%s' must be a list", key)
        raise SystemExit(1)

    normalized: list[dict[str, Any]] = []
    seenPortNames: set[str] = set()
    for index, entry in enumerate(rawValue):
        if not isinstance(entry, dict):
            LOG.error("ports manifest key '%s' must contain objects", key)
            raise SystemExit(1)
        missingKeys = sorted(requiredKeys - set(entry.keys()))
        extraKeys = sorted(set(entry.keys()) - requiredKeys)
        if missingKeys or extraKeys:
            LOG.error(
                "ports manifest key '%s' entry index=%d must use keys %s; missing=%s extra=%s",
                key,
                index,
                sorted(requiredKeys),
                missingKeys,
                extraKeys,
            )
            raise SystemExit(1)

        portName = entry["name"]
        if not isinstance(portName, str) or not portName:
            LOG.error("ports manifest key '%s' entry index=%d has invalid name", key, index)
            raise SystemExit(1)
        if portName in seenPortNames:
            LOG.error("ports manifest key '%s' has duplicate port '%s'", key, portName)
            raise SystemExit(1)
        seenPortNames.add(portName)

        subportPayload = {
            subportKey: entry[subportKey],
        }
        normalizedSubports = _normalizePortEntries(payload=subportPayload, key=subportKey)
        subportNames = [subport["name"] for subport in normalizedSubports]
        if len(subportNames) != len(set(subportNames)):
            LOG.error("ports manifest key '%s' port '%s' has duplicate subport names", key, portName)
            raise SystemExit(1)

        normalized.append(
            {
                "name": portName,
                subportKey: normalizedSubports,
            }
        )

    return sorted(normalized, key=lambda entry: entry["name"])


def _normalizeScatterGatherBindings(*, payload: dict[str, Any]) -> list[dict[str, str]]:
    rawValue = payload.get("scatter_gather_bindings", [])
    if not isinstance(rawValue, list):
        LOG.error("ports manifest key 'scatter_gather_bindings' must be a list")
        raise SystemExit(1)

    normalized: list[dict[str, str]] = []
    for index, binding in enumerate(rawValue):
        if not isinstance(binding, dict):
            LOG.error("ports manifest key 'scatter_gather_bindings' must contain objects")
            raise SystemExit(1)
        missingKeys = sorted(_BINDING_REQUIRED_KEYS - set(binding.keys()))
        extraKeys = sorted(set(binding.keys()) - _BINDING_REQUIRED_KEYS)
        if missingKeys or extraKeys:
            LOG.error(
                "ports manifest key 'scatter_gather_bindings' entry index=%d must use keys %s; missing=%s extra=%s",
                index,
                sorted(_BINDING_REQUIRED_KEYS),
                missingKeys,
                extraKeys,
            )
            raise SystemExit(1)
        scatterPort = binding["scatter_port"]
        gatherPort = binding["gather_port"]
        if (
            not isinstance(scatterPort, str)
            or not scatterPort
            or not isinstance(gatherPort, str)
            or not gatherPort
        ):
            LOG.error(
                "ports manifest key 'scatter_gather_bindings' entry index=%d must use non-empty strings",
                index,
            )
            raise SystemExit(1)
        normalized.append(
            {
                "scatter_port": scatterPort,
                "gather_port": gatherPort,
            }
        )

    return sorted(normalized, key=lambda entry: (entry["scatter_port"], entry["gather_port"]))


def _normalizeCallPortEntries(*, payload: dict[str, Any], key: str) -> list[dict[str, Any]]:
    """Return the `call` or `service` entries (dataflow model §7.1), sorted by name."""
    rawValue = payload.get(key, [])
    if not isinstance(rawValue, list):
        LOG.error("ports manifest key '%s' must be a list", key)
        raise SystemExit(1)

    normalized: list[dict[str, Any]] = []
    seenPortNames: set[str] = set()
    for index, entry in enumerate(rawValue):
        # A call entry may carry a `description` string; a service entry may not.
        if not isinstance(entry, dict) or set(entry.keys()) - (
            {"description"} if key == "call" else set()
        ) != _CALL_PORT_REQUIRED_KEYS:
            LOG.error(
                "ports manifest key '%s' entry index=%d must be an object with keys %s",
                key,
                index,
                sorted(_CALL_PORT_REQUIRED_KEYS),
            )
            raise SystemExit(1)
        if "description" in entry and not isinstance(entry["description"], str):
            LOG.error("ports manifest key '%s' entry index=%d description must be a string", key, index)
            raise SystemExit(1)
        portName = entry["name"]
        if not isinstance(portName, str) or not portName:
            LOG.error("ports manifest key '%s' entry index=%d has invalid name", key, index)
            raise SystemExit(1)
        if portName in seenPortNames:
            LOG.error("ports manifest key '%s' has duplicate port '%s'", key, portName)
            raise SystemExit(1)
        seenPortNames.add(portName)
        normalizedEntry: dict[str, Any] = {"name": portName}
        for payloadKey in ("request", "response"):
            payloadEntry = entry[payloadKey]
            if (
                not isinstance(payloadEntry, dict)
                or set(payloadEntry.keys()) != _CALL_PAYLOAD_REQUIRED_KEYS
                or not all(isinstance(payloadEntry[field], str) and payloadEntry[field] for field in _CALL_PAYLOAD_REQUIRED_KEYS)
            ):
                LOG.error(
                    "ports manifest key '%s' port '%s' %s must be an object with non-empty string keys %s",
                    key,
                    portName,
                    payloadKey,
                    sorted(_CALL_PAYLOAD_REQUIRED_KEYS),
                )
                raise SystemExit(1)
            normalizedEntry[payloadKey] = {
                "serialization_format": payloadEntry["serialization_format"],
                "type_url": payloadEntry["type_url"],
            }
        if "description" in entry:
            normalizedEntry["description"] = entry["description"]
        normalized.append(normalizedEntry)

    return sorted(normalized, key=lambda entry: entry["name"])


def _normalizeKvStoreNames(*, payload: dict[str, Any]) -> list[str]:
    """Return the declared KV store names (dataflow model §6.1), sorted."""
    rawValue = payload.get("kv", [])
    if not isinstance(rawValue, list):
        LOG.error("ports manifest key 'kv' must be a list")
        raise SystemExit(1)
    names: set[str] = set()
    for index, name in enumerate(rawValue):
        if not isinstance(name, str) or not _KV_STORE_NAME_PATTERN.fullmatch(name):
            LOG.error(f"ports manifest key 'kv' entry index={index} must be 1 to 128 characters from [A-Za-z0-9_.-]")
            raise SystemExit(1)
        if name in names:
            LOG.error(f"ports manifest key 'kv' has duplicate KV store '{name}'")
            raise SystemExit(1)
        names.add(name)
    return sorted(names)


def _compactCanonicalJson(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def _buildLoreLabels(*, args: argparse.Namespace, portsPayload: dict[str, Any]) -> dict[str, str]:
    scatterEntries = _normalizeScatterGatherEntries(
        payload=portsPayload,
        key="scatter",
        subportKey="egress",
        requiredKeys=_SCATTER_PORT_REQUIRED_KEYS,
    )
    gatherEntries = _normalizeScatterGatherEntries(
        payload=portsPayload,
        key="gather",
        subportKey="ingress",
        requiredKeys=_GATHER_PORT_REQUIRED_KEYS,
    )
    scatterGatherBindings = _normalizeScatterGatherBindings(payload=portsPayload)

    return {
        "lore.category": args.category,
        "lore.changelog": args.changelog,
        "lore.description": args.description,
        "lore.lumeflow.min_version": args.lumeflow_min_version,
        "lore.ports.egress": _buildPortLabel(payload=portsPayload, key="egress"),
        "lore.ports.ingress": _buildPortLabel(payload=portsPayload, key="ingress"),
        "lore.ports.scatter": _compactCanonicalJson(scatterEntries),
        "lore.ports.scatter_gather_bindings": _compactCanonicalJson(scatterGatherBindings),
        "lore.ports.gather": _compactCanonicalJson(gatherEntries),
        "lore.ports.call": _compactCanonicalJson(_normalizeCallPortEntries(payload=portsPayload, key="call")),
        "lore.ports.service": _compactCanonicalJson(_normalizeCallPortEntries(payload=portsPayload, key="service")),
        "lore.ports.kv": _compactCanonicalJson(_normalizeKvStoreNames(payload=portsPayload)),
        "lore.publisher": args.publisher,
        "lore.slug": args.slug,
        "lore.version": args.version,
        "lore.visibility": args.visibility,
    }


def _parseArgs() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ports-json", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--publisher", required=True)
    parser.add_argument("--slug", required=True)
    parser.add_argument("--description", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--category", required=True)
    parser.add_argument("--visibility", required=True)
    parser.add_argument("--lumeflow-min-version", required=True)
    parser.add_argument("--changelog", required=True)
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    args = _parseArgs()

    portsPayload = _loadPortsPayload(path=Path(args.ports_json))
    labels = _buildLoreLabels(args=args, portsPayload=portsPayload)

    outputPath = Path(args.output)
    outputPath.write_text(
        "\n".join(f"{key}={value}" for key, value in sorted(labels.items())) + "\n",
        encoding="utf-8",
    )
    LOG.info("wrote LORe labels to %s", outputPath)


if __name__ == "__main__":
    main()
