from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Tuple


_INGRESS_DIRECTION = "ingress"
_EGRESS_DIRECTION = "egress"
_CANONICAL_SHA256_PREFIX = "@sha256:"
_SUBPORT_DELIMITER = "/"
# Dataflow model §6.1: a declared KV store name, as the substrate's AttachKv
# accepts it.
_KV_STORE_NAME_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,128}")


@dataclass(frozen=True)
class OperatorPortDescriptor:
    name: str
    direction: str
    serializationFormat: str
    typeUrl: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError("OperatorPortDescriptor.name must be a non-empty string")
        if _SUBPORT_DELIMITER in self.name:
            raise ValueError(
                f'OperatorPortDescriptor.name must not contain "{_SUBPORT_DELIMITER}"'
            )
        if self.direction not in (_INGRESS_DIRECTION, _EGRESS_DIRECTION):
            raise ValueError(
                f"OperatorPortDescriptor.direction must be '{_INGRESS_DIRECTION}' or '{_EGRESS_DIRECTION}'"
            )
        if not isinstance(self.serializationFormat, str) or not self.serializationFormat:
            raise ValueError(
                "OperatorPortDescriptor.serializationFormat must be a non-empty string"
            )
        if not isinstance(self.typeUrl, str) or not self.typeUrl:
            raise ValueError("OperatorPortDescriptor.typeUrl must be a non-empty string")


@dataclass(frozen=True)
class OperatorImageDescriptor:
    imageUrl: str
    ports: Tuple[OperatorPortDescriptor, ...] = ()
    scatterPorts: Tuple[dict[str, Any], ...] = ()
    gatherPorts: Tuple[dict[str, Any], ...] = ()
    scatterGatherBindings: Tuple[dict[str, str], ...] = ()
    # Dataflow model §7.1: each entry is `{name, request: {serialization_format,
    # type_url}, response: {serialization_format, type_url}}`; a call entry may
    # also carry an optional `description` string.
    callPorts: Tuple[dict[str, Any], ...] = ()
    servicePorts: Tuple[dict[str, Any], ...] = ()
    # Dataflow model §6.1: the names of the KV stores the operator declares
    # (`lore.ports.kv`), kept sorted.
    kvStores: Tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.imageUrl, str) or not self.imageUrl:
            raise ValueError("OperatorImageDescriptor.imageUrl must be a non-empty string")
        if _CANONICAL_SHA256_PREFIX not in self.imageUrl:
            raise ValueError(
                "OperatorImageDescriptor.imageUrl must be canonical and include '@sha256:<digest>'"
            )
        normalizedPorts = self._normalizePorts(self.ports)
        normalizedScatterPorts = self._normalizeScatterGatherPorts(
            rawPorts=self.scatterPorts,
            fieldName="scatterPorts",
            subportSectionName="egress",
        )
        normalizedGatherPorts = self._normalizeScatterGatherPorts(
            rawPorts=self.gatherPorts,
            fieldName="gatherPorts",
            subportSectionName="ingress",
        )
        normalizedBindings = self._normalizeScatterGatherBindings(self.scatterGatherBindings)
        normalizedCallPorts = self._normalizeCallPorts(
            rawPorts=self.callPorts, fieldName="callPorts", allowDescription=True
        )
        normalizedServicePorts = self._normalizeCallPorts(
            rawPorts=self.servicePorts, fieldName="servicePorts", allowDescription=False
        )
        self._rejectCallPortNameReuse(
            topologyPortNames=(
                [port.name for port in normalizedPorts]
                + [port["name"] for port in normalizedScatterPorts]
                + [port["name"] for port in normalizedGatherPorts]
            ),
            callPortNames=[port["name"] for port in normalizedCallPorts + normalizedServicePorts],
        )
        object.__setattr__(self, "ports", normalizedPorts)
        object.__setattr__(self, "scatterPorts", normalizedScatterPorts)
        object.__setattr__(self, "gatherPorts", normalizedGatherPorts)
        object.__setattr__(self, "scatterGatherBindings", normalizedBindings)
        object.__setattr__(self, "callPorts", normalizedCallPorts)
        object.__setattr__(self, "servicePorts", normalizedServicePorts)
        object.__setattr__(self, "kvStores", self._normalizeKvStores(self.kvStores))

    @staticmethod
    def _normalizeKvStores(rawNames: Iterable[str]) -> Tuple[str, ...]:
        if isinstance(rawNames, str):
            raise ValueError("OperatorImageDescriptor.kvStores must be a sequence of KV store names")
        names: set[str] = set()
        for name in rawNames:
            if not isinstance(name, str) or not _KV_STORE_NAME_PATTERN.fullmatch(name):
                raise ValueError(
                    "OperatorImageDescriptor.kvStores entries must be 1 to 128 characters from [A-Za-z0-9_.-]"
                )
            if name in names:
                raise ValueError(f"OperatorImageDescriptor.kvStores has duplicate KV store '{name}'")
            names.add(name)
        return tuple(sorted(names))

    @staticmethod
    def _normalizeCallPorts(
        *,
        rawPorts: Iterable[Mapping[str, Any]],
        fieldName: str,
        allowDescription: bool,
    ) -> Tuple[dict[str, Any], ...]:
        normalizedPorts: list[dict[str, Any]] = []
        seenPortNames: set[str] = set()
        allowedKeys = {"name", "request", "response"}
        for portEntry in rawPorts:
            if not isinstance(portEntry, Mapping):
                raise ValueError(f"OperatorImageDescriptor.{fieldName} entries must be objects")
            entryKeys = set(portEntry.keys())
            if allowDescription:
                entryKeys.discard("description")
            if entryKeys != allowedKeys:
                optional = ", optional 'description'" if allowDescription else ""
                raise ValueError(
                    f"OperatorImageDescriptor.{fieldName} entries must use keys "
                    f"{{'name', 'request', 'response'}}{optional}"
                )
            if "description" in portEntry and not isinstance(portEntry["description"], str):
                raise ValueError(f"OperatorImageDescriptor.{fieldName}.description must be a string")
            portName = portEntry.get("name")
            if not isinstance(portName, str) or not portName:
                raise ValueError(f"OperatorImageDescriptor.{fieldName}.name must be a non-empty string")
            if _SUBPORT_DELIMITER in portName:
                raise ValueError(
                    f'OperatorImageDescriptor.{fieldName}.name must not contain "{_SUBPORT_DELIMITER}"'
                )
            if portName in seenPortNames:
                raise ValueError(f"OperatorImageDescriptor.{fieldName} has duplicate port '{portName}'")
            seenPortNames.add(portName)
            normalizedEntry: dict[str, Any] = {"name": portName}
            for payloadKey in ("request", "response"):
                payload = portEntry.get(payloadKey)
                if not isinstance(payload, Mapping) or set(payload.keys()) != {"serialization_format", "type_url"}:
                    raise ValueError(
                        f"OperatorImageDescriptor.{fieldName}.{payloadKey} must be an object with keys "
                        "{'serialization_format', 'type_url'}"
                    )
                serializationFormat = payload.get("serialization_format")
                typeUrl = payload.get("type_url")
                if (
                    not isinstance(serializationFormat, str)
                    or not serializationFormat
                    or not isinstance(typeUrl, str)
                    or not typeUrl
                ):
                    raise ValueError(
                        f"OperatorImageDescriptor.{fieldName}.{payloadKey} must include non-empty "
                        "serialization_format/type_url strings"
                    )
                normalizedEntry[payloadKey] = {
                    "serialization_format": serializationFormat,
                    "type_url": typeUrl,
                }
            if "description" in portEntry:
                normalizedEntry["description"] = portEntry["description"]
            normalizedPorts.append(normalizedEntry)
        return tuple(sorted(normalizedPorts, key=lambda entry: entry["name"]))

    @staticmethod
    def _rejectCallPortNameReuse(*, topologyPortNames: list[str], callPortNames: list[str]) -> None:
        """A port is either topology-declared or a call port, never both (dataflow model §7.1)."""
        seenCallPortNames: set[str] = set()
        for callPortName in callPortNames:
            if callPortName in topologyPortNames or callPortName in seenCallPortNames:
                raise ValueError(
                    f"OperatorImageDescriptor port '{callPortName}' is declared as a call port and as another "
                    "port; a port is either a call port or a topology-declared port, never both"
                )
            seenCallPortNames.add(callPortName)

    @staticmethod
    def _normalizePorts(
        rawPorts: Iterable[OperatorPortDescriptor],
    ) -> Tuple[OperatorPortDescriptor, ...]:
        normalized: list[OperatorPortDescriptor] = []
        for port in rawPorts:
            if not isinstance(port, OperatorPortDescriptor):
                raise ValueError(
                    "OperatorImageDescriptor.ports must contain OperatorPortDescriptor values"
                )
            normalized.append(port)
        return tuple(normalized)

    @staticmethod
    def _normalizeScatterGatherPorts(
        *,
        rawPorts: Iterable[Mapping[str, Any]],
        fieldName: str,
        subportSectionName: str,
    ) -> Tuple[dict[str, Any], ...]:
        normalizedPorts: list[dict[str, Any]] = []
        seenPortNames: set[str] = set()
        for portEntry in rawPorts:
            if not isinstance(portEntry, Mapping):
                raise ValueError(
                    f"OperatorImageDescriptor.{fieldName} entries must be objects"
                )
            if set(portEntry.keys()) != {"name", subportSectionName}:
                raise ValueError(
                    f"OperatorImageDescriptor.{fieldName} entries must use keys "
                    f"{{'name', '{subportSectionName}'}}"
                )
            portName = portEntry.get("name")
            if not isinstance(portName, str) or not portName:
                raise ValueError(
                    f"OperatorImageDescriptor.{fieldName}.name must be a non-empty string"
                )
            if _SUBPORT_DELIMITER in portName:
                raise ValueError(
                    f'OperatorImageDescriptor.{fieldName}.name must not contain "{_SUBPORT_DELIMITER}"'
                )
            if portName in seenPortNames:
                raise ValueError(
                    f"OperatorImageDescriptor.{fieldName} has duplicate port '{portName}'"
                )
            seenPortNames.add(portName)

            rawSubports = portEntry.get(subportSectionName)
            if not isinstance(rawSubports, (list, tuple)):
                raise ValueError(
                    f"OperatorImageDescriptor.{fieldName}.{subportSectionName} must be a list or tuple"
                )
            normalizedSubports: list[dict[str, str]] = []
            seenSubportNames: set[str] = set()
            for subportEntry in rawSubports:
                if not isinstance(subportEntry, Mapping):
                    raise ValueError(
                        f"OperatorImageDescriptor.{fieldName}.{subportSectionName} entries must be objects"
                    )
                if set(subportEntry.keys()) != {"name", "serialization_format", "type_url"}:
                    raise ValueError(
                        f"OperatorImageDescriptor.{fieldName}.{subportSectionName} entries must use keys "
                        "{'name', 'serialization_format', 'type_url'}"
                    )
                subportName = subportEntry.get("name")
                serializationFormat = subportEntry.get("serialization_format")
                typeUrl = subportEntry.get("type_url")
                if (
                    not isinstance(subportName, str)
                    or not subportName
                    or not isinstance(serializationFormat, str)
                    or not serializationFormat
                    or not isinstance(typeUrl, str)
                    or not typeUrl
                ):
                    raise ValueError(
                        f"OperatorImageDescriptor.{fieldName}.{subportSectionName} entries "
                        "must include non-empty name/serialization_format/type_url strings"
                    )
                if _SUBPORT_DELIMITER in subportName:
                    raise ValueError(
                        f"OperatorImageDescriptor.{fieldName}.{subportSectionName} "
                        f'entry name must not contain "{_SUBPORT_DELIMITER}"'
                    )
                if subportName in seenSubportNames:
                    raise ValueError(
                        f"OperatorImageDescriptor.{fieldName}.{subportSectionName} has duplicate "
                        f"subport '{subportName}'"
                    )
                seenSubportNames.add(subportName)
                normalizedSubports.append(
                    {
                        "name": subportName,
                        "serialization_format": serializationFormat,
                        "type_url": typeUrl,
                    }
                )

            normalizedSubports = sorted(normalizedSubports, key=lambda entry: entry["name"])
            normalizedPorts.append(
                {
                    "name": portName,
                    subportSectionName: normalizedSubports,
                }
            )
        normalizedPorts = sorted(normalizedPorts, key=lambda entry: entry["name"])
        return tuple(normalizedPorts)

    @staticmethod
    def _normalizeScatterGatherBindings(
        rawBindings: Iterable[Mapping[str, str]],
    ) -> Tuple[dict[str, str], ...]:
        normalizedBindings: list[dict[str, str]] = []
        for binding in rawBindings:
            if not isinstance(binding, Mapping):
                raise ValueError(
                    "OperatorImageDescriptor.scatterGatherBindings entries must be objects"
                )
            if set(binding.keys()) != {"scatter_port", "gather_port"}:
                raise ValueError(
                    "OperatorImageDescriptor.scatterGatherBindings entries must use keys "
                    "{'scatter_port', 'gather_port'}"
                )
            scatterPort = binding.get("scatter_port")
            gatherPort = binding.get("gather_port")
            if (
                not isinstance(scatterPort, str)
                or not scatterPort
                or not isinstance(gatherPort, str)
                or not gatherPort
            ):
                raise ValueError(
                    "OperatorImageDescriptor.scatterGatherBindings entries must include non-empty scatter_port/gather_port"
                )
            if _SUBPORT_DELIMITER in scatterPort or _SUBPORT_DELIMITER in gatherPort:
                raise ValueError(
                    "OperatorImageDescriptor.scatterGatherBindings scatter_port/gather_port "
                    f'must not contain "{_SUBPORT_DELIMITER}"'
                )
            normalizedBindings.append(
                {
                    "scatter_port": scatterPort,
                    "gather_port": gatherPort,
                }
            )
        normalizedBindings = sorted(
            normalizedBindings,
            key=lambda entry: (entry["scatter_port"], entry["gather_port"]),
        )
        return tuple(normalizedBindings)
