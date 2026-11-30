"""Parse LORe operator port declarations out of OCI image config labels.

The build pipeline in `//bazel/lore` extracts an operator's ports from its source
and stamps them into the image as `lore.ports.ingress` / `lore.ports.egress`
labels, so the image is the source of truth for what an operator consumes and
emits. This module reads them back at publish time.

Deliberately not reused from `lumecode/lumesof/lore/sync/label_parser.py`: that
parser splits each entry on the *first* colon only, which predates the label
gaining a serialization-format field, so it reports a three-part entry
`chunk:PROTO:type.googleapis.com/pkg.ChunkRequest` as the message type
`PROTO:type.googleapis.com/pkg.ChunkRequest`. That component is not deployed, so
the defect never reached a database.
"""

from __future__ import annotations

from dataclasses import dataclass

INGRESS_LABEL = "lore.ports.ingress"
EGRESS_LABEL = "lore.ports.egress"

INGRESS_DIRECTION = "INGRESS"
EGRESS_DIRECTION = "EGRESS"

# extract_ports.py accepts only PROTO today. Anything else is rejected rather than
# dropped: the table has no column for the format, so silently accepting a JSON port
# would store a row whose encoding LORe can no longer describe.
_SUPPORTED_SERIALIZATION_FORMATS = frozenset({"PROTO"})

_ENTRY_PART_COUNT = 3


class LoreOperatorPortLabelError(ValueError):
    """A label was present but could not be parsed."""


@dataclass(frozen=True)
class LoreOperatorPort:
    port_name: str
    direction: str
    message_type: str


def operatorPortsFromImageLabels(
    labels: dict[str, str] | None,
) -> list[LoreOperatorPort] | None:
    """Return the ports declared by an image, or None if it declares none.

    None means "not a LORe operator image" -- a plain container carries no LORe
    labels and must still be pushable. An empty list means an operator that
    genuinely declares no ports in that direction, which is a different fact and is
    recorded as zero rows.
    """
    if not labels:
        return None
    if INGRESS_LABEL not in labels and EGRESS_LABEL not in labels:
        return None

    ports: list[LoreOperatorPort] = []
    for label, direction in (
        (INGRESS_LABEL, INGRESS_DIRECTION),
        (EGRESS_LABEL, EGRESS_DIRECTION),
    ):
        ports.extend(
            _portsFromLabelValue(
                rawValue=labels.get(label, ""),
                label=label,
                direction=direction,
            )
        )
    _rejectDuplicatePorts(ports)
    return ports


def _portsFromLabelValue(
    *,
    rawValue: str,
    label: str,
    direction: str,
) -> list[LoreOperatorPort]:
    if not rawValue.strip():
        return []

    ports: list[LoreOperatorPort] = []
    for rawEntry in rawValue.split(","):
        entry = rawEntry.strip()
        if not entry:
            raise LoreOperatorPortLabelError(
                f"{label} contains an empty port entry"
            )
        parts = entry.split(":")
        if len(parts) != _ENTRY_PART_COUNT:
            raise LoreOperatorPortLabelError(
                f"{label} entry '{entry}' must be "
                "'name:serialization_format:type_url'"
            )
        portName, serializationFormat, typeUrl = (part.strip() for part in parts)
        if not portName or not serializationFormat or not typeUrl:
            raise LoreOperatorPortLabelError(
                f"{label} entry '{entry}' must have a non-empty name, "
                "serialization format and type url"
            )
        if serializationFormat not in _SUPPORTED_SERIALIZATION_FORMATS:
            raise LoreOperatorPortLabelError(
                f"{label} entry '{entry}' uses unsupported serialization format "
                f"'{serializationFormat}'"
            )
        ports.append(
            LoreOperatorPort(
                port_name=portName,
                direction=direction,
                message_type=typeUrl,
            )
        )
    return ports


def _rejectDuplicatePorts(ports: list[LoreOperatorPort]) -> None:
    seen: set[tuple[str, str]] = set()
    for port in ports:
        key = (port.direction, port.port_name)
        if key in seen:
            raise LoreOperatorPortLabelError(
                f"duplicate {port.direction} port '{port.port_name}'"
            )
        seen.add(key)
