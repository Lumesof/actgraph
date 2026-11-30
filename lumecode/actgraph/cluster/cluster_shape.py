"""The only reader of cluster shape documents (CLUSTER_SHAPE_SCHEMA_DESIGN.md §4-§8, §10).

A shape is one YAML (or JSON) document of `apiVersion: shapes.lumesof.dev/v1`,
`kind: ClusterShape`. `loadShapeDocument` runs the schema design's parser
pipeline (§8), layers 1 to 3:

1. Syntax. A JSON document (text whose first non-space character is `{`, which
   includes the canonical form) is parsed with `json`; anything else with a
   strict YAML loader that keeps each string scalar's quote style
   (`shape_types.loadYamlPreservingQuotes`). Both refuse duplicate keys, and
   any string holding a lone surrogate code point. A YAML string value written
   without quotes is refused (§5: every string value is quoted in `v1`).
2. Structure. The JSON Schema of the document's own `apiVersion`: closed
   objects, every component and image role required, at most 32 extensions.
3. Typed model. Every scalar below `spec`, outside the declarations, is typed
   by its destination (`_DESTINATIONS`): a literal is parsed to its canonical
   form; `$NAME` must name a declaration of exactly that type; `$$NAME` must be
   in the provider registry with exactly that type. A declaration may not use a
   reserved provider name.

The result is the typed **symbolic** model: user and provider references stay
`Reference`s, and the declarations are kept. `canonicalDocument` serialises it
(§10) and `shapeHash` hashes that; feeding the canonical document back through
`loadShapeDocument` yields an equal model. `resolveShape` is the view every
consumer outside the loader reads: user references replaced by their
declared values and destination bounds re-checked; provider references stay
until a provider binds them.

The three built-in shapes and the schema are Bazel `data` of this library and are
found through runfiles (CLUSTER_SHAPES_DESIGN.md §4.3), never a path relative to
the working directory.
"""

from __future__ import annotations

import dataclasses
import functools
import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any

from python.runfiles import Runfiles

# `ShapeError` lives in `shape_types` and is imported back so every existing
# `from ...cluster_shape import ShapeError` keeps working.
from lumecode.actgraph.cluster.shape_types import (
    EXTENSION_ID,
    RESERVED_NAME_PREFIX,
    VARIABLE_NAME,
    STANDARD_IMAGE_SYMBOLS,
    STANDARD_PROVIDER_REGISTRY,
    ProviderRegistry,
    Reference,
    ScalarType,
    ShapeError,
    classifyReferenceCapable,
    durationMillis,
    loadYamlPreservingQuotes,
    parseLiteral,
    unquotedStringValues,
)

# PyYAML and jsonschema are imported where a document is parsed or validated,
# not here: the names, the defaults and the model are imported by every
# `lumectl` command and by the cluster renderer, and a command that only parses
# its flags, or a render handed a shape already loaded, must not need either.

API_VERSION_V1 = "shapes.lumesof.dev/v1"
KIND = "ClusterShape"

BUILTIN_SHAPE_NAMES = ("test", "small", "standard")
DEFAULT_SHAPE_NAME = "test"

SHAPES_RUNFILES_DIRECTORY = "_main/lumecode/actgraph/cluster/shapes"

# One schema per apiVersion (§3): a stored document is validated against the
# schema of its own apiVersion, so a later version adds an entry here and never
# edits v1's file.
_SCHEMA_FILES = {API_VERSION_V1: "cluster_shape.schema.json"}

_NAME_SHAPE = re.compile(r"[a-z][a-z0-9-]*")
_SURROGATE = re.compile(r"[\ud800-\udfff]")

#: A spec scalar: its canonical literal, or a reference the loader kept.
Scalar = Any


def _requireLiteral(value: Scalar, *, field: str) -> Any:
    """`value`, or ValueError when it is still a reference (the shape is not resolved)."""
    if isinstance(value, Reference):
        raise ValueError(
            f"{field} is the reference {value.text}; read a resolved shape (cluster_shape.resolveShape)"
        )
    return value


@dataclass(frozen=True)
class ResourceList:
    """One `{cpu, memory}` pair; a literal is canonical: `"<n>m"` and `"<n>"`."""

    cpu: str | Reference
    memory: str | Reference

    def cpuMillicores(self) -> int:
        return int(_requireLiteral(self.cpu, field="cpu")[:-1])

    def memoryBytes(self) -> int:
        return int(_requireLiteral(self.memory, field="memory"))


@dataclass(frozen=True)
class ResourceRequirements:
    requests: ResourceList
    limits: ResourceList


@dataclass(frozen=True)
class KubeletConfig:
    cpuManagerPolicy: str | Reference = "none"


@dataclass(frozen=True)
class ControlPool:
    machineType: str | Reference
    zones: int | Reference
    nodesPerZone: int | Reference
    kubelet: KubeletConfig


@dataclass(frozen=True)
class OpnetTiming:
    """`spec.opnet.timing` (§4.3): OpNet timing a shape may set; a literal is a canonical `duration`.

    Each field is optional. An unset `reconnectAttemptDeadline` is left to the
    built-in flag default of the binary that reads it. An unset `deliveryLease`
    gets the cluster default, `DEFAULT_OPNET_DELIVERY_LEASE_MS` in
    `components.py`, which every lease reader receives.
    """

    # Bounds one operator sidecar's reconnect attempt to a substrate replica:
    # connect, stream start and hello.
    reconnectAttemptDeadline: str | Reference | None = None
    # How long a delivery stays leased to its consumer before it is redelivered.
    deliveryLease: str | Reference | None = None

    def reconnectAttemptDeadlineMillis(self) -> int | None:
        return _durationMillisOrNone(self.reconnectAttemptDeadline, field="reconnectAttemptDeadline")

    def deliveryLeaseMillis(self) -> int | None:
        return _durationMillisOrNone(self.deliveryLease, field="deliveryLease")


def _durationMillisOrNone(value: Scalar, *, field: str) -> int | None:
    if value is None:
        return None
    return durationMillis(_requireLiteral(value, field=field))


@dataclass(frozen=True)
class OpnetSpec:
    quorum: str | Reference
    timing: OpnetTiming = OpnetTiming()


@dataclass(frozen=True)
class FlowDbStorage:
    """Per-replica Flow DB storage (§4.5); a literal is the canonical storageQuantity."""

    size: str | Reference


@dataclass(frozen=True)
class FlowDbSpec:
    profile: str | Reference
    storage: FlowDbStorage


@dataclass(frozen=True)
class AutoProvisioning:
    """The operator budget (CLUSTER_SHAPES_DESIGN.md §6.2); literals in canonical form."""

    maxCpu: str | Reference
    maxMemory: str | Reference

    def maxCpuMillicores(self) -> int:
        return int(_requireLiteral(self.maxCpu, field="maxCpu")[:-1])

    def maxMemoryBytes(self) -> int:
        return int(_requireLiteral(self.maxMemory, field="maxMemory"))


@dataclass(frozen=True)
class GpuLimit:
    type: str | Reference
    maxCount: int | Reference


@dataclass(frozen=True)
class OperatorsSpec:
    autoProvisioning: AutoProvisioning
    defaultResources: ResourceRequirements
    gpus: tuple[GpuLimit, ...]


@dataclass(frozen=True)
class ComponentsSpec:
    """One pod's resources (per replica, per instance) for every §4.6 component."""

    opnetSubstrate: ResourceRequirements
    flowDb: ResourceRequirements
    flowServer: ResourceRequirements
    opnetManager: ResourceRequirements
    clusterApiGateway: ResourceRequirements
    executorControl: ResourceRequirements
    configQuery: ResourceRequirements
    securityController: ResourceRequirements


@dataclass(frozen=True)
class ImagesSpec:
    """The fourteen standard image roles of §7.1, each an `ociImage` literal or a reference."""

    flowServer: str | Reference
    executorControl: str | Reference
    opnetManager: str | Reference
    opnetSubstrate: str | Reference
    braftOpnetSidecar: str | Reference
    configQuery: str | Reference
    flowDb: str | Reference
    flowDbHa: str | Reference
    flowDbMigration: str | Reference
    securityDbMigration: str | Reference
    securityController: str | Reference
    clusterApiGateway: str | Reference
    fakeIdentityAuthority: str | Reference
    cloudNativePgOperator: str | Reference


@dataclass(frozen=True)
class Extension:
    """One `spec.extensions` entry (§7.3): exactly an image and its resources."""

    id: str
    image: str | Reference
    resources: ResourceRequirements


@dataclass(frozen=True)
class VariableDeclaration:
    """One `spec.variables` entry (§6): a typed, concrete, canonical user value."""

    name: str
    type: ScalarType
    value: Any


@dataclass(frozen=True)
class ShapeSpec:
    controlPool: ControlPool
    opnet: OpnetSpec
    flowDb: FlowDbSpec
    operators: OperatorsSpec
    components: ComponentsSpec
    images: ImagesSpec
    # Sorted by name; a resolved shape has none.
    variables: tuple[VariableDeclaration, ...] = ()
    # Sorted by id.
    extensions: tuple[Extension, ...] = ()


@dataclass(frozen=True)
class ShapeMetadata:
    name: str
    description: str


@dataclass(frozen=True)
class ClusterShape:
    """A validated shape, every default filled and every literal canonical.

    Symbolic as loaded: a reference-capable field may hold a `Reference`.
    `resolved` marks the view `resolveShape` returns, which is never hashed or
    stored.
    """

    apiVersion: str
    kind: str
    metadata: ShapeMetadata
    spec: ShapeSpec
    resolved: bool = False


if [field.name for field in dataclasses.fields(ImagesSpec)] != [role for role, _symbol in STANDARD_IMAGE_SYMBOLS]:
    raise AssertionError("ImagesSpec's fields must be STANDARD_IMAGE_SYMBOLS' roles, in order")


@dataclass(frozen=True)
class _Destination:
    """A reference-capable field's type and bounds (§4.3)."""

    type: ScalarType
    minimum: int | None = None
    # A `duration` field's inclusive bounds, as canonical durations (`"3s"`, `"10m"`).
    durationBounds: tuple[str, str] | None = None


def _resourceDestinations(prefix: str) -> dict[str, _Destination]:
    return {
        f"{prefix}.{group}.{key}": _Destination(scalarType)
        for group in ("requests", "limits")
        for key, scalarType in (("cpu", ScalarType.CPU_QUANTITY), ("memory", ScalarType.MEMORY_QUANTITY))
    }


# Every reference-capable field, by path pattern: a GPU entry's index is `[]`
# and an extension's id is `*`. Layer 3 types each value by its entry, and
# `resolveShape` re-checks the entry's bounds after substitution.
_DESTINATIONS: dict[str, _Destination] = {
    "spec.controlPool.machineType": _Destination(ScalarType.MACHINE_TYPE),
    "spec.controlPool.zones": _Destination(ScalarType.INTEGER, minimum=1),
    "spec.controlPool.nodesPerZone": _Destination(ScalarType.INTEGER, minimum=1),
    "spec.controlPool.kubelet.cpuManagerPolicy": _Destination(ScalarType.CPU_MANAGER_POLICY),
    "spec.opnet.quorum": _Destination(ScalarType.OPNET_QUORUM),
    # Bounds (CLUSTER_SHAPE_SCHEMA_DESIGN.md §4.3). The reconnect attempt floor
    # is the operator sidecar's own minimum (500 ms), so a shape never loads with
    # a value every sidecar would refuse; past a minute an attempt stalls a
    # failover. The lease floor is 3x the substrate's 1 s raft election timeout,
    # which the OpNet server requires at startup.
    "spec.opnet.timing.reconnectAttemptDeadline": _Destination(ScalarType.DURATION, durationBounds=("500ms", "1m")),
    "spec.opnet.timing.deliveryLease": _Destination(ScalarType.DURATION, durationBounds=("3s", "10m")),
    "spec.flowDb.profile": _Destination(ScalarType.FLOW_DB_PROFILE),
    "spec.flowDb.storage.size": _Destination(ScalarType.STORAGE_QUANTITY),
    "spec.operators.autoProvisioning.maxCpu": _Destination(ScalarType.CPU_QUANTITY),
    "spec.operators.autoProvisioning.maxMemory": _Destination(ScalarType.MEMORY_QUANTITY),
    "spec.operators.gpus[].type": _Destination(ScalarType.GPU_TYPE),
    "spec.operators.gpus[].maxCount": _Destination(ScalarType.INTEGER, minimum=1),
    **_resourceDestinations("spec.operators.defaultResources"),
    **{
        key: value
        for field in dataclasses.fields(ComponentsSpec)
        for key, value in _resourceDestinations(f"spec.components.{field.name}").items()
    },
    **{f"spec.images.{role}": _Destination(ScalarType.OCI_IMAGE) for role, _symbol in STANDARD_IMAGE_SYMBOLS},
    "spec.extensions.*.image": _Destination(ScalarType.OCI_IMAGE),
    **_resourceDestinations("spec.extensions.*.resources"),
}


def _checkBounds(value: Any, destination: _Destination, *, source: str, path: str, origin: str) -> None:
    if destination.minimum is not None and isinstance(value, int) and value < destination.minimum:
        raise ShapeError(source, f"{path}: {value}{origin} is below the minimum {destination.minimum}")
    if destination.durationBounds is not None and isinstance(value, str):
        minimum, maximum = destination.durationBounds
        millis = durationMillis(value)
        if millis < durationMillis(minimum):
            raise ShapeError(source, f"{path}: {value}{origin} is below the minimum {minimum}")
        if millis > durationMillis(maximum):
            raise ShapeError(source, f"{path}: {value}{origin} is above the maximum {maximum}")


class _Typer:
    """Layer 3 for one document: types each reference-capable value by its destination."""

    def __init__(
        self, *, declarations: dict[str, VariableDeclaration], registry: ProviderRegistry, source: str
    ) -> None:
        self._declarations = declarations
        self._registry = registry
        self._source = source

    def field(self, raw: Any, *, path: str, pattern: str | None = None) -> Scalar:
        destination = _DESTINATIONS[pattern or path]
        expected = destination.type.value
        value = classifyReferenceCapable(raw, source=self._source, path=path)
        if isinstance(value, Reference):
            if value.provider:
                registered = self._registry.get(value.name)
                if registered is None:
                    raise ShapeError(
                        self._source,
                        f"{path}: expected {expected}; provider variable {value.name} is not registered by the provider",
                    )
                if registered is not destination.type:
                    raise ShapeError(
                        self._source,
                        f"{path}: expected {expected}; provider variable {value.name} has type {registered.value}",
                    )
                return value
            declaration = self._declarations.get(value.name)
            if declaration is None:
                raise ShapeError(self._source, f"{path}: expected {expected}; variable {value.name} is not declared")
            if declaration.type is not destination.type:
                raise ShapeError(
                    self._source, f"{path}: expected {expected}; variable {value.name} has type {declaration.type.value}"
                )
            return value
        literal = parseLiteral(destination.type, value, source=self._source, path=path)
        _checkBounds(literal, destination, source=self._source, path=path, origin="")
        return literal

    def resourceList(self, raw: dict[str, Any], *, path: str, pattern: str | None = None) -> ResourceList:
        pattern = pattern or path
        return ResourceList(
            cpu=self.field(raw["cpu"], path=f"{path}.cpu", pattern=f"{pattern}.cpu"),
            memory=self.field(raw["memory"], path=f"{path}.memory", pattern=f"{pattern}.memory"),
        )

    def resourceRequirements(
        self, raw: dict[str, Any], *, path: str, pattern: str | None = None
    ) -> ResourceRequirements:
        pattern = pattern or path
        return ResourceRequirements(
            requests=self.resourceList(raw["requests"], path=f"{path}.requests", pattern=f"{pattern}.requests"),
            limits=self.resourceList(raw["limits"], path=f"{path}.limits", pattern=f"{pattern}.limits"),
        )


def _refuseDuplicateJsonKeys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    document: dict[str, Any] = {}
    for key, value in pairs:
        if key in document:
            raise ValueError(f"found duplicate key {key!r}")
        document[key] = value
    return document


def _refuseJsonConstant(constant: str) -> Any:
    raise ValueError(f"{constant} is not a JSON number")


def _requireKeys(mapping: dict[Any, Any], pattern: re.Pattern[str], *, what: str, source: str, path: str) -> None:
    """Every key of `mapping` is a `str` that `pattern` matches whole, else `ShapeError` naming it.

    The schema's `propertyNames` pattern is searched, so `$` admits a trailing
    newline, and it does not apply to a YAML key that is not a string (`1`,
    `true`, `null`); this check closes both.
    """
    for key in mapping:
        if not isinstance(key, str) or pattern.fullmatch(key) is None:
            raise ShapeError(source, f"{path}: the key {key!r} is not {what} (^{pattern.pattern}$)")


def _buildDeclarations(
    raw: dict[str, Any], *, registry: ProviderRegistry, source: str
) -> dict[str, VariableDeclaration]:
    """`spec.variables`: literal-only values, typed by their declared type (§6)."""
    declarations: dict[str, VariableDeclaration] = {}
    for name, entry in raw.items():
        path = f"spec.variables.{name}"
        if name.startswith(RESERVED_NAME_PREFIX) or name in registry:
            raise ShapeError(
                source,
                f"{path}: {name} is a provider name; a document cannot declare or bind a provider variable "
                f"(names starting {RESERVED_NAME_PREFIX} and every registered provider name are reserved)",
            )
        scalarType = ScalarType.fromName(entry["type"], source=source, path=f"{path}.type")
        value = parseLiteral(scalarType, entry["value"], source=source, path=f"{path}.value")
        declarations[name] = VariableDeclaration(name=name, type=scalarType, value=value)
    return declarations


def _buildShape(document: dict[str, Any], *, source: str, registry: ProviderRegistry) -> ClusterShape:
    """The typed symbolic model of a document the schema accepted, defaults filled."""
    metadata = document["metadata"]
    if _NAME_SHAPE.fullmatch(metadata["name"]) is None:
        raise ShapeError(source, f"metadata.name: {metadata['name']!r} does not match ^[a-z][a-z0-9-]*$")
    spec = document["spec"]
    _requireKeys(spec.get("variables", {}), VARIABLE_NAME, what="a variable name", source=source, path="spec.variables")
    _requireKeys(spec.get("extensions", {}), EXTENSION_ID, what="an extension id", source=source, path="spec.extensions")
    declarations = _buildDeclarations(spec.get("variables", {}), registry=registry, source=source)
    typer = _Typer(declarations=declarations, registry=registry, source=source)
    controlPool = spec["controlPool"]
    operators = spec["operators"]
    autoProvisioning = operators["autoProvisioning"]
    components = spec["components"]
    images = spec["images"]
    kubelet = controlPool.get("kubelet", {})
    timing = spec["opnet"].get("timing", {})
    extensions = spec.get("extensions", {})
    return ClusterShape(
        apiVersion=str(document["apiVersion"]),
        kind=str(document["kind"]),
        metadata=ShapeMetadata(name=str(metadata["name"]), description=str(metadata["description"])),
        spec=ShapeSpec(
            controlPool=ControlPool(
                machineType=typer.field(controlPool["machineType"], path="spec.controlPool.machineType"),
                zones=typer.field(controlPool["zones"], path="spec.controlPool.zones"),
                nodesPerZone=typer.field(controlPool["nodesPerZone"], path="spec.controlPool.nodesPerZone"),
                kubelet=KubeletConfig(
                    cpuManagerPolicy=typer.field(
                        kubelet["cpuManagerPolicy"], path="spec.controlPool.kubelet.cpuManagerPolicy"
                    )
                    if "cpuManagerPolicy" in kubelet
                    else "none",
                ),
            ),
            opnet=OpnetSpec(
                quorum=typer.field(spec["opnet"]["quorum"], path="spec.opnet.quorum"),
                timing=OpnetTiming(
                    **{
                        field.name: typer.field(timing[field.name], path=f"spec.opnet.timing.{field.name}")
                        for field in dataclasses.fields(OpnetTiming)
                        if field.name in timing
                    }
                ),
            ),
            flowDb=FlowDbSpec(
                profile=typer.field(spec["flowDb"]["profile"], path="spec.flowDb.profile"),
                storage=FlowDbStorage(
                    size=typer.field(spec["flowDb"]["storage"]["size"], path="spec.flowDb.storage.size")
                ),
            ),
            operators=OperatorsSpec(
                autoProvisioning=AutoProvisioning(
                    maxCpu=typer.field(autoProvisioning["maxCpu"], path="spec.operators.autoProvisioning.maxCpu"),
                    maxMemory=typer.field(
                        autoProvisioning["maxMemory"], path="spec.operators.autoProvisioning.maxMemory"
                    ),
                ),
                defaultResources=typer.resourceRequirements(
                    operators["defaultResources"], path="spec.operators.defaultResources"
                ),
                gpus=tuple(
                    GpuLimit(
                        type=typer.field(
                            gpu["type"], path=f"spec.operators.gpus[{index}].type", pattern="spec.operators.gpus[].type"
                        ),
                        maxCount=typer.field(
                            gpu["maxCount"],
                            path=f"spec.operators.gpus[{index}].maxCount",
                            pattern="spec.operators.gpus[].maxCount",
                        ),
                    )
                    for index, gpu in enumerate(operators.get("gpus", []))
                ),
            ),
            components=ComponentsSpec(
                **{
                    field.name: typer.resourceRequirements(
                        components[field.name], path=f"spec.components.{field.name}"
                    )
                    for field in dataclasses.fields(ComponentsSpec)
                }
            ),
            images=ImagesSpec(
                **{
                    role: typer.field(images[role], path=f"spec.images.{role}")
                    for role, _symbol in STANDARD_IMAGE_SYMBOLS
                }
            ),
            variables=tuple(declarations[name] for name in sorted(declarations)),
            extensions=tuple(
                Extension(
                    id=extensionId,
                    image=typer.field(
                        extensions[extensionId]["image"],
                        path=f"spec.extensions.{extensionId}.image",
                        pattern="spec.extensions.*.image",
                    ),
                    resources=typer.resourceRequirements(
                        extensions[extensionId]["resources"],
                        path=f"spec.extensions.{extensionId}.resources",
                        pattern="spec.extensions.*.resources",
                    ),
                )
                for extensionId in sorted(extensions)
            ),
        ),
    )


def _resolveNode(
    node: Any, *, path: str, pattern: str, declarations: dict[str, VariableDeclaration], source: str
) -> Any:
    """`node` with every user reference below it replaced and every bound re-checked."""
    if isinstance(node, Reference) or not (dataclasses.is_dataclass(node) or isinstance(node, tuple)):
        destination = _DESTINATIONS.get(pattern)
        if destination is None:
            return node
        if isinstance(node, Reference):
            if node.provider:
                # Bound by the provider later (layer 5), never here.
                return node
            declaration = declarations.get(node.name)
            if declaration is None:
                raise ShapeError(source, f"{path}: expected {destination.type.value}; variable {node.name} is not declared")
            if declaration.type is not destination.type:
                raise ShapeError(
                    source,
                    f"{path}: expected {destination.type.value}; variable {node.name} has type {declaration.type.value}",
                )
            value = parseLiteral(destination.type, declaration.value, source=source, path=path)
            _checkBounds(value, destination, source=source, path=path, origin=f" (variable {node.name})")
            return value
        _checkBounds(node, destination, source=source, path=path, origin="")
        if destination.type in (ScalarType.MACHINE_TYPE, ScalarType.GPU_TYPE) and node == "":
            raise ShapeError(source, f"{path}: a {destination.type.value} must not be empty")
        return node
    if isinstance(node, tuple):
        if path == "spec.operators.gpus":
            return tuple(
                _resolveNode(item, path=f"{path}[{index}]", pattern=f"{pattern}[]", declarations=declarations, source=source)
                for index, item in enumerate(node)
            )
        if path == "spec.extensions":
            return tuple(
                _resolveNode(item, path=f"{path}.{item.id}", pattern=f"{pattern}.*", declarations=declarations, source=source)
                for item in node
            )
        return node
    changes = {}
    for field in dataclasses.fields(node):
        if field.name in ("id", "variables"):
            continue
        changes[field.name] = _resolveNode(
            getattr(node, field.name),
            path=f"{path}.{field.name}",
            pattern=f"{pattern}.{field.name}",
            declarations=declarations,
            source=source,
        )
    return dataclasses.replace(node, **changes)


def resolveShape(shape: ClusterShape) -> ClusterShape:
    """The view every consumer reads: each user reference replaced by its value.

    Returns a copy with every `$NAME` replaced by its declaration's canonical
    value, the destination bounds re-checked after substitution (§4.3: `zones`,
    `nodesPerZone` and a GPU's `maxCount` at least 1, a machine or GPU type not
    empty), `variables=()` and `resolved=True`. Provider references (`$$NAME`)
    stay: a provider binds them. Idempotent: a resolved shape is returned
    unchanged. A resolved shape is never hashed or stored (`canonicalDocument`
    refuses it). Raises `ShapeError` naming the path.
    """
    if shape.resolved:
        return shape
    declarations = {declaration.name: declaration for declaration in shape.spec.variables}
    spec = _resolveNode(
        shape.spec, path="spec", pattern="spec", declarations=declarations, source=f"shape {shape.metadata.name!r}"
    )
    return dataclasses.replace(shape, spec=dataclasses.replace(spec, variables=()), resolved=True)


def _runfilesPath(fileName: str) -> str:
    runfilesPath = f"{SHAPES_RUNFILES_DIRECTORY}/{fileName}"
    runfiles = Runfiles.Create()
    resolved = runfiles.Rlocation(runfilesPath) if runfiles is not None else None
    if not resolved:
        raise ShapeError(runfilesPath, "not in the runfiles; depend on //lumecode/actgraph/cluster:cluster_shape")
    return resolved


def _readRunfile(fileName: str) -> tuple[str, str]:
    path = _runfilesPath(fileName)
    with open(path, encoding="utf-8") as handle:
        return path, handle.read()


@functools.cache
def _validator(apiVersion: str) -> jsonschema.protocols.Validator:
    import jsonschema

    _path, text = _readRunfile(_SCHEMA_FILES[apiVersion])
    schema = json.loads(text)
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


def _formatPath(error: jsonschema.ValidationError) -> str:
    parts = [str(part) if not isinstance(part, int) else f"[{part}]" for part in error.absolute_path]
    return ".".join(parts).replace(".[", "[") or "(document)"


def _refuseSurrogates(value: Any, *, source: str, path: str) -> None:
    """Refuse any string (key or value) holding a code point in U+D800-U+DFFF.

    Both parsers turn a lone `\\ud83d` escape into a lone surrogate, which no
    UTF-8 text can hold: it would make a model that cannot be encoded.
    """
    if isinstance(value, str):
        if _SURROGATE.search(value) is not None:
            raise ShapeError(source, f"{path}: the string holds a lone surrogate code point (U+D800-U+DFFF)")
    elif isinstance(value, dict):
        for key, item in value.items():
            keyPath = f"{path}.{key}" if path != "(document)" else f"{key}"
            _refuseSurrogates(key, source=source, path=keyPath)
            _refuseSurrogates(item, source=source, path=keyPath)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _refuseSurrogates(item, source=source, path=f"{path}[{index}]")


def _parseSingleDocument(text: str, *, source: str) -> dict[str, Any]:
    """Layer 1: syntax, duplicates, surrogates, and the quote rule.

    Anything the parsers or the walks below raise besides `ShapeError` (an
    integer past CPython's digit limit, a self-referencing alias that recurses
    without end) is a document that cannot be read, refused as one.
    """
    try:
        document = _parseDocument(text, source=source)
        _refuseSurrogates(document, source=source, path="(document)")
        unquoted = unquotedStringValues(document)
        if unquoted:
            raise ShapeError(
                source,
                f"string values must be quoted in v1; unquoted at: {', '.join(unquoted)}",
            )
        # The quote style has done its work: later layers see plain strings, as JSON gives.
        return _plainStrings(document)
    except ShapeError:
        raise
    except (ValueError, RecursionError) as error:
        raise ShapeError(source, f"not a valid shape document: {type(error).__name__}: {error}") from None


def _plainStrings(value: Any) -> Any:
    """`value` with every `str` subclass (a `YamlString`) a plain `str`, keys included."""
    if isinstance(value, str):
        return str(value)
    if isinstance(value, dict):
        return {_plainStrings(key): _plainStrings(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plainStrings(item) for item in value]
    return value


def _parseDocument(text: str, *, source: str) -> Any:
    if text.lstrip().startswith("{"):
        try:
            # `json.loads` reads exactly one document; trailing text is an error.
            document = json.loads(
                text, object_pairs_hook=_refuseDuplicateJsonKeys, parse_constant=_refuseJsonConstant
            )
        except ValueError as error:
            raise ShapeError(source, f"not a valid JSON shape document: {error}") from None
        if not isinstance(document, dict):
            raise ShapeError(source, f"the document must be a mapping, not {type(document).__name__}")
        return document
    return loadYamlPreservingQuotes(text, source=source)


def loadShapeDocument(
    text: str, *, source: str, providerRegistry: ProviderRegistry = STANDARD_PROVIDER_REGISTRY
) -> ClusterShape:
    """Parse, validate and type one shape document (YAML or JSON): §8 layers 1-3.

    Text whose first non-space character is `{` is JSON and is parsed with
    `json`; anything else is YAML under the core schema, every string value
    quoted. Both go through the same schema and the same typed model.

    `source` names the document in every refusal: a path, or a description of
    where a stored document came from. `providerRegistry` is the provider's
    typed registry of its `$$` names; the default is the fourteen standard image
    symbols, each `ociImage`.

    Returns the symbolic model. User values are concrete, so their destination
    bounds are checked here too (through `resolveShape`, whose view is
    discarded): a shape that loads always resolves.
    """
    document = _parseSingleDocument(text, source=source)
    apiVersion = document.get("apiVersion")
    if not isinstance(apiVersion, str) or apiVersion not in _SCHEMA_FILES:
        known = ", ".join(sorted(_SCHEMA_FILES))
        raise ShapeError(source, f"apiVersion {apiVersion!r} has no schema; known: {known}")
    import jsonschema

    error = jsonschema.exceptions.best_match(_validator(apiVersion).iter_errors(document))
    if error is not None:
        raise ShapeError(source, f"{_formatPath(error)}: {error.message}")
    shape = _buildShape(document, source=source, registry=providerRegistry)
    try:
        resolveShape(shape)
    except ShapeError as error:
        raise ShapeError(source, error.reason) from None
    return shape


def _loadNamedShape(text: str, *, source: str, name: str) -> ClusterShape:
    shape = loadShapeDocument(text, source=source)
    if shape.metadata.name != name:
        raise ShapeError(source, f"metadata.name is {shape.metadata.name!r}, but the shape was loaded as {name!r}")
    return shape


@functools.cache
def loadBuiltinShape(name: str) -> ClusterShape:
    """One of `BUILTIN_SHAPE_NAMES`, read from this library's runfiles."""
    if name not in BUILTIN_SHAPE_NAMES:
        raise ShapeError(name, f"unknown shape; the built-in shapes are {', '.join(BUILTIN_SHAPE_NAMES)}")
    path, text = _readRunfile(f"{name}.yaml")
    return _loadNamedShape(text, source=path, name=name)


def parseResourceList(raw: dict[str, Any], *, source: str) -> ResourceList:
    """A manifest's `{cpu, memory}` quantities in the shape model's canonical form.

    For a workload outside the shape (a vendored manifest, a fixed pod) whose
    requests are counted beside the shape's. Raises `ShapeError` for a
    missing or malformed quantity. Literal only: no reference is interpreted.
    """
    for key in ("cpu", "memory"):
        if not isinstance(raw.get(key), str):
            raise ShapeError(source, f"resources.{key}: expected a quantity, got {raw.get(key)!r}")
    return ResourceList(
        cpu=parseLiteral(ScalarType.CPU_QUANTITY, raw["cpu"], source=source, path="resources.cpu"),
        memory=parseLiteral(ScalarType.MEMORY_QUANTITY, raw["memory"], source=source, path="resources.memory"),
    )


def _canonicalScalar(value: Scalar) -> Any:
    return value.text if isinstance(value, Reference) else value


def _canonicalResources(resources: ResourceRequirements) -> dict[str, Any]:
    return {
        group: {"cpu": _canonicalScalar(resourceList.cpu), "memory": _canonicalScalar(resourceList.memory)}
        for group, resourceList in (("requests", resources.requests), ("limits", resources.limits))
    }


def _canonicalOpnet(opnet: OpnetSpec) -> dict[str, Any]:
    """`opnet`; `timing` carries only the fields the shape sets, and is left out when it sets none.

    An absent timing field has no shape default to materialise: the reading
    binary's flag default applies. Leaving it out keeps the hash of every shape
    written before `timing` existed.
    """
    canonical: dict[str, Any] = {"quorum": _canonicalScalar(opnet.quorum)}
    timing = {
        field.name: _canonicalScalar(getattr(opnet.timing, field.name))
        for field in dataclasses.fields(OpnetTiming)
        if getattr(opnet.timing, field.name) is not None
    }
    if timing:
        canonical["timing"] = timing
    return canonical


def _canonicalDict(shape: ClusterShape) -> dict[str, Any]:
    """The §10 canonical content: every default materialised, references as their text."""
    spec = shape.spec
    controlPool = spec.controlPool
    autoProvisioning = spec.operators.autoProvisioning
    return {
        "apiVersion": shape.apiVersion,
        "kind": shape.kind,
        "metadata": {"name": shape.metadata.name, "description": shape.metadata.description},
        "spec": {
            "variables": {
                declaration.name: {"type": declaration.type.value, "value": declaration.value}
                for declaration in spec.variables
            },
            "controlPool": {
                "machineType": _canonicalScalar(controlPool.machineType),
                "zones": _canonicalScalar(controlPool.zones),
                "nodesPerZone": _canonicalScalar(controlPool.nodesPerZone),
                "kubelet": {"cpuManagerPolicy": _canonicalScalar(controlPool.kubelet.cpuManagerPolicy)},
            },
            "opnet": _canonicalOpnet(spec.opnet),
            "flowDb": {
                "profile": _canonicalScalar(spec.flowDb.profile),
                "storage": {"size": _canonicalScalar(spec.flowDb.storage.size)},
            },
            "operators": {
                "autoProvisioning": {
                    "maxCpu": _canonicalScalar(autoProvisioning.maxCpu),
                    "maxMemory": _canonicalScalar(autoProvisioning.maxMemory),
                },
                "defaultResources": _canonicalResources(spec.operators.defaultResources),
                "gpus": [
                    {"type": _canonicalScalar(gpu.type), "maxCount": _canonicalScalar(gpu.maxCount)}
                    for gpu in spec.operators.gpus
                ],
            },
            "components": {
                field.name: _canonicalResources(getattr(spec.components, field.name))
                for field in dataclasses.fields(ComponentsSpec)
            },
            "images": {
                field.name: _canonicalScalar(getattr(spec.images, field.name)) for field in dataclasses.fields(ImagesSpec)
            },
            "extensions": {
                extension.id: {
                    "image": _canonicalScalar(extension.image),
                    "resources": _canonicalResources(extension.resources),
                }
                for extension in spec.extensions
            },
        },
    }


def canonicalDocument(shape: ClusterShape) -> str:
    """The §10 canonical form of a symbolic shape: sorted keys, no whitespace, ASCII only.

    User references stay references, and the declarations carry their values;
    provider symbols stay symbols. Raises ValueError for a resolved shape: a
    resolved view is never hashed or stored.
    """
    if shape.resolved:
        raise ValueError(
            f"shape {shape.metadata.name!r} is a resolved view; only the symbolic shape is hashed or stored"
        )
    return json.dumps(_canonicalDict(shape), sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def shapeHash(shape: ClusterShape) -> str:
    """Lowercase hex SHA-256 of the canonical document's bytes."""
    return hashlib.sha256(canonicalDocument(shape).encode("utf-8")).hexdigest()
