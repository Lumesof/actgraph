"""Typed scalars of Cluster Shape Schema v1 (CLUSTER_SHAPE_SCHEMA_DESIGN.md §5, §6, §8).

The closed registry of the thirteen scalar types, each type's literal parser and
canonical form, the whole-scalar reference grammar (`$NAME`, `$$NAME`), and a
strict YAML composer that keeps whether each string scalar was quoted, so a
caller can refuse an unquoted YAML string value (§8 layer 1).

Pure functions: nothing here reads a document's declarations. The standard
provider registry (§7.1's fourteen image symbols, each typed `ociImage`) lives
here so the loader and `release_images` share one copy. `ShapeError` and the
quantity grammar live here and are re-exported by `cluster_shape`.
"""

from __future__ import annotations

import decimal
import enum
import functools
import re
import types
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

# PyYAML is imported where a document is parsed, not here: `cluster_shape`
# imports this module, and its importers must not need PyYAML (see there).


class ShapeError(ValueError):
    """A shape document refused, naming where it came from and why (§4.2)."""

    def __init__(self, source: str, reason: str) -> None:
        super().__init__(f"{source}: {reason}")
        self.source = source
        self.reason = reason


# The schema's quantity pattern, applied again with fullmatch: JSON Schema
# patterns are searched, and Python's `$` also matches before a trailing newline.
_QUANTITY_SHAPE = re.compile(r"(?P<number>[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?P<suffix>m|k|M|G|T|P|E|Ki|Mi|Gi|Ti|Pi|Ei)?")
_SUFFIX_MULTIPLIERS = {
    "": decimal.Decimal(1),
    "m": decimal.Decimal("0.001"),
    "k": decimal.Decimal(10) ** 3,
    "M": decimal.Decimal(10) ** 6,
    "G": decimal.Decimal(10) ** 9,
    "T": decimal.Decimal(10) ** 12,
    "P": decimal.Decimal(10) ** 15,
    "E": decimal.Decimal(10) ** 18,
    "Ki": decimal.Decimal(2) ** 10,
    "Mi": decimal.Decimal(2) ** 20,
    "Gi": decimal.Decimal(2) ** 30,
    "Ti": decimal.Decimal(2) ** 40,
    "Pi": decimal.Decimal(2) ** 50,
    "Ei": decimal.Decimal(2) ** 60,
}
# A quantity's number part, in characters. Generous for any real quantity, and
# it keeps the canonical integer far below CPython's int-to-str digit limit.
_MAX_QUANTITY_NUMBER_LENGTH = 64

_MERGE_TAG = "tag:yaml.org,2002:merge"
_BOOL_TAG = "tag:yaml.org,2002:bool"
_INT_TAG = "tag:yaml.org,2002:int"
_FLOAT_TAG = "tag:yaml.org,2002:float"
_STR_TAG = "tag:yaml.org,2002:str"
_TIMESTAMP_TAG = "tag:yaml.org,2002:timestamp"
# Tags PyYAML's SafeLoader constructs that YAML 1.2's core schema does not have;
# the quote-preserving composer refuses them.
_NON_CORE_TAGS = tuple(
    f"tag:yaml.org,2002:{name}" for name in ("pairs", "omap", "set", "binary", "timestamp")
)

# Storage serialises in the largest of these units that divides it exactly (§5).
_STORAGE_UNITS = (("Gi", 2**30), ("Mi", 2**20), ("Ki", 2**10))
_STORAGE_CANONICAL = re.compile(r"(?P<number>0|[1-9][0-9]*)(?P<suffix>Gi|Mi|Ki)?")

_CPU_MANAGER_POLICIES = frozenset({"none", "static"})
_OPNET_QUORUMS = frozenset({"1/1", "2/3", "3/5"})
_FLOW_DB_PROFILES = frozenset({"single", "durable", "ha"})

# §5 `duration`: a positive whole number of milliseconds, seconds or minutes.
# It serialises in the largest of these units that divides it exactly.
_DURATION_SHAPE = re.compile(r"(?P<number>[1-9][0-9]*)(?P<unit>ms|s|m)")
_DURATION_UNITS_MILLIS = (("m", 60_000), ("s", 1_000), ("ms", 1))
# A duration is a timing knob: a day is far past any value one could mean, and
# the bound keeps the millisecond count inside a 64-bit flag.
_MAX_DURATION_MILLIS = 86_400_000

# OCI Distribution reference structure (§5). A registry host is the first path
# component only when it contains `.` or `:` or is `localhost` (the lookahead);
# otherwise that component is part of the lowercase repository. A selector
# follows: a tag, a sha256 digest, or a tag followed by a digest (the standard
# `repo:tag@sha256:...` form, which pins the content while keeping the tag that
# CloudNativePG reads to detect upgrades; both named groups are then set).
_OCI_DOMAIN_COMPONENT = r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?"
_OCI_HOST = rf"{_OCI_DOMAIN_COMPONENT}(?:\.{_OCI_DOMAIN_COMPONENT})*(?::[0-9]+)?"
_OCI_PATH_COMPONENT = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
_OCI_TAG = r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}"
_OCI_DIGEST = r"sha256:[0-9a-f]{64}"
_OCI_REFERENCE = re.compile(
    rf"(?:(?=[^/]*[.:]|localhost/)(?P<host>{_OCI_HOST})/)?"
    rf"(?P<repository>{_OCI_PATH_COMPONENT}(?:/{_OCI_PATH_COMPONENT})*)"
    rf"(?=[:@])(?::(?P<tag>{_OCI_TAG}))?(?:@(?P<digest>{_OCI_DIGEST}))?"
)

# §6: a variable name, and a reference that consumes the whole scalar.
_VARIABLE_NAME = r"[A-Z][A-Z0-9_]{0,63}"
VARIABLE_NAME = re.compile(_VARIABLE_NAME)
_REFERENCE = re.compile(rf"(?P<sigil>\$\$?)(?P<name>{_VARIABLE_NAME})")

# §7.3: an extension id is a qualified lowercase DNS-style group, a slash and a
# version `v<N>`, `v<N>alpha<N>` or `v<N>beta<N>` (positive integers).
_DNS_LABEL = r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?"
EXTENSION_ID = re.compile(rf"{_DNS_LABEL}(?:\.{_DNS_LABEL})+/v[1-9][0-9]*(?:(?:alpha|beta)[1-9][0-9]*)?")


class ScalarType(enum.Enum):
    """The closed registry of §5; each value is the declared-type spelling."""

    STRING = "string"
    BOOLEAN = "boolean"
    INTEGER = "integer"
    CPU_QUANTITY = "cpuQuantity"
    MEMORY_QUANTITY = "memoryQuantity"
    STORAGE_QUANTITY = "storageQuantity"
    OCI_IMAGE = "ociImage"
    MACHINE_TYPE = "machineType"
    GPU_TYPE = "gpuType"
    CPU_MANAGER_POLICY = "cpuManagerPolicy"
    OPNET_QUORUM = "opnetQuorum"
    FLOW_DB_PROFILE = "flowDbProfile"
    DURATION = "duration"

    @classmethod
    def fromName(cls, name: object, *, source: str, path: str) -> ScalarType:
        """The type a declaration names, or `ShapeError` for an unknown name."""
        for scalarType in cls:
            if isinstance(name, str) and name == scalarType.value:
                return scalarType
        known = ", ".join(scalarType.value for scalarType in cls)
        raise ShapeError(source, f"{path}: {name!r} is not a type; the types are {known}")


#: The fourteen `v1` standard image roles and their provider symbols (no `$$`
#: sigil), in the order of CLUSTER_SHAPE_SCHEMA_DESIGN.md §7.1's table. The one
#: copy: `release_images.STANDARD_IMAGE_ROLES` and the loader's default provider
#: registry are both built from it.
STANDARD_IMAGE_SYMBOLS: tuple[tuple[str, str], ...] = (
    ("flowServer", "LUMESOF_FLOW_SERVER"),
    ("executorControl", "LUMESOF_EXECUTOR_CONTROL"),
    ("opnetManager", "LUMESOF_OPNET_MANAGER"),
    ("opnetSubstrate", "LUMESOF_OPNET_SUBSTRATE"),
    ("braftOpnetSidecar", "LUMESOF_BRAFT_OPNET_SIDECAR"),
    ("configQuery", "LUMESOF_CONFIG_QUERY"),
    ("flowDb", "LUMESOF_FLOW_DB"),
    ("flowDbHa", "LUMESOF_FLOW_DB_HA"),
    ("flowDbMigration", "LUMESOF_FLOW_DB_MIGRATION"),
    ("securityDbMigration", "LUMESOF_SECURITY_DB_MIGRATION"),
    ("securityController", "LUMESOF_SECURITY_CONTROLLER"),
    ("clusterApiGateway", "LUMESOF_CLUSTER_API_GATEWAY"),
    ("fakeIdentityAuthority", "LUMESOF_FAKE_IDENTITY_AUTHORITY"),
    ("cloudNativePgOperator", "LUMESOF_CLOUDNATIVE_PG_OPERATOR"),
)

#: A provider's typed registry of its `$$` names (§6): symbol (no sigil) -> type.
ProviderRegistry = Mapping[str, ScalarType]

#: The registry every caller uses today: each standard image symbol, typed
#: `ociImage`. Read-only, so no caller can widen it for everyone.
STANDARD_PROVIDER_REGISTRY: ProviderRegistry = types.MappingProxyType(
    {symbol: ScalarType.OCI_IMAGE for _role, symbol in STANDARD_IMAGE_SYMBOLS}
)

#: Names a document may never declare (§6): the provider's reserved namespace.
RESERVED_NAME_PREFIX = "LUMESOF_"


def _parseQuantity(text: str, *, scale: int, source: str, path: str) -> int:
    """`text` times `scale`, rounded up to an integer; exact decimal arithmetic."""
    match = _QUANTITY_SHAPE.fullmatch(text)
    if match is None:
        raise ShapeError(source, f"{path}: {text!r} is not a quantity: expected a decimal number with an "
            f"optional suffix (m, k, M, G, T, P, E, Ki, Mi, Gi, Ti, Pi, Ei)")
    number = match.group("number")
    if len(number) > _MAX_QUANTITY_NUMBER_LENGTH:
        raise ShapeError(
            source,
            f"{path}: the quantity's number is {len(number)} characters long; "
            f"at most {_MAX_QUANTITY_NUMBER_LENGTH} are allowed",
        )
    multiplier = _SUFFIX_MULTIPLIERS[match.group("suffix") or ""]
    # Enough precision that no product is rounded, and Inexact trapped so a
    # rounding would raise instead of silently changing the value.
    context = decimal.Context(prec=len(number) + 64, traps=[decimal.Inexact, decimal.InvalidOperation])
    value = context.multiply(context.multiply(decimal.Decimal(number), multiplier), decimal.Decimal(scale))
    return int(value.to_integral_value(rounding=decimal.ROUND_CEILING, context=context))


def _parseExactBytes(text: str, *, source: str, path: str) -> int:
    """A storage quantity in bytes; a fractional byte count is refused, not rounded (§5)."""
    match = _QUANTITY_SHAPE.fullmatch(text)
    if match is None:
        raise ShapeError(source, f"{path}: {text!r} is not a quantity: expected a decimal number with an "
            f"optional suffix (m, k, M, G, T, P, E, Ki, Mi, Gi, Ti, Pi, Ei)")
    number = match.group("number")
    if len(number) > _MAX_QUANTITY_NUMBER_LENGTH:
        raise ShapeError(
            source,
            f"{path}: the quantity's number is {len(number)} characters long; "
            f"at most {_MAX_QUANTITY_NUMBER_LENGTH} are allowed",
        )
    multiplier = _SUFFIX_MULTIPLIERS[match.group("suffix") or ""]
    context = decimal.Context(prec=len(number) + 64, traps=[decimal.Inexact, decimal.InvalidOperation])
    value = context.multiply(decimal.Decimal(number), multiplier)
    if value != value.to_integral_value(context=context):
        raise ShapeError(source, f"{path}: {text!r} is not a whole number of bytes")
    return int(value)


def _canonicalStorage(byteCount: int) -> str:
    if byteCount == 0:
        return "0"
    for suffix, unit in _STORAGE_UNITS:
        if byteCount % unit == 0:
            return f"{byteCount // unit}{suffix}"
    return str(byteCount)


def storageBytes(canonical: str) -> int:
    """The byte count of a canonical storageQuantity (`"<n>Gi"`, `"<n>Mi"`, `"<n>Ki"` or `"<n>"`)."""
    match = _STORAGE_CANONICAL.fullmatch(canonical)
    if match is None:
        raise ValueError(f"{canonical!r} is not a canonical storageQuantity")
    units = dict(_STORAGE_UNITS)
    byteCount = int(match.group("number")) * units.get(match.group("suffix") or "", 1)
    if _canonicalStorage(byteCount) != canonical:
        raise ValueError(
            f"{canonical!r} is not a canonical storageQuantity; the canonical form is {_canonicalStorage(byteCount)!r}"
        )
    return byteCount


def _canonicalDuration(millis: int) -> str:
    for suffix, unit in _DURATION_UNITS_MILLIS:
        if millis % unit == 0:
            return f"{millis // unit}{suffix}"
    raise AssertionError("every duration is a whole number of milliseconds")


def _parseDuration(text: str, *, source: str, path: str) -> str:
    """A `duration` literal in its canonical form: `"2000ms"` is `"2s"` (§5)."""
    match = _DURATION_SHAPE.fullmatch(text)
    if match is None:
        raise ShapeError(
            source,
            f"{path}: {text!r} is not a duration: expected a positive whole number "
            f"followed by ms, s or m (for example \"500ms\", \"2s\")",
        )
    number = match.group("number")
    if len(number) > len(str(_MAX_DURATION_MILLIS)):
        raise ShapeError(source, f"{path}: {text!r} is longer than a day")
    millis = int(number) * dict(_DURATION_UNITS_MILLIS)[match.group("unit")]
    if millis > _MAX_DURATION_MILLIS:
        raise ShapeError(source, f"{path}: {text!r} is longer than a day")
    return _canonicalDuration(millis)


def durationMillis(canonical: str) -> int:
    """The millisecond count of a canonical `duration` (`"500ms"`, `"2s"`, `"1m"`)."""
    match = _DURATION_SHAPE.fullmatch(canonical)
    if match is None:
        raise ValueError(f"{canonical!r} is not a canonical duration")
    millis = int(match.group("number")) * dict(_DURATION_UNITS_MILLIS)[match.group("unit")]
    if _canonicalDuration(millis) != canonical:
        raise ValueError(
            f"{canonical!r} is not a canonical duration; the canonical form is {_canonicalDuration(millis)!r}"
        )
    return millis


def _requireStr(scalarType: ScalarType, value: object, *, source: str, path: str) -> str:
    if not isinstance(value, str):
        raise ShapeError(source, f"{path}: expected {scalarType.value}, got {type(value).__name__} {value!r}")
    return str(value)


def _requireMember(scalarType: ScalarType, text: str, members: frozenset[str], *, source: str, path: str) -> str:
    if text not in members:
        allowed = ", ".join(repr(member) for member in sorted(members))
        raise ShapeError(source, f"{path}: {text!r} is not a {scalarType.value}; allowed: {allowed}")
    return text


def _parseOciImage(text: str, *, source: str, path: str) -> str:
    if _OCI_REFERENCE.fullmatch(text) is None:
        raise ShapeError(
            source,
            f"{path}: {text!r} is not an ociImage: expected [host[:port]/]lowercase/repository "
            f"followed by a tag (:tag), a sha256 digest (@sha256:<64 lowercase hex>), or a tag "
            f"followed by a digest (:tag@sha256:<64 lowercase hex>), with no scheme, "
            f"credentials, query or fragment",
        )
    return text


def parseLiteral(scalarType: ScalarType, value: object, *, source: str, path: str) -> object:
    """The canonical value of a literal of `scalarType`, or `ShapeError` (§5).

    There is no coercion: `"3"` is not an integer, `True` is not an integer,
    `"true"` is not a boolean, and a native number is not a quantity. A string
    result is always a plain `str`, never a `YamlString`.
    """
    if scalarType is ScalarType.BOOLEAN:
        if not isinstance(value, bool):
            raise ShapeError(source, f"{path}: expected boolean, got {type(value).__name__} {value!r}")
        return value
    if scalarType is ScalarType.INTEGER:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ShapeError(source, f"{path}: expected integer, got {type(value).__name__} {value!r}")
        return value
    text = _requireStr(scalarType, value, source=source, path=path)
    if scalarType is ScalarType.STRING:
        return text
    if scalarType in (ScalarType.MACHINE_TYPE, ScalarType.GPU_TYPE):
        if not text:
            raise ShapeError(source, f"{path}: a {scalarType.value} must not be empty")
        return text
    if scalarType is ScalarType.CPU_QUANTITY:
        return f"{_parseQuantity(text, scale=1000, source=source, path=path)}m"
    if scalarType is ScalarType.MEMORY_QUANTITY:
        return str(_parseQuantity(text, scale=1, source=source, path=path))
    if scalarType is ScalarType.STORAGE_QUANTITY:
        return _canonicalStorage(_parseExactBytes(text, source=source, path=path))
    if scalarType is ScalarType.OCI_IMAGE:
        return _parseOciImage(text, source=source, path=path)
    if scalarType is ScalarType.CPU_MANAGER_POLICY:
        return _requireMember(scalarType, text, _CPU_MANAGER_POLICIES, source=source, path=path)
    if scalarType is ScalarType.OPNET_QUORUM:
        return _requireMember(scalarType, text, _OPNET_QUORUMS, source=source, path=path)
    if scalarType is ScalarType.FLOW_DB_PROFILE:
        return _requireMember(scalarType, text, _FLOW_DB_PROFILES, source=source, path=path)
    if scalarType is ScalarType.DURATION:
        return _parseDuration(text, source=source, path=path)
    raise AssertionError(f"unhandled scalar type {scalarType}")


@dataclass(frozen=True)
class Reference:
    """A whole-scalar reference (§6): `$NAME` (user) or `$$NAME` (provider)."""

    provider: bool
    name: str

    @property
    def text(self) -> str:
        return f"{'$$' if self.provider else '$'}{self.name}"


def parseReference(text: object) -> Reference | None:
    """The reference `text` is exactly, or `None` when it is not one."""
    if not isinstance(text, str):
        return None
    match = _REFERENCE.fullmatch(text)
    if match is None:
        return None
    return Reference(provider=match.group("sigil") == "$$", name=match.group("name"))


def classifyReferenceCapable(value: object, *, source: str, path: str) -> Reference | object:
    """A reference-capable field's value: a `Reference`, or the literal unchanged.

    A string that is exactly a reference is a reference in any quote style or
    in JSON. Any other string holding `$` is refused: there is no interpolation.
    The literal is typed later by `parseLiteral`.
    """
    reference = parseReference(value)
    if reference is not None:
        return reference
    if isinstance(value, str) and "$" in value:
        raise ShapeError(
            source,
            f"{path}: {value!r} is not a reference ($NAME or $$NAME with NAME matching "
            f"^[A-Z][A-Z0-9_]{{0,63}}$); interpolation is not supported; use a whole-scalar reference",
        )
    return value


class YamlString(str):
    """A string scalar from YAML, remembering whether it was written quoted."""

    quoted: bool

    def __new__(cls, value: str, *, quoted: bool) -> YamlString:
        instance = super().__new__(cls, value)
        instance.quoted = quoted
        return instance

    def __getnewargs_ex__(self) -> tuple[tuple[str], dict[str, bool]]:
        # copy, deepcopy, pickle and `dataclasses.asdict` (which deep-copies
        # leaves) rebuild a str subclass through `__new__`; `quoted` is keyword-only.
        return (str(self),), {"quoted": self.quoted}


@functools.cache
def _strictSafeLoader() -> type:
    """The loader class, built on first use so that importing this module needs no PyYAML."""
    import yaml

    class _StrictSafeLoader(yaml.SafeLoader):
        """PyYAML's safe loader, refusing a duplicate key at any level.

        PyYAML keeps the last of two equal keys, which would silently drop a value.
        Merge keys (`<<`) are refused too: they are YAML 1.1, outside the core
        schema, and exist to let one mapping override another's keys.
        """

        def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
            if not isinstance(node, yaml.MappingNode):
                raise yaml.constructor.ConstructorError(
                    None, None, f"expected a mapping node, but found {node.id}", node.start_mark
                )
            seen: set[Any] = set()
            for keyNode, _valueNode in node.value:
                if keyNode.tag == _MERGE_TAG:
                    raise yaml.constructor.ConstructorError(
                        "while constructing a mapping",
                        node.start_mark,
                        "merge keys (<<) are not part of YAML's core schema",
                        keyNode.start_mark,
                    )
                key = self.construct_object(keyNode, deep=True)
                try:
                    duplicate = key in seen
                except TypeError:
                    raise yaml.constructor.ConstructorError(
                        "while constructing a mapping", node.start_mark, "found an unhashable key", keyNode.start_mark
                    ) from None
                if duplicate:
                    raise yaml.constructor.ConstructorError(
                        "while constructing a mapping",
                        node.start_mark,
                        f"found duplicate key {key!r}",
                        keyNode.start_mark,
                    )
                seen.add(key)
            return super().construct_mapping(node, deep=deep)

    # Plain scalars resolve by YAML 1.2's core schema, not PyYAML's YAML 1.1 rules:
    # no sexagesimal (`1:30`), no `_` separators (`1_0`), no octal by a leading zero
    # (`010`, refused here rather than read as 10), no yes/no/on/off booleans. A
    # scalar that does not match stays a string, which the schema then refuses
    # wherever it wants an integer. Integer forms are registered before float forms
    # so the first match wins, and the float forms need a dot or an exponent.
    _StrictSafeLoader.yaml_implicit_resolvers = {
        first: [(tag, regexp) for tag, regexp in resolvers if tag not in (_BOOL_TAG, _INT_TAG, _FLOAT_TAG)]
        for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
    }
    _StrictSafeLoader.add_implicit_resolver(
        _BOOL_TAG, re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"), list("tTfF")
    )
    _StrictSafeLoader.add_implicit_resolver(
        _INT_TAG, re.compile(r"^(?:[-+]?(?:0|[1-9][0-9]*)|0o[0-7]+|0x[0-9a-fA-F]+)$"), list("-+0123456789")
    )
    _StrictSafeLoader.add_implicit_resolver(
        _FLOAT_TAG,
        re.compile(
            r"^(?:[-+]?(?:\.[0-9]+|[0-9]+\.[0-9]*)(?:[eE][-+]?[0-9]+)?"
            r"|[-+]?[0-9]+[eE][-+]?[0-9]+"
            r"|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$"
        ),
        list("-+0123456789."),
    )
    return _StrictSafeLoader


@functools.cache
def _quotePreservingLoader() -> type:
    """`_strictSafeLoader` whose string scalars are `YamlString`s carrying their quote style."""
    import yaml

    class _QuotePreservingLoader(_strictSafeLoader()):
        def construct_yaml_str(self, node: yaml.ScalarNode) -> YamlString:
            return YamlString(self.construct_scalar(node), quoted=node.style in ("'", '"'))

        def _refuseNonCoreTag(self, node: yaml.Node) -> Any:
            raise yaml.constructor.ConstructorError(
                None, None, f"the tag {node.tag} is not part of YAML's core schema", node.start_mark
            )

    _QuotePreservingLoader.add_constructor(_STR_TAG, _QuotePreservingLoader.construct_yaml_str)
    # YAML 1.2's core schema has no timestamp: drop the implicit resolver
    # `_strictSafeLoader` keeps, so a plain `2026-01-01` is an unquoted string
    # (reported by `unquotedStringValues`) rather than a datetime.
    _QuotePreservingLoader.yaml_implicit_resolvers = {
        first: [(tag, regexp) for tag, regexp in resolvers if tag != _TIMESTAMP_TAG]
        for first, resolvers in _QuotePreservingLoader.yaml_implicit_resolvers.items()
    }
    # SafeLoader's YAML 1.1 types, now reachable only by an explicit tag.
    for tag in _NON_CORE_TAGS:
        _QuotePreservingLoader.add_constructor(tag, _QuotePreservingLoader._refuseNonCoreTag)
    return _QuotePreservingLoader


def loadYamlPreservingQuotes(text: str, *, source: str) -> dict[Any, Any]:
    """The single YAML mapping in `text`, every string scalar a `YamlString`.

    Refuses what `cluster_shape`'s YAML parser refuses today: anything but
    exactly one document, a document that is not a mapping, duplicate keys and
    merge keys; plain scalars resolve by the core schema. It also refuses the
    non-core tags `!!pairs`, `!!omap`, `!!set`, `!!binary` and `!!timestamp`.
    Lone surrogates are not checked here: as in `cluster_shape`, the caller runs
    that pass on the parsed document.
    """
    import yaml

    try:
        documents = list(yaml.load_all(text, Loader=_quotePreservingLoader()))
    except yaml.YAMLError as error:
        raise ShapeError(source, f"not a valid shape document: {error}") from None
    if len(documents) != 1:
        raise ShapeError(source, f"expected exactly one YAML document, found {len(documents)}")
    document = documents[0]
    if not isinstance(document, dict):
        raise ShapeError(source, f"the document must be a mapping, not {type(document).__name__}")
    return document


def unquotedStringValues(document: object, *, prefix: str = "") -> list[str]:
    """The paths of every mapping value or list item that is an unquoted `YamlString`.

    Paths are dotted, list indices bracketed (`spec.items[0].name`); keys are
    never reported. JSON input holds plain `str`s, so it never reports.
    """
    paths: list[str] = []
    if isinstance(document, YamlString):
        if not document.quoted:
            paths.append(prefix or "(document)")
    elif isinstance(document, dict):
        for key, value in document.items():
            paths.extend(unquotedStringValues(value, prefix=f"{prefix}.{key}" if prefix else f"{key}"))
    elif isinstance(document, list):
        for index, item in enumerate(document):
            paths.extend(unquotedStringValues(item, prefix=f"{prefix}[{index}]"))
    return paths
