"""Port extractor for LORe operator publish pipeline."""

from __future__ import annotations

import argparse
import ast
import json
import logging
import re
from typing import Any

LOG = logging.getLogger(__name__)

_SCHEMA_VERSION_V1 = 1
_SCHEMA_VERSION_V2 = 2
_CANONICAL_ANY_TYPE_PREFIX = "type.googleapis.com/"
_PORTS_REQUIRED_KEYS = frozenset({"ingress", "egress"})
_PORTS_OPTIONAL_KEYS = frozenset({"scatter", "gather", "call", "service", "kv"})
_PORTS_ALLOWED_KEYS = _PORTS_REQUIRED_KEYS | _PORTS_OPTIONAL_KEYS
_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "serialization_format", "type_url"})
_SCATTER_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "egress"})
_GATHER_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "ingress"})
# Dataflow model §7.1: `{name, request: {serialization_format, type_url},
# response: {serialization_format, type_url}}`.
_CALL_PORT_SPEC_REQUIRED_KEYS = frozenset({"name", "request", "response"})
_CALL_PAYLOAD_SPEC_REQUIRED_KEYS = frozenset({"serialization_format", "type_url"})
# Dataflow model §6.1: a declared KV store name, as the substrate's AttachKv
# accepts it.
_KV_STORE_NAME_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_SUPPORTED_SERIALIZATION_FORMATS = frozenset({"PROTO"})
_SERIALIZATION_FORMAT_BY_NUMERIC_VALUE = {
    1: "PROTO",
    2: "JSON",
    100: "CUSTOM",
}


def _loadSourceAst(*, sourcePath: str) -> ast.Module:
    try:
        with open(sourcePath, encoding="utf-8") as sourceFile:
            source = sourceFile.read()
    except OSError as exc:
        LOG.error("could not read source '%s': %s", sourcePath, exc)
        raise SystemExit(1) from exc

    try:
        return ast.parse(source, filename=sourcePath)
    except SyntaxError as exc:
        LOG.error("could not parse source '%s': %s", sourcePath, exc)
        raise SystemExit(1)


def _findClassDef(*, moduleAst: ast.Module, className: str) -> ast.ClassDef:
    for node in moduleAst.body:
        if isinstance(node, ast.ClassDef) and node.name == className:
            return node
    LOG.error("class '%s' not found in source", className)
    raise SystemExit(1)


def _collectModuleBindings(*, moduleAst: ast.Module) -> dict[str, ast.AST]:
    bindings: dict[str, ast.AST] = {}
    for node in moduleAst.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    bindings[target.id] = node.value
        elif isinstance(node, ast.AnnAssign):
            if isinstance(node.target, ast.Name) and node.value is not None:
                bindings[node.target.id] = node.value
    return bindings


def _dottedName(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        prefix = _dottedName(node.value)
        if not prefix:
            return ""
        return f"{prefix}.{node.attr}"
    return ""


def _resolveNode(
    *,
    node: ast.AST,
    moduleBindings: dict[str, ast.AST],
    className: str,
    resolutionPath: tuple[str, ...] = (),
) -> ast.AST:
    if isinstance(node, ast.Name):
        symbolName = node.id
        if symbolName in resolutionPath:
            LOG.error(
                "'%s' @operator_ports has cyclic symbol reference: %s -> %s",
                className,
                " -> ".join(resolutionPath),
                symbolName,
            )
            raise SystemExit(1)
        binding = moduleBindings.get(symbolName)
        if binding is None:
            LOG.error(
                "'%s' @operator_ports references unresolved symbol '%s'",
                className,
                symbolName,
            )
            raise SystemExit(1)
        return _resolveNode(
            node=binding,
            moduleBindings=moduleBindings,
            className=className,
            resolutionPath=resolutionPath + (symbolName,),
        )
    return node


def _extractDecoratorArgNode(
    *,
    classDef: ast.ClassDef,
    moduleBindings: dict[str, ast.AST],
    className: str,
) -> ast.AST:
    for decorator in classDef.decorator_list:
        if not isinstance(decorator, ast.Call):
            continue
        decoratorName = _dottedName(decorator.func)
        if decoratorName.split(".")[-1] != "operator_ports":
            continue
        if decorator.keywords:
            LOG.error("'%s' @operator_ports must not use keyword arguments", className)
            raise SystemExit(1)
        if len(decorator.args) != 1:
            LOG.error("'%s' @operator_ports must provide exactly one positional argument", className)
            raise SystemExit(1)
        return _resolveNode(
            node=decorator.args[0],
            moduleBindings=moduleBindings,
            className=className,
        )

    LOG.error("'%s' is missing @operator_ports(...)", className)
    raise SystemExit(1)


def _dictItems(*, node: ast.Dict, className: str, context: str) -> list[tuple[str, ast.AST]]:
    items: list[tuple[str, ast.AST]] = []
    for keyNode, valueNode in zip(node.keys, node.values):
        if keyNode is None:
            LOG.error("'%s' %s cannot use dictionary unpacking", className, context)
            raise SystemExit(1)
        keyValue = _stringLiteral(node=keyNode, className=className, context=f"{context}.<key>")
        items.append((keyValue, valueNode))
    return items


def _stringLiteral(*, node: ast.AST, className: str, context: str) -> str:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    LOG.error("'%s' %s must be a string literal", className, context)
    raise SystemExit(1)


def _canonicalizeTypeUrl(*, identifier: str) -> str:
    if not identifier:
        return ""
    normalized = identifier.rsplit("/", 1)[-1]
    if not normalized:
        return ""
    return f"{_CANONICAL_ANY_TYPE_PREFIX}{normalized}"


def _parseSerializationFormat(
    *,
    node: ast.AST,
    className: str,
    context: str,
) -> str:
    if isinstance(node, ast.Constant):
        if isinstance(node.value, str):
            candidate = node.value.strip()
            if "." in candidate:
                candidate = candidate.rsplit(".", 1)[-1]
            if candidate in _SUPPORTED_SERIALIZATION_FORMATS:
                return candidate
            LOG.error("'%s' %s has unsupported serialization_format '%s'", className, context, node.value)
            raise SystemExit(1)
        if isinstance(node.value, int) and not isinstance(node.value, bool):
            candidate = _SERIALIZATION_FORMAT_BY_NUMERIC_VALUE.get(node.value, str(node.value))
            if candidate in _SUPPORTED_SERIALIZATION_FORMATS:
                return candidate
            LOG.error("'%s' %s has unsupported serialization_format '%s'", className, context, candidate)
            raise SystemExit(1)
    dotted = _dottedName(node)
    if dotted:
        candidate = dotted.rsplit(".", 1)[-1]
        if candidate in _SUPPORTED_SERIALIZATION_FORMATS:
            return candidate
        LOG.error("'%s' %s has unsupported serialization_format '%s'", className, context, dotted)
        raise SystemExit(1)
    LOG.error("'%s' %s must be a supported serialization_format expression", className, context)
    raise SystemExit(1)


def _parsePortSpec(
    *,
    node: ast.AST,
    className: str,
    sectionName: str,
    index: int,
    moduleBindings: dict[str, ast.AST],
) -> dict[str, str]:
    resolvedNode = _resolveNode(node=node, moduleBindings=moduleBindings, className=className)
    if not isinstance(resolvedNode, ast.Dict):
        LOG.error(
            "'%s' @operator_ports.%s[%d] must be an object literal",
            className,
            sectionName,
            index,
        )
        raise SystemExit(1)

    itemMap = dict(
        _dictItems(
            node=resolvedNode,
            className=className,
            context=f"@operator_ports.{sectionName}[{index}]",
        )
    )
    keys = set(itemMap.keys())
    missingKeys = sorted(_PORT_SPEC_REQUIRED_KEYS - keys)
    extraKeys = sorted(keys - _PORT_SPEC_REQUIRED_KEYS)
    if missingKeys or extraKeys:
        LOG.error(
            "'%s' @operator_ports.%s[%d] must use keys %s; missing=%s extra=%s",
            className,
            sectionName,
            index,
            sorted(_PORT_SPEC_REQUIRED_KEYS),
            missingKeys,
            extraKeys,
        )
        raise SystemExit(1)

    name = _stringLiteral(
        node=_resolveNode(
            node=itemMap["name"],
            moduleBindings=moduleBindings,
            className=className,
        ),
        className=className,
        context=f"@operator_ports.{sectionName}[{index}].name",
    )
    if not name:
        LOG.error("'%s' @operator_ports.%s[%d].name must be non-empty", className, sectionName, index)
        raise SystemExit(1)

    serializationFormat = _parseSerializationFormat(
        node=_resolveNode(
            node=itemMap["serialization_format"],
            moduleBindings=moduleBindings,
            className=className,
        ),
        className=className,
        context=f"@operator_ports.{sectionName}[{index}].serialization_format",
    )

    typeUrlRaw = _stringLiteral(
        node=_resolveNode(
            node=itemMap["type_url"],
            moduleBindings=moduleBindings,
            className=className,
        ),
        className=className,
        context=f"@operator_ports.{sectionName}[{index}].type_url",
    )
    canonicalTypeUrl = _canonicalizeTypeUrl(identifier=typeUrlRaw)
    if not canonicalTypeUrl:
        LOG.error(
            "'%s' @operator_ports.%s[%d].type_url must resolve to a canonical type URL",
            className,
            sectionName,
            index,
        )
        raise SystemExit(1)

    return {
        "name": name,
        "serialization_format": serializationFormat,
        "type_url": canonicalTypeUrl,
    }


def _parsePortSection(
    *,
    node: ast.AST,
    className: str,
    sectionName: str,
    moduleBindings: dict[str, ast.AST],
) -> list[dict[str, str]]:
    resolvedNode = _resolveNode(node=node, moduleBindings=moduleBindings, className=className)
    if not isinstance(resolvedNode, ast.List):
        LOG.error("'%s' @operator_ports.%s must be a list literal", className, sectionName)
        raise SystemExit(1)

    normalized: list[dict[str, str]] = []
    seenNames: set[str] = set()
    for index, rawPortNode in enumerate(resolvedNode.elts):
        normalizedSpec = _parsePortSpec(
            node=rawPortNode,
            className=className,
            sectionName=sectionName,
            index=index,
            moduleBindings=moduleBindings,
        )
        portName = normalizedSpec["name"]
        if portName in seenNames:
            LOG.error(
                "'%s' @operator_ports.%s has duplicate port '%s'",
                className,
                sectionName,
                portName,
            )
            raise SystemExit(1)
        seenNames.add(portName)
        normalized.append(normalizedSpec)

    return sorted(normalized, key=lambda entry: entry["name"])


def _parseScatterGatherPortSpec(
    *,
    node: ast.AST,
    className: str,
    sectionName: str,
    index: int,
    moduleBindings: dict[str, ast.AST],
    requiredKeys: frozenset[str],
    subportSectionName: str,
) -> dict[str, Any]:
    resolvedNode = _resolveNode(node=node, moduleBindings=moduleBindings, className=className)
    if not isinstance(resolvedNode, ast.Dict):
        LOG.error(
            "'%s' @operator_ports.%s[%d] must be an object literal",
            className,
            sectionName,
            index,
        )
        raise SystemExit(1)

    itemMap = dict(
        _dictItems(
            node=resolvedNode,
            className=className,
            context=f"@operator_ports.{sectionName}[{index}]",
        )
    )
    keys = set(itemMap.keys())
    missingKeys = sorted(requiredKeys - keys)
    extraKeys = sorted(keys - requiredKeys)
    if missingKeys or extraKeys:
        LOG.error(
            "'%s' @operator_ports.%s[%d] must use keys %s; missing=%s extra=%s",
            className,
            sectionName,
            index,
            sorted(requiredKeys),
            missingKeys,
            extraKeys,
        )
        raise SystemExit(1)

    name = _stringLiteral(
        node=_resolveNode(
            node=itemMap["name"],
            moduleBindings=moduleBindings,
            className=className,
        ),
        className=className,
        context=f"@operator_ports.{sectionName}[{index}].name",
    )
    if not name:
        LOG.error("'%s' @operator_ports.%s[%d].name must be non-empty", className, sectionName, index)
        raise SystemExit(1)

    normalizedSubports = _parsePortSection(
        node=itemMap[subportSectionName],
        className=className,
        sectionName=f"{sectionName}[{index}].{subportSectionName}",
        moduleBindings=moduleBindings,
    )
    return {
        "name": name,
        subportSectionName: normalizedSubports,
    }


def _parseScatterGatherSection(
    *,
    node: ast.AST,
    className: str,
    sectionName: str,
    moduleBindings: dict[str, ast.AST],
    requiredKeys: frozenset[str],
    subportSectionName: str,
) -> list[dict[str, Any]]:
    resolvedNode = _resolveNode(node=node, moduleBindings=moduleBindings, className=className)
    if not isinstance(resolvedNode, ast.List):
        LOG.error("'%s' @operator_ports.%s must be a list literal", className, sectionName)
        raise SystemExit(1)

    normalized: list[dict[str, Any]] = []
    seenNames: set[str] = set()
    for index, rawPortNode in enumerate(resolvedNode.elts):
        normalizedSpec = _parseScatterGatherPortSpec(
            node=rawPortNode,
            className=className,
            sectionName=sectionName,
            index=index,
            moduleBindings=moduleBindings,
            requiredKeys=requiredKeys,
            subportSectionName=subportSectionName,
        )
        portName = normalizedSpec["name"]
        if portName in seenNames:
            LOG.error(
                "'%s' @operator_ports.%s has duplicate port '%s'",
                className,
                sectionName,
                portName,
            )
            raise SystemExit(1)
        seenNames.add(portName)
        normalized.append(normalizedSpec)

    return sorted(normalized, key=lambda entry: entry["name"])


def _parseCallPayloadSpec(
    *,
    node: ast.AST,
    className: str,
    context: str,
    moduleBindings: dict[str, ast.AST],
) -> dict[str, str]:
    resolvedNode = _resolveNode(node=node, moduleBindings=moduleBindings, className=className)
    if not isinstance(resolvedNode, ast.Dict):
        LOG.error("'%s' %s must be an object literal", className, context)
        raise SystemExit(1)
    itemMap = dict(_dictItems(node=resolvedNode, className=className, context=context))
    keys = set(itemMap.keys())
    missingKeys = sorted(_CALL_PAYLOAD_SPEC_REQUIRED_KEYS - keys)
    extraKeys = sorted(keys - _CALL_PAYLOAD_SPEC_REQUIRED_KEYS)
    if missingKeys or extraKeys:
        LOG.error(
            "'%s' %s must use keys %s; missing=%s extra=%s",
            className,
            context,
            sorted(_CALL_PAYLOAD_SPEC_REQUIRED_KEYS),
            missingKeys,
            extraKeys,
        )
        raise SystemExit(1)
    serializationFormat = _parseSerializationFormat(
        node=_resolveNode(node=itemMap["serialization_format"], moduleBindings=moduleBindings, className=className),
        className=className,
        context=f"{context}.serialization_format",
    )
    typeUrlRaw = _stringLiteral(
        node=_resolveNode(node=itemMap["type_url"], moduleBindings=moduleBindings, className=className),
        className=className,
        context=f"{context}.type_url",
    )
    canonicalTypeUrl = _canonicalizeTypeUrl(identifier=typeUrlRaw)
    if not canonicalTypeUrl:
        LOG.error("'%s' %s.type_url must resolve to a canonical type URL", className, context)
        raise SystemExit(1)
    return {"serialization_format": serializationFormat, "type_url": canonicalTypeUrl}


def _parseCallPortSection(
    *,
    node: ast.AST,
    className: str,
    sectionName: str,
    moduleBindings: dict[str, ast.AST],
) -> list[dict[str, Any]]:
    """Parse a `call` or `service` section (dataflow model §7.1)."""
    resolvedNode = _resolveNode(node=node, moduleBindings=moduleBindings, className=className)
    if not isinstance(resolvedNode, ast.List):
        LOG.error("'%s' @operator_ports.%s must be a list literal", className, sectionName)
        raise SystemExit(1)

    normalized: list[dict[str, Any]] = []
    seenNames: set[str] = set()
    for index, rawPortNode in enumerate(resolvedNode.elts):
        context = f"@operator_ports.{sectionName}[{index}]"
        portNode = _resolveNode(node=rawPortNode, moduleBindings=moduleBindings, className=className)
        if not isinstance(portNode, ast.Dict):
            LOG.error("'%s' %s must be an object literal", className, context)
            raise SystemExit(1)
        itemMap = dict(_dictItems(node=portNode, className=className, context=context))
        keys = set(itemMap.keys())
        # A call entry may carry an optional `description` string; a service entry may not.
        allowedKeys = _CALL_PORT_SPEC_REQUIRED_KEYS | ({"description"} if sectionName == "call" else set())
        missingKeys = sorted(_CALL_PORT_SPEC_REQUIRED_KEYS - keys)
        extraKeys = sorted(keys - allowedKeys)
        if missingKeys or extraKeys:
            LOG.error(
                "'%s' %s must use keys %s; missing=%s extra=%s",
                className,
                context,
                sorted(_CALL_PORT_SPEC_REQUIRED_KEYS),
                missingKeys,
                extraKeys,
            )
            raise SystemExit(1)
        name = _stringLiteral(
            node=_resolveNode(node=itemMap["name"], moduleBindings=moduleBindings, className=className),
            className=className,
            context=f"{context}.name",
        )
        if not name:
            LOG.error("'%s' %s.name must be non-empty", className, context)
            raise SystemExit(1)
        if name in seenNames:
            LOG.error("'%s' @operator_ports.%s has duplicate port '%s'", className, sectionName, name)
            raise SystemExit(1)
        seenNames.add(name)
        entry: dict[str, Any] = {
            "name": name,
            "request": _parseCallPayloadSpec(
                node=itemMap["request"],
                className=className,
                context=f"{context}.request",
                moduleBindings=moduleBindings,
            ),
            "response": _parseCallPayloadSpec(
                node=itemMap["response"],
                className=className,
                context=f"{context}.response",
                moduleBindings=moduleBindings,
            ),
        }
        if "description" in itemMap:
            entry["description"] = _stringLiteral(
                node=_resolveNode(node=itemMap["description"], moduleBindings=moduleBindings, className=className),
                className=className,
                context=f"{context}.description",
            )
        normalized.append(entry)

    return sorted(normalized, key=lambda entry: entry["name"])


def _parseKvStoreSection(
    *,
    node: ast.AST,
    className: str,
    moduleBindings: dict[str, ast.AST],
) -> list[str]:
    """Parse the `kv` section (dataflow model §6.1): a list literal of KV store names, sorted."""
    resolvedNode = _resolveNode(node=node, moduleBindings=moduleBindings, className=className)
    if not isinstance(resolvedNode, ast.List):
        LOG.error(f"'{className}' @operator_ports.kv must be a list literal")
        raise SystemExit(1)
    names: set[str] = set()
    for index, rawNameNode in enumerate(resolvedNode.elts):
        name = _stringLiteral(
            node=_resolveNode(node=rawNameNode, moduleBindings=moduleBindings, className=className),
            className=className,
            context=f"@operator_ports.kv[{index}]",
        )
        if not _KV_STORE_NAME_PATTERN.fullmatch(name):
            LOG.error(f"'{className}' @operator_ports.kv[{index}] must be 1 to 128 characters from [A-Za-z0-9_.-]")
            raise SystemExit(1)
        if name in names:
            LOG.error(f"'{className}' @operator_ports.kv has duplicate KV store '{name}'")
            raise SystemExit(1)
        names.add(name)
    return sorted(names)


def buildPortsManifest(
    *,
    decoratorArgNode: ast.AST,
    moduleBindings: dict[str, ast.AST],
    className: str,
) -> dict[str, Any]:
    """Return the ports manifest of the literal `@operator_ports(...)` argument `decoratorArgNode`.

    A pure function of the AST: names are resolved only through
    `moduleBindings` (module-level assignments), and no operator module is
    imported. On an invalid contract it logs the reason and raises
    `SystemExit(1)`.
    """
    if not isinstance(decoratorArgNode, ast.Dict):
        LOG.error("'%s' @operator_ports(...) argument must resolve to an object literal", className)
        raise SystemExit(1)

    sectionMap = dict(
        _dictItems(
            node=decoratorArgNode,
            className=className,
            context="@operator_ports(...)",
        )
    )
    keys = set(sectionMap.keys())
    missingKeys = sorted(_PORTS_REQUIRED_KEYS - keys)
    extraKeys = sorted(keys - _PORTS_ALLOWED_KEYS)
    if missingKeys or extraKeys:
        LOG.error(
            "'%s' @operator_ports(...) must use required keys %s and optional keys %s; missing=%s extra=%s",
            className,
            sorted(_PORTS_REQUIRED_KEYS),
            sorted(_PORTS_OPTIONAL_KEYS),
            missingKeys,
            extraKeys,
        )
        raise SystemExit(1)

    ingressPorts = _parsePortSection(
        node=sectionMap["ingress"],
        className=className,
        sectionName="ingress",
        moduleBindings=moduleBindings,
    )
    egressPorts = _parsePortSection(
        node=sectionMap["egress"],
        className=className,
        sectionName="egress",
        moduleBindings=moduleBindings,
    )
    scatterNode = sectionMap.get("scatter", ast.List(elts=[], ctx=ast.Load()))
    gatherNode = sectionMap.get("gather", ast.List(elts=[], ctx=ast.Load()))
    scatterPorts = _parseScatterGatherSection(
        node=scatterNode,
        className=className,
        sectionName="scatter",
        moduleBindings=moduleBindings,
        requiredKeys=_SCATTER_PORT_SPEC_REQUIRED_KEYS,
        subportSectionName="egress",
    )
    gatherPorts = _parseScatterGatherSection(
        node=gatherNode,
        className=className,
        sectionName="gather",
        moduleBindings=moduleBindings,
        requiredKeys=_GATHER_PORT_SPEC_REQUIRED_KEYS,
        subportSectionName="ingress",
    )

    callPorts = _parseCallPortSection(
        node=sectionMap.get("call", ast.List(elts=[], ctx=ast.Load())),
        className=className,
        sectionName="call",
        moduleBindings=moduleBindings,
    )
    servicePorts = _parseCallPortSection(
        node=sectionMap.get("service", ast.List(elts=[], ctx=ast.Load())),
        className=className,
        sectionName="service",
        moduleBindings=moduleBindings,
    )
    topologyPortNames = {
        entry["name"] for section in (ingressPorts, egressPorts, scatterPorts, gatherPorts) for entry in section
    }
    callPortNames = [entry["name"] for entry in callPorts + servicePorts]
    for name in sorted(set(callPortNames)):
        if name in topologyPortNames or callPortNames.count(name) > 1:
            LOG.error(
                "'%s' @operator_ports declares '%s' as a call or service port and as another port; "
                "a port is either a call port or a topology-declared port, never both",
                className,
                name,
            )
            raise SystemExit(1)

    manifest: dict[str, Any] = {
        "schema_version": _SCHEMA_VERSION_V1,
        "ingress": ingressPorts,
        "egress": egressPorts,
    }
    hasScatterGatherSections = "scatter" in sectionMap or "gather" in sectionMap
    if hasScatterGatherSections:
        manifest["schema_version"] = _SCHEMA_VERSION_V2
        manifest["scatter"] = scatterPorts
        manifest["gather"] = gatherPorts
    # Call and service sections are schema version 2 keys, written only when declared.
    if "call" in sectionMap or "service" in sectionMap:
        manifest["schema_version"] = _SCHEMA_VERSION_V2
        manifest["call"] = callPorts
        manifest["service"] = servicePorts
    # The KV section is a schema version 2 key, written only when declared.
    if "kv" in sectionMap:
        manifest["schema_version"] = _SCHEMA_VERSION_V2
        manifest["kv"] = _parseKvStoreSection(
            node=sectionMap["kv"],
            className=className,
            moduleBindings=moduleBindings,
        )
    return manifest


def extractPortsManifest(*, moduleAst: ast.Module, className: str) -> dict[str, Any]:
    """Return the ports manifest of class `className` in the parsed module `moduleAst`.

    Static parsing only, for any tool that has an operator's source: the module
    is never imported. On a missing class, a missing or invalid
    `@operator_ports(...)`, it logs the reason and raises `SystemExit(1)`.
    """
    moduleBindings = _collectModuleBindings(moduleAst=moduleAst)
    classDef = _findClassDef(moduleAst=moduleAst, className=className)
    decoratorArgNode = _extractDecoratorArgNode(
        classDef=classDef,
        moduleBindings=moduleBindings,
        className=className,
    )
    return buildPortsManifest(
        decoratorArgNode=decoratorArgNode,
        moduleBindings=moduleBindings,
        className=className,
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True)
    parser.add_argument("--class", dest="className", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    manifest = extractPortsManifest(
        moduleAst=_loadSourceAst(sourcePath=args.source),
        className=args.className,
    )

    with open(args.output, "w", encoding="utf-8") as outputFile:
        json.dump(manifest, outputFile, indent=2)

    LOG.info("wrote port manifest to %s", args.output)


if __name__ == "__main__":
    main()
