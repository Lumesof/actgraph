# lumecode/actgraph/runtime/v1/graph/internal_graph.py
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from typing import DefaultDict, Dict, List, Optional, Set, Tuple

from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import OpNetPayloadType
from lumecode.actgraph.runtime.v1.operator.operator_descriptor import OperatorDescriptor

_LINK_TYPE_REGULAR = "REGULAR"
_LINK_TYPE_SYNC_INJECTOR = "SYNC_INJECTOR"
_LINK_TYPE_ASYNC_INJECTOR = "ASYNC_INJECTOR"
_LINK_TYPE_SYNC_RETRIEVER = "SYNC_RETRIEVER"
_LINK_TYPE_GATHERER_SUBLINK = "GATHERER_SUBLINK"
_LINK_TYPE_CALL = "CALL"
_CANONICAL_ANY_TYPE_PREFIX = "type.googleapis.com/"
_SUBPORT_ENDPOINT_DELIMITER = "/"
_SUPPORTED_LINK_TYPES = {
    _LINK_TYPE_REGULAR,
    _LINK_TYPE_SYNC_INJECTOR,
    _LINK_TYPE_ASYNC_INJECTOR,
    _LINK_TYPE_SYNC_RETRIEVER,
    _LINK_TYPE_GATHERER_SUBLINK,
    _LINK_TYPE_CALL,
}
_INJECTOR_LINK_TYPES = {_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_ASYNC_INJECTOR}
_LINK_GROUP_TYPE_SCATTERER = "SCATTERER"
_LINK_GROUP_TYPE_GATHERER = "GATHERER"


@dataclass(frozen=True)
class OperatorSpec:
    """Read-only view of an operator in the flow graph."""

    name: str
    imageUrl: str
    instancePolicyMin: int
    instancePolicyMax: int


@dataclass(frozen=True)
class LinkSpec:
    """Read-only view of a link in the flow graph.

    `egressEndpoints` holds every producer as `(operator, port)`, in the order
    they were attached (dataflow model §2); injector links have none.
    """

    name: str
    linkType: str
    egressEndpoints: Tuple[Tuple[str, str], ...]
    ingressOperator: Optional[str]
    ingressPort: Optional[str]


@dataclass(frozen=True)
class _Attachment:
    operator: OperatorDescriptor
    port: str
    direction: str  # "ingress" | "egress"
    payload_type: OpNetPayloadType


@dataclass(frozen=True)
class ScatterSubportSpec:
    name: str
    payloadType: OpNetPayloadType


@dataclass(frozen=True)
class ScatterPortSpec:
    operatorName: str
    portName: str
    egressSubports: Tuple[ScatterSubportSpec, ...]


@dataclass(frozen=True)
class GatherSubportSpec:
    name: str
    payloadType: OpNetPayloadType


@dataclass(frozen=True)
class GatherPortSpec:
    operatorName: str
    portName: str
    ingressSubports: Tuple[GatherSubportSpec, ...]


@dataclass(frozen=True)
class ScatterGatherBindingSpec:
    scatterOperatorName: str
    scatterPortName: str
    gatherOperatorName: str
    gatherPortName: str


@dataclass(frozen=True)
class LinkGroupSublinkSpec:
    subportName: str
    linkName: str


@dataclass(frozen=True)
class LinkGroupSpec:
    name: str
    groupType: str
    anchorOperatorName: str
    anchorPortName: str
    rootLinkName: Optional[str]
    sublinks: Tuple[LinkGroupSublinkSpec, ...]


@dataclass(frozen=True)
class CallPortSpec:
    """A CALL or SERVICE port (dataflow model §7.1): its request and response types."""

    operatorName: str
    portName: str
    requestPayloadType: OpNetPayloadType
    responsePayloadType: OpNetPayloadType


@dataclass(frozen=True)
class ScatterGatherGroupBindingSpec:
    scattererGroupName: str
    gathererGroupName: str


class _InternalFlowGraph:
    """
    In-memory flow graph planner/validator (no backend dependencies).

    Link types (producer counts per dataflow model §2):
      - REGULAR: one or more producers and one consumer; exactly one producer on
        a scatter branch link and on any link on a path from a scatter branch to
        its gather branch
      - GATHERER_SUBLINK: a gather branch link, one producer and one consumer
      - CALL: a call edge (dataflow model §7.1), one or more CALL ports as
        producers and one SERVICE port as consumer
      - SYNC_INJECTOR: entry-point link for sync graphs (zero producers, one consumer)
      - ASYNC_INJECTOR: entry-point link for async graphs (zero producers, one consumer)
      - SYNC_RETRIEVER: exit-point link (one producer, zero consumers)

    Every producer's payload type equals the consumer's. CALL and SERVICE ports
    appear only on CALL links, every CALL port is a producer on exactly one CALL
    link, every SERVICE port is the consumer of exactly one, and the cycle check
    ignores CALL links.

    The graph entrypoint is derived from the single INJECTOR link's consumer during
    validation. Callers no longer explicitly mark operators as entrypoints.
    """

    def __init__(self):
        self._links: Dict[str, _FlowLinkPlan] = {}
        self._operators: Dict[str, OperatorDescriptor] = {}
        self._operator_init_args: Dict[str, Dict[str, str]] = {}
        self._entrypoints: Set[str] = set()
        self._allowLoops: bool = False
        self._scatterPorts: Dict[tuple[str, str], Dict[str, OpNetPayloadType]] = {}
        self._gatherPorts: Dict[tuple[str, str], Dict[str, OpNetPayloadType]] = {}
        self._scatterGatherBindings: Dict[tuple[str, str], tuple[str, str]] = {}
        self._groupTypeByName: Dict[str, str] = {}
        self._groupAnchorByName: Dict[str, tuple[str, str]] = {}
        self._gathererRootLinkByGroup: Dict[str, str] = {}
        self._scattererGroupByScatterPort: Dict[tuple[str, str], str] = {}
        self._gathererGroupByGatherPort: Dict[tuple[str, str], str] = {}
        self._scatterGatherGroupBindings: Dict[str, str] = {}
        self._callPorts: Dict[tuple[str, str], tuple[OpNetPayloadType, OpNetPayloadType]] = {}
        self._servicePorts: Dict[tuple[str, str], tuple[OpNetPayloadType, OpNetPayloadType]] = {}

    def _markEntrypoint(self, name: str) -> None:
        """Record an operator name as the graph entrypoint."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Entrypoint operator name must be a non-empty string")
        self._entrypoints.add(name)

    # -------- plan-building APIs --------

    def getLink(self, *, name: str) -> "_FlowLinkPlan":
        """Return the link plan (create if missing)."""
        plan = self._links.get(name)
        if plan is None:
            plan = _FlowLinkPlan(graph=self, name=name)
            self._links[name] = plan
        return plan

    def getOperator(
        self,
        *,
        name: str,
        info: Optional[Dict[str, str]] = None,
        is_entrypoint: bool = False,
        init_args: Optional[Dict[str, str]] = None,
    ) -> OperatorDescriptor:
        """
        Return an OperatorDescriptor by name; create if missing.

        If creating, `info` is required and must at least contain "url".
        If the operator already exists and `info` is provided, it must be consistent.
        A non-empty `init_args` is applied whether or not the operator already
        existed, mirroring how `is_entrypoint` is applied on both paths.
        """
        existing = self._operators.get(name)
        if existing is not None:
            if info and "url" in info and hasattr(existing, "_url"):
                if info["url"] != getattr(existing, "_url"):
                    raise ValueError(f'Operator "{name}" already exists with a different URL')
            if init_args:
                self._operator_init_args[name] = dict(init_args)
            if is_entrypoint:
                self._markEntrypoint(name)
            return existing

        if info is None:
            raise ValueError(f'Operator "{name}" does not exist; `info` is required to create it')

        info_copy = dict(info)
        info_copy.setdefault("name", name)
        op = OperatorDescriptor(name=name, info=info_copy)
        self._operators[name] = op
        if init_args:
            self._operator_init_args[name] = dict(init_args)
        if is_entrypoint:
            self._markEntrypoint(name)
        return op

    def createOperator(
        self,
        *,
        name: str,
        info: Dict[str, str],
        is_entrypoint: bool = False,
        init_args: Optional[Dict[str, str]] = None,
    ) -> OperatorDescriptor:
        """Create a new OperatorDescriptor with the given name; error if it already exists."""
        if name in self._operators:
            raise ValueError(f'Operator "{name}" already exists')
        info_copy = dict(info)
        info_copy.setdefault("name", name)
        op = OperatorDescriptor(name=name, info=info_copy)
        self._operators[name] = op
        if init_args:
            self._operator_init_args[name] = dict(init_args)
        if is_entrypoint:
            self._markEntrypoint(name)
        return op

    def getOperatorInitArgs(self, name: str) -> Optional[Dict[str, str]]:
        """Return init_args for the named operator, or None if not set."""
        return self._operator_init_args.get(name)

    def protoPayload(self, type_url: str) -> OpNetPayloadType:
        pt = OpNetPayloadType()
        pt.serialization_format = OpNetPayloadType.PROTO
        pt.type_url = self._canonicalizeProtoTypeUrl(type_url=type_url)
        return pt

    def jsonPayload(self, type_url: str) -> OpNetPayloadType:
        pt = OpNetPayloadType()
        pt.serialization_format = OpNetPayloadType.JSON
        pt.type_url = type_url
        return pt

    def getEntrypointName(self) -> Optional[str]:
        """Return the marked entrypoint operator name, if any."""
        if not self._entrypoints:
            return None
        # If multiple have been marked, return one deterministically for callers (validate will enforce uniqueness).
        return sorted(self._entrypoints)[0]

    def iterOperators(self):
        """Yield (name, OperatorDescriptor) pairs."""
        return self._operators.items()

    def iterLinks(self):
        """Yield (link_name, _FlowLinkPlan) pairs."""
        return self._links.items()

    # -------- scatter/gather plan-building APIs --------

    def defineScatterPort(
        self,
        *,
        operatorName: str,
        portName: str,
        egressSubports: Dict[str, OpNetPayloadType],
    ) -> None:
        normalizedOperatorName = self._normalizeName(label="operatorName", value=operatorName)
        normalizedPortName = self._normalizeName(label="scatter port name", value=portName)
        self._validateSubportEndpointNamePart(
            label="scatter port name",
            value=normalizedPortName,
        )
        if normalizedOperatorName not in self._operators:
            raise ValueError(f'Scatter port references unknown operator "{normalizedOperatorName}".')
        canonicalSubports = self._canonicalizeSubports(
            endpointLabel=f"{normalizedOperatorName}.{normalizedPortName}",
            subports=egressSubports,
        )
        key = (normalizedOperatorName, normalizedPortName)
        self._rejectCallPortNameReuse(kind="scatter", key=key)
        existingSubports = self._scatterPorts.get(key)
        if existingSubports is not None and not self._subportPayloadsEqual(existingSubports, canonicalSubports):
            raise ValueError(
                f'Scatter port "{normalizedOperatorName}.{normalizedPortName}" is already defined with different subports.'
            )
        self._scatterPorts[key] = canonicalSubports

    def defineGatherPort(
        self,
        *,
        operatorName: str,
        portName: str,
        ingressSubports: Dict[str, OpNetPayloadType],
    ) -> None:
        normalizedOperatorName = self._normalizeName(label="operatorName", value=operatorName)
        normalizedPortName = self._normalizeName(label="gather port name", value=portName)
        self._validateSubportEndpointNamePart(
            label="gather port name",
            value=normalizedPortName,
        )
        if normalizedOperatorName not in self._operators:
            raise ValueError(f'Gather port references unknown operator "{normalizedOperatorName}".')
        canonicalSubports = self._canonicalizeSubports(
            endpointLabel=f"{normalizedOperatorName}.{normalizedPortName}",
            subports=ingressSubports,
        )
        key = (normalizedOperatorName, normalizedPortName)
        self._rejectCallPortNameReuse(kind="gather", key=key)
        existingSubports = self._gatherPorts.get(key)
        if existingSubports is not None and not self._subportPayloadsEqual(existingSubports, canonicalSubports):
            raise ValueError(
                f'Gather port "{normalizedOperatorName}.{normalizedPortName}" is already defined with different subports.'
            )
        self._gatherPorts[key] = canonicalSubports

    def defineScatterGatherBinding(
        self,
        *,
        scatterOperatorName: str,
        scatterPortName: str,
        gatherOperatorName: str,
        gatherPortName: str,
    ) -> None:
        scatterKey = (
            self._normalizeName(label="scatterOperatorName", value=scatterOperatorName),
            self._normalizeName(label="scatterPortName", value=scatterPortName),
        )
        gatherKey = (
            self._normalizeName(label="gatherOperatorName", value=gatherOperatorName),
            self._normalizeName(label="gatherPortName", value=gatherPortName),
        )
        if scatterKey not in self._scatterPorts:
            raise ValueError(
                f'Scatter/gather binding references unknown scatter port "{scatterKey[0]}.{scatterKey[1]}".'
            )
        if gatherKey not in self._gatherPorts:
            raise ValueError(
                f'Scatter/gather binding references unknown gather port "{gatherKey[0]}.{gatherKey[1]}".'
            )
        existingGatherKey = self._scatterGatherBindings.get(scatterKey)
        if existingGatherKey is not None and existingGatherKey != gatherKey:
            raise ValueError(
                f'Scatter port "{scatterKey[0]}.{scatterKey[1]}" is already bound to '
                f'"{existingGatherKey[0]}.{existingGatherKey[1]}".'
            )
        self._scatterGatherBindings[scatterKey] = gatherKey

    def defineScatterGatherLinkGroups(
        self,
        *,
        scatterOperatorName: str,
        scatterPortName: str,
        gatherOperatorName: str,
        gatherPortName: str,
        scattererGroupName: str,
        gathererGroupName: str,
        gathererRootLinkName: str,
    ) -> None:
        scatterKey = (
            self._normalizeName(label="scatterOperatorName", value=scatterOperatorName),
            self._normalizeName(label="scatterPortName", value=scatterPortName),
        )
        gatherKey = (
            self._normalizeName(label="gatherOperatorName", value=gatherOperatorName),
            self._normalizeName(label="gatherPortName", value=gatherPortName),
        )
        normalizedScattererGroupName = self._normalizeName(
            label="scattererGroupName",
            value=scattererGroupName,
        )
        normalizedGathererGroupName = self._normalizeName(
            label="gathererGroupName",
            value=gathererGroupName,
        )
        normalizedGathererRootLinkName = self._normalizeName(
            label="gathererRootLinkName",
            value=gathererRootLinkName,
        )
        if _SUBPORT_ENDPOINT_DELIMITER in normalizedGathererRootLinkName:
            raise ValueError(
                f'gathererRootLinkName "{normalizedGathererRootLinkName}" must not contain "{_SUBPORT_ENDPOINT_DELIMITER}".'
            )

        self._assertGroupDefinition(
            groupName=normalizedScattererGroupName,
            expectedGroupType=_LINK_GROUP_TYPE_SCATTERER,
            expectedAnchor=scatterKey,
            expectedRootLinkName=None,
        )
        self._assertGroupDefinition(
            groupName=normalizedGathererGroupName,
            expectedGroupType=_LINK_GROUP_TYPE_GATHERER,
            expectedAnchor=gatherKey,
            expectedRootLinkName=normalizedGathererRootLinkName,
        )

        existingScattererGroup = self._scattererGroupByScatterPort.get(scatterKey)
        if existingScattererGroup is not None and existingScattererGroup != normalizedScattererGroupName:
            raise ValueError(
                f'Scatter port "{scatterKey[0]}.{scatterKey[1]}" is already assigned to scatterer link group '
                f'"{existingScattererGroup}".'
            )
        existingGathererGroup = self._gathererGroupByGatherPort.get(gatherKey)
        if existingGathererGroup is not None and existingGathererGroup != normalizedGathererGroupName:
            raise ValueError(
                f'Gather port "{gatherKey[0]}.{gatherKey[1]}" is already assigned to gatherer link group '
                f'"{existingGathererGroup}".'
            )

        existingGathererBinding = self._scatterGatherGroupBindings.get(normalizedScattererGroupName)
        if existingGathererBinding is not None and existingGathererBinding != normalizedGathererGroupName:
            raise ValueError(
                f'Scatterer link group "{normalizedScattererGroupName}" is already bound to gatherer group '
                f'"{existingGathererBinding}".'
            )
        reverseBindings = [
            scattererGroupName
            for scattererGroupName, gathererGroupName in self._scatterGatherGroupBindings.items()
            if gathererGroupName == normalizedGathererGroupName
        ]
        if reverseBindings and normalizedScattererGroupName not in reverseBindings:
            raise ValueError(
                f'Gatherer link group "{normalizedGathererGroupName}" is already bound from scatterer group '
                f'"{reverseBindings[0]}".'
            )

        self._scattererGroupByScatterPort[scatterKey] = normalizedScattererGroupName
        self._gathererGroupByGatherPort[gatherKey] = normalizedGathererGroupName
        self._scatterGatherGroupBindings[normalizedScattererGroupName] = normalizedGathererGroupName

    def _assertGroupDefinition(
        self,
        *,
        groupName: str,
        expectedGroupType: str,
        expectedAnchor: tuple[str, str],
        expectedRootLinkName: Optional[str],
    ) -> None:
        existingType = self._groupTypeByName.get(groupName)
        existingAnchor = self._groupAnchorByName.get(groupName)
        existingRootLinkName = self._gathererRootLinkByGroup.get(groupName)
        if existingType is None:
            self._groupTypeByName[groupName] = expectedGroupType
            self._groupAnchorByName[groupName] = expectedAnchor
            if expectedGroupType == _LINK_GROUP_TYPE_GATHERER:
                if expectedRootLinkName is None:
                    raise ValueError("Gatherer link groups must define gathererRootLinkName.")
                self._gathererRootLinkByGroup[groupName] = expectedRootLinkName
            return
        if existingType != expectedGroupType:
            raise ValueError(
                f'Link group "{groupName}" is already registered as {existingType}, '
                f"not {expectedGroupType}."
            )
        if existingAnchor != expectedAnchor:
            raise ValueError(
                f'Link group "{groupName}" is already anchored at '
                f'"{existingAnchor[0]}.{existingAnchor[1]}", not '
                f'"{expectedAnchor[0]}.{expectedAnchor[1]}".'
            )
        if expectedGroupType == _LINK_GROUP_TYPE_GATHERER:
            if expectedRootLinkName is None:
                raise ValueError("Gatherer link groups must define gathererRootLinkName.")
            if existingRootLinkName != expectedRootLinkName:
                raise ValueError(
                    f'Gatherer link group "{groupName}" already defines root link '
                    f'"{existingRootLinkName}", not "{expectedRootLinkName}".'
                )

    # -------- call/service plan-building APIs (dataflow model §7.1) --------

    def defineCallPort(
        self,
        *,
        operatorName: str,
        portName: str,
        requestPayloadType: OpNetPayloadType,
        responsePayloadType: OpNetPayloadType,
    ) -> None:
        """Declare a CALL port of an operator; validation requires it to be a producer on one CALL link."""
        self._defineCallOrServicePort(
            kind="CALL",
            ports=self._callPorts,
            operatorName=operatorName,
            portName=portName,
            requestPayloadType=requestPayloadType,
            responsePayloadType=responsePayloadType,
        )

    def defineServicePort(
        self,
        *,
        operatorName: str,
        portName: str,
        requestPayloadType: OpNetPayloadType,
        responsePayloadType: OpNetPayloadType,
    ) -> None:
        """Declare a SERVICE port of an operator, the one entrypoint a call lands on."""
        self._defineCallOrServicePort(
            kind="SERVICE",
            ports=self._servicePorts,
            operatorName=operatorName,
            portName=portName,
            requestPayloadType=requestPayloadType,
            responsePayloadType=responsePayloadType,
        )

    def _defineCallOrServicePort(
        self,
        *,
        kind: str,
        ports: Dict[tuple[str, str], tuple[OpNetPayloadType, OpNetPayloadType]],
        operatorName: str,
        portName: str,
        requestPayloadType: OpNetPayloadType,
        responsePayloadType: OpNetPayloadType,
    ) -> None:
        normalizedOperatorName = self._normalizeName(label="operatorName", value=operatorName)
        normalizedPortName = self._normalizeName(label=f"{kind} port name", value=portName)
        self._validateSubportEndpointNamePart(label=f"{kind} port name", value=normalizedPortName)
        if normalizedOperatorName not in self._operators:
            raise ValueError(f'{kind} port references unknown operator "{normalizedOperatorName}".')
        key = (normalizedOperatorName, normalizedPortName)
        endpointLabel = f"{normalizedOperatorName}.{normalizedPortName}"
        otherKinds = (
            ("CALL", self._callPorts),
            ("SERVICE", self._servicePorts),
            ("scatter", self._scatterPorts),
            ("gather", self._gatherPorts),
        )
        for otherKind, otherPorts in otherKinds:
            if otherPorts is not ports and key in otherPorts:
                raise ValueError(
                    f'{kind} port "{endpointLabel}" is already declared as a {otherKind} port; '
                    "a port is either a call port or a topology-declared port, never both."
                )
        request = OpNetPayloadType()
        request.CopyFrom(requestPayloadType)
        self._canonicalizePayloadType(link_name=f"{endpointLabel} request", payload_type=request)
        response = OpNetPayloadType()
        response.CopyFrom(responsePayloadType)
        self._canonicalizePayloadType(link_name=f"{endpointLabel} response", payload_type=response)
        existing = ports.get(key)
        if existing is not None and existing != (request, response):
            raise ValueError(f'{kind} port "{endpointLabel}" is already defined with different types.')
        ports[key] = (request, response)

    def _rejectCallPortNameReuse(self, *, kind: str, key: tuple[str, str]) -> None:
        if key in self._callPorts or key in self._servicePorts:
            raise ValueError(
                f'{kind} port "{key[0]}.{key[1]}" is already declared as a call port; '
                "a port is either a call port or a topology-declared port, never both."
            )

    def isCallPort(self, *, operatorName: str, portName: str) -> bool:
        return (operatorName, portName) in self._callPorts

    def isServicePort(self, *, operatorName: str, portName: str) -> bool:
        return (operatorName, portName) in self._servicePorts

    def iterCallPortSpecs(self):
        for (operatorName, portName), (request, response) in sorted(self._callPorts.items()):
            yield CallPortSpec(
                operatorName=operatorName,
                portName=portName,
                requestPayloadType=request,
                responsePayloadType=response,
            )

    def iterServicePortSpecs(self):
        for (operatorName, portName), (request, response) in sorted(self._servicePorts.items()):
            yield CallPortSpec(
                operatorName=operatorName,
                portName=portName,
                requestPayloadType=request,
                responsePayloadType=response,
            )

    def getScatterSubportPayload(
        self,
        *,
        operatorName: str,
        portName: str,
        subportName: str,
    ) -> OpNetPayloadType:
        normalizedOperatorName = self._normalizeName(label="operatorName", value=operatorName)
        normalizedPortName = self._normalizeName(label="scatter port name", value=portName)
        normalizedSubportName = self._normalizeName(label="scatter subport name", value=subportName)
        subports = self._scatterPorts.get((normalizedOperatorName, normalizedPortName))
        if subports is None:
            raise ValueError(
                f'Unknown scatter port "{normalizedOperatorName}.{normalizedPortName}".'
            )
        payloadType = subports.get(normalizedSubportName)
        if payloadType is None:
            raise ValueError(
                f'Unknown scatter subport "{normalizedOperatorName}.{normalizedPortName}/{normalizedSubportName}".'
            )
        return payloadType

    def getGatherSubportPayload(
        self,
        *,
        operatorName: str,
        portName: str,
        subportName: str,
    ) -> OpNetPayloadType:
        normalizedOperatorName = self._normalizeName(label="operatorName", value=operatorName)
        normalizedPortName = self._normalizeName(label="gather port name", value=portName)
        normalizedSubportName = self._normalizeName(label="gather subport name", value=subportName)
        subports = self._gatherPorts.get((normalizedOperatorName, normalizedPortName))
        if subports is None:
            raise ValueError(
                f'Unknown gather port "{normalizedOperatorName}.{normalizedPortName}".'
            )
        payloadType = subports.get(normalizedSubportName)
        if payloadType is None:
            raise ValueError(
                f'Unknown gather subport "{normalizedOperatorName}.{normalizedPortName}/{normalizedSubportName}".'
            )
        return payloadType

    def isScatterSubportEndpoint(self, *, operatorName: str, endpointPortName: str) -> bool:
        parsed = self.parseSubportEndpointName(endpointPortName=endpointPortName)
        if parsed is None:
            return False
        scatterPortName, subportName = parsed
        subports = self._scatterPorts.get((operatorName, scatterPortName))
        return bool(subports and subportName in subports)

    def isGatherSubportEndpoint(self, *, operatorName: str, endpointPortName: str) -> bool:
        parsed = self.parseSubportEndpointName(endpointPortName=endpointPortName)
        if parsed is None:
            return False
        gatherPortName, subportName = parsed
        subports = self._gatherPorts.get((operatorName, gatherPortName))
        return bool(subports and subportName in subports)

    @staticmethod
    def canonicalSubportEndpointName(*, portName: str, subportName: str) -> str:
        normalizedPortName = _InternalFlowGraph._normalizeName(
            label="portName",
            value=portName,
        )
        normalizedSubportName = _InternalFlowGraph._normalizeName(
            label="subportName",
            value=subportName,
        )
        _InternalFlowGraph._validateSubportEndpointNamePart(
            label="portName",
            value=normalizedPortName,
        )
        _InternalFlowGraph._validateSubportEndpointNamePart(
            label="subportName",
            value=normalizedSubportName,
        )
        return f"{normalizedPortName}{_SUBPORT_ENDPOINT_DELIMITER}{normalizedSubportName}"

    @staticmethod
    def parseSubportEndpointName(*, endpointPortName: str) -> Optional[tuple[str, str]]:
        normalizedEndpointPortName = (endpointPortName or "").strip()
        if not normalizedEndpointPortName:
            return None
        if _SUBPORT_ENDPOINT_DELIMITER not in normalizedEndpointPortName:
            return None
        portName, subportName = normalizedEndpointPortName.split(_SUBPORT_ENDPOINT_DELIMITER, 1)
        if not portName or not subportName:
            return None
        return (portName, subportName)

    def getBoundGatherForScatterPort(
        self,
        *,
        scatterOperatorName: str,
        scatterPortName: str,
    ) -> Optional[tuple[str, str]]:
        scatterKey = (
            self._normalizeName(label="scatterOperatorName", value=scatterOperatorName),
            self._normalizeName(label="scatterPortName", value=scatterPortName),
        )
        return self._scatterGatherBindings.get(scatterKey)

    def getScattererGroupForScatterPort(
        self,
        *,
        scatterOperatorName: str,
        scatterPortName: str,
    ) -> Optional[str]:
        scatterKey = (
            self._normalizeName(label="scatterOperatorName", value=scatterOperatorName),
            self._normalizeName(label="scatterPortName", value=scatterPortName),
        )
        return self._scattererGroupByScatterPort.get(scatterKey)

    def getGathererGroupForGatherPort(
        self,
        *,
        gatherOperatorName: str,
        gatherPortName: str,
    ) -> Optional[str]:
        gatherKey = (
            self._normalizeName(label="gatherOperatorName", value=gatherOperatorName),
            self._normalizeName(label="gatherPortName", value=gatherPortName),
        )
        return self._gathererGroupByGatherPort.get(gatherKey)

    def getGathererRootLinkForGatherPort(
        self,
        *,
        gatherOperatorName: str,
        gatherPortName: str,
    ) -> Optional[str]:
        gathererGroup = self.getGathererGroupForGatherPort(
            gatherOperatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
        )
        if gathererGroup is None:
            return None
        return self._gathererRootLinkByGroup.get(gathererGroup)

    def iterScatterPortSpecs(self):
        for (operatorName, portName), subports in sorted(self._scatterPorts.items()):
            yield ScatterPortSpec(
                operatorName=operatorName,
                portName=portName,
                egressSubports=tuple(
                    ScatterSubportSpec(name=name, payloadType=payloadType)
                    for name, payloadType in sorted(subports.items())
                ),
            )

    def iterGatherPortSpecs(self):
        for (operatorName, portName), subports in sorted(self._gatherPorts.items()):
            yield GatherPortSpec(
                operatorName=operatorName,
                portName=portName,
                ingressSubports=tuple(
                    GatherSubportSpec(name=name, payloadType=payloadType)
                    for name, payloadType in sorted(subports.items())
                ),
            )

    def iterScatterGatherBindingSpecs(self):
        for (scatterOperatorName, scatterPortName), (
            gatherOperatorName,
            gatherPortName,
        ) in sorted(self._scatterGatherBindings.items()):
            yield ScatterGatherBindingSpec(
                scatterOperatorName=scatterOperatorName,
                scatterPortName=scatterPortName,
                gatherOperatorName=gatherOperatorName,
                gatherPortName=gatherPortName,
            )

    def iterLinkGroupSpecs(self):
        sublinksByGroup: DefaultDict[str, Dict[str, str]] = defaultdict(dict)
        for linkName, plan in sorted(self._links.items()):
            groupName = plan.getLinkGroupName()
            subportName = plan.getGroupSubportName()
            if groupName is None or subportName is None:
                continue
            existingLinkName = sublinksByGroup[groupName].get(subportName)
            if existingLinkName is not None and existingLinkName != linkName:
                raise ValueError(
                    f'Link group "{groupName}" has multiple links for subport "{subportName}": '
                    f'"{existingLinkName}" and "{linkName}".'
                )
            sublinksByGroup[groupName][subportName] = linkName

        for groupName in sorted(self._groupTypeByName.keys()):
            groupType = self._groupTypeByName[groupName]
            anchorOperatorName, anchorPortName = self._groupAnchorByName[groupName]
            gathererRootLinkName = self._gathererRootLinkByGroup.get(groupName)
            sublinks = tuple(
                LinkGroupSublinkSpec(subportName=subportName, linkName=linkName)
                for subportName, linkName in sorted(sublinksByGroup.get(groupName, {}).items())
            )
            yield LinkGroupSpec(
                name=groupName,
                groupType=groupType,
                anchorOperatorName=anchorOperatorName,
                anchorPortName=anchorPortName,
                rootLinkName=gathererRootLinkName,
                sublinks=sublinks,
            )

    def iterScatterGatherGroupBindingSpecs(self):
        for scattererGroupName, gathererGroupName in sorted(self._scatterGatherGroupBindings.items()):
            yield ScatterGatherGroupBindingSpec(
                scattererGroupName=scattererGroupName,
                gathererGroupName=gathererGroupName,
            )

    def defineLinkGroup(
        self,
        *,
        groupName: str,
        groupType: str,
        anchorOperatorName: str,
        anchorPortName: str,
        rootLinkName: Optional[str],
    ) -> None:
        normalizedGroupType = self._normalizeName(label="groupType", value=groupType).upper()
        if normalizedGroupType not in (_LINK_GROUP_TYPE_SCATTERER, _LINK_GROUP_TYPE_GATHERER):
            raise ValueError(f'Unsupported link group type "{groupType}".')
        if normalizedGroupType == _LINK_GROUP_TYPE_GATHERER:
            if rootLinkName is None:
                raise ValueError("Gatherer link group requires rootLinkName.")
            normalizedRootLinkName = self._normalizeName(label="rootLinkName", value=rootLinkName)
            if _SUBPORT_ENDPOINT_DELIMITER in normalizedRootLinkName:
                raise ValueError(
                    f'rootLinkName "{normalizedRootLinkName}" must not contain "{_SUBPORT_ENDPOINT_DELIMITER}".'
                )
        else:
            normalizedRootLinkName = None
        self._assertGroupDefinition(
            groupName=self._normalizeName(label="groupName", value=groupName),
            expectedGroupType=normalizedGroupType,
            expectedAnchor=(
                self._normalizeName(label="anchorOperatorName", value=anchorOperatorName),
                self._normalizeName(label="anchorPortName", value=anchorPortName),
            ),
            expectedRootLinkName=normalizedRootLinkName,
        )

    def defineScatterGatherGroupBinding(
        self,
        *,
        scattererGroupName: str,
        gathererGroupName: str,
    ) -> None:
        normalizedScattererGroupName = self._normalizeName(
            label="scattererGroupName",
            value=scattererGroupName,
        )
        normalizedGathererGroupName = self._normalizeName(
            label="gathererGroupName",
            value=gathererGroupName,
        )
        if self._groupTypeByName.get(normalizedScattererGroupName) != _LINK_GROUP_TYPE_SCATTERER:
            raise ValueError(
                f'Scatter/gather group binding references unknown scatterer link group "{normalizedScattererGroupName}".'
            )
        if self._groupTypeByName.get(normalizedGathererGroupName) != _LINK_GROUP_TYPE_GATHERER:
            raise ValueError(
                f'Scatter/gather group binding references unknown gatherer link group "{normalizedGathererGroupName}".'
            )
        existingGatherer = self._scatterGatherGroupBindings.get(normalizedScattererGroupName)
        if existingGatherer is not None and existingGatherer != normalizedGathererGroupName:
            raise ValueError(
                f'Scatterer link group "{normalizedScattererGroupName}" is already bound to gatherer link group '
                f'"{existingGatherer}".'
            )
        reverseBindings = [
            scattererGroupName
            for scattererGroupName, gathererGroupName in self._scatterGatherGroupBindings.items()
            if gathererGroupName == normalizedGathererGroupName
        ]
        if reverseBindings and normalizedScattererGroupName not in reverseBindings:
            raise ValueError(
                f'Gatherer link group "{normalizedGathererGroupName}" is already bound from scatterer link group '
                f'"{reverseBindings[0]}".'
            )
        self._scatterGatherGroupBindings[normalizedScattererGroupName] = normalizedGathererGroupName

    # -------- allow-loops --------

    def setAllowLoops(self, value: bool) -> None:
        self._allowLoops = value

    def getAllowLoops(self) -> bool:
        return self._allowLoops

    # -------- derived graph properties --------

    def getGraphType(self) -> str:
        """Derive graph type from injector link type.

        Returns 'SYNC', 'ASYNC', or 'UNKNOWN' (no injector link present).
        """
        for plan in self._links.values():
            if plan.getLinkType() == _LINK_TYPE_SYNC_INJECTOR:
                return "SYNC"
            if plan.getLinkType() == _LINK_TYPE_ASYNC_INJECTOR:
                return "ASYNC"
        return "UNKNOWN"

    def getDagIngress(self) -> Optional[tuple[str, str]]:
        """Derive (operator, port) for dag_ingress from the INJECTOR link's consumer.

        Returns None if no injector link is present.
        """
        for plan in self._links.values():
            if plan.getLinkType() in _INJECTOR_LINK_TYPES:
                consumers = [a for a in plan._attachments if a.direction == "egress"]
                if consumers:
                    op_name = self._operatorNameForAttachment(
                        link_name=plan.name, attachment=consumers[0]
                    )
                    return (op_name, consumers[0].port)
        return None

    def getDagEgress(self) -> Optional[tuple[str, str]]:
        """Derive (operator, port) for dag_egress from the SYNC_RETRIEVER link's producer.

        Returns None if no SYNC_RETRIEVER link is present.
        """
        for plan in self._links.values():
            if plan.getLinkType() == _LINK_TYPE_SYNC_RETRIEVER:
                producers = [a for a in plan._attachments if a.direction == "ingress"]
                if producers:
                    op_name = self._operatorNameForAttachment(
                        link_name=plan.name, attachment=producers[0]
                    )
                    return (op_name, producers[0].port)
        return None

    def iterOperatorSpecs(self):
        """Yield OperatorSpec for each operator in the graph."""
        for name, op in self._operators.items():
            image_url = getattr(op, "_url", None) or (
                op.info.get("url", "") if isinstance(op.info, dict) else ""
            )
            info = op.info if isinstance(op.info, dict) else {}
            policy_min = int(info.get("instancePolicyMin", 1))
            policy_max = int(info.get("instancePolicyMax", 1))
            yield OperatorSpec(
                name=name,
                imageUrl=image_url,
                instancePolicyMin=policy_min,
                instancePolicyMax=policy_max,
            )

    def iterLinkSpecs(self):
        """Yield LinkSpec for each link in the graph."""
        for link_name, plan in self._links.items():
            producers = plan.producers()
            consumers = plan.consumers()
            ingress_op = ingress_port = None
            if consumers:
                ingress_op = self._operatorNameForAttachment(link_name=link_name, attachment=consumers[0])
                ingress_port = consumers[0].port
            yield LinkSpec(
                name=link_name,
                linkType=plan.getLinkType(),
                egressEndpoints=tuple(
                    (self._operatorNameForAttachment(link_name=link_name, attachment=producer), producer.port)
                    for producer in producers
                ),
                ingressOperator=ingress_op,
                ingressPort=ingress_port,
            )

    def _operatorEdges(self) -> tuple[Dict[str, Set[str]], Dict[str, Set[str]]]:
        """Return the topology edges and the call edges between operators, over every producer of a link.

        A topology edge runs from each producer of a REGULAR or GATHERER_SUBLINK
        link to its consumer; a call edge from each caller of a CALL link to the
        SERVICE port's operator.
        """
        topologyEdges: Dict[str, Set[str]] = defaultdict(set)
        callEdges: Dict[str, Set[str]] = defaultdict(set)
        for link_name, plan in self._links.items():
            linkType = plan.getLinkType()
            if linkType not in (_LINK_TYPE_REGULAR, _LINK_TYPE_GATHERER_SUBLINK, _LINK_TYPE_CALL):
                continue
            edges = callEdges if linkType == _LINK_TYPE_CALL else topologyEdges
            for consumer in plan.consumers():
                consumerName = self._operatorNameForAttachment(link_name=link_name, attachment=consumer)
                for producer in plan.producers():
                    producerName = self._operatorNameForAttachment(link_name=link_name, attachment=producer)
                    edges[producerName].add(consumerName)
        return topologyEdges, callEdges

    def buildBfsLevels(self) -> list[list[str]]:
        """Return BFS-ordered operator name levels from the dag_ingress entrypoint.

        Each entry in the returned list is one BFS depth level.  Operators at
        level 0 are launched first, then level 1, etc. An operator's level is
        the depth at which a breadth-first search over topology edges first
        visits it, and every producer of a link contributes an edge to that
        search (dataflow model §2). Call edges impose no launch order (dataflow
        model §7.1): an operator reached only through a call edge starts a new
        search at level 0, as the entrypoint does.

        Raises ValueError if no injector link is set or if unreachable operators
        are detected.
        """
        ingress = self.getDagIngress()
        if ingress is None:
            raise ValueError("DAG has no injector link; cannot compute BFS launch levels.")
        entrypoint = ingress[0]

        all_names = set(self._operators.keys())
        topologyEdges, callEdges = self._operatorEdges()

        levels: list[list[str]] = []
        visited: Set[str] = set()
        seeds: list[str] = [entrypoint]
        while seeds:
            queue: deque[tuple[str, int]] = deque((seed, 0) for seed in seeds)
            while queue:
                current, depth = queue.popleft()
                if current in visited:
                    continue
                visited.add(current)
                while len(levels) <= depth:
                    levels.append([])
                levels[depth].append(current)
                for neighbor in sorted(topologyEdges.get(current, set())):
                    if neighbor not in visited:
                        queue.append((neighbor, depth + 1))
            seeds = sorted(
                {
                    callee
                    for caller in visited
                    for callee in callEdges.get(caller, set())
                    if callee not in visited
                }
            )

        missing = [name for name in sorted(all_names) if name not in visited]
        if missing:
            raise ValueError(
                f"DAG contains unreachable operators: {', '.join(missing)}"
            )
        return levels

    # -------------------------- validation --------------------------

    def validate(self, *, allowLoop: bool = False) -> bool:
        """
        Validate the staged graph.

        Raises ValueError on failure. Returns True when a loop is detected.

        The graph entrypoint is the consumer of the single INJECTOR link. If the
        graph has no links at all (single-operator case) validation passes
        trivially, unless an operator declares a CALL port, which needs an edge.

        Validation order:
          1) Per-link invariants by link type, including producer counts
             (dataflow model §2) and call edges (dataflow model §7.1)
          2) Every CALL port is a producer on exactly one CALL link, and every
             SERVICE port the consumer of exactly one
          3) Entrypoint derivation from single INJECTOR link
          4) Scatter/gather invariants, then reachability over topology and call
             edges and the cycle check over topology edges only
          5) Enforce "entrypoint must not be a consumer on non-INJECTOR topology
             links" when loops are disallowed
        """
        # Build edges using operator NAMES to avoid hashing mutable objects
        operators_in_links: Set[str] = set()
        injector_consumers: List[str] = []
        connectionLinks: List[tuple[str, str, str, str, str, str]] = []
        callLinksByCallPort: DefaultDict[tuple[str, str], List[str]] = defaultdict(list)
        callLinksByServicePort: DefaultDict[tuple[str, str], List[str]] = defaultdict(list)

        for link_name, plan in self._links.items():
            for attachment in plan._attachments:
                self._canonicalizePayloadType(link_name=link_name, payload_type=attachment.payload_type)
            producers = plan.producers()
            consumers = plan.consumers()
            linkType = plan.getLinkType()
            if linkType not in _SUPPORTED_LINK_TYPES:
                raise ValueError(f'Link "{link_name}" has unsupported link_type "{linkType}".')
            self._rejectDuplicateProducers(link_name=link_name, producers=producers)

            if linkType == _LINK_TYPE_CALL:
                if plan.getParentLinkName() or plan.getLinkGroupName() or plan.getGroupSubportName():
                    raise ValueError(
                        f'Link "{link_name}" with link_type CALL must not set parent_link, link_group or '
                        "group_subport; a call edge belongs to no link group."
                    )
                consumerName = self._validateCallLink(link_name=link_name, producers=producers, consumers=consumers)
                operators_in_links.add(consumerName)
                callLinksByServicePort[(consumerName, consumers[0].port)].append(link_name)
                for producer in producers:
                    producerName = self._operatorNameForAttachment(link_name=link_name, attachment=producer)
                    operators_in_links.add(producerName)
                    callLinksByCallPort[(producerName, producer.port)].append(link_name)
                continue

            self._rejectCallPortsOnTopologyLink(link_name=link_name, linkType=linkType, attachments=plan._attachments)

            if linkType in (_LINK_TYPE_REGULAR, _LINK_TYPE_GATHERER_SUBLINK):
                if len(producers) < 1 or len(consumers) != 1:
                    raise ValueError(
                        f'Link "{link_name}" with link_type {linkType} must have at least one producer and exactly one consumer.'
                    )
                if linkType == _LINK_TYPE_GATHERER_SUBLINK:
                    if len(producers) != 1:
                        raise ValueError(
                            f'Link "{link_name}" with link_type GATHERER_SUBLINK is a gather branch link and must have '
                            f"exactly one producer (found {len(producers)})."
                        )
                    if not plan.getParentLinkName():
                        raise ValueError(
                            f'Link "{link_name}" with link_type GATHERER_SUBLINK must set parent_link.'
                        )
                    if not plan.getLinkGroupName() or not plan.getGroupSubportName():
                        raise ValueError(
                            f'Link "{link_name}" with link_type GATHERER_SUBLINK must set link_group and group_subport.'
                        )
                consumerName = self._operatorNameForAttachment(link_name=link_name, attachment=consumers[0])
                if len(producers) > 1:
                    self._rejectSeveralProducersOnBranchLink(
                        link_name=link_name,
                        producers=producers,
                        consumerName=consumerName,
                        consumerPort=consumers[0].port,
                    )
                operators_in_links.add(consumerName)
                for producer in producers:
                    producerName = self._operatorNameForAttachment(link_name=link_name, attachment=producer)
                    self._requireEqualPayloadTypes(
                        link_name=link_name,
                        producerLabel=f"{producerName}.{producer.port}",
                        producerPayloadType=producer.payload_type,
                        consumerPayloadType=consumers[0].payload_type,
                    )
                    operators_in_links.add(producerName)
                    connectionLinks.append(
                        (
                            link_name,
                            linkType,
                            producerName,
                            producer.port,
                            consumerName,
                            consumers[0].port,
                        )
                    )
                continue

            if linkType in _INJECTOR_LINK_TYPES:
                if len(producers) != 0 or len(consumers) != 1:
                    raise ValueError(
                        f'Link "{link_name}" with link_type {linkType} must have no producer and exactly one consumer.'
                    )
                consumerName = self._operatorNameForAttachment(link_name=link_name, attachment=consumers[0])
                operators_in_links.add(consumerName)
                injector_consumers.append(consumerName)
                continue

            if linkType == _LINK_TYPE_SYNC_RETRIEVER:
                if len(producers) != 1 or len(consumers) != 0:
                    raise ValueError(
                        f'Link "{link_name}" with link_type SYNC_RETRIEVER must have exactly one producer and no consumer.'
                    )
                producerName = self._operatorNameForAttachment(link_name=link_name, attachment=producers[0])
                operators_in_links.add(producerName)
                continue

        for callPortKey in sorted(self._callPorts):
            callLinks = callLinksByCallPort.get(callPortKey, [])
            if not callLinks:
                raise ValueError(
                    f'CALL port "{callPortKey[0]}.{callPortKey[1]}" has no call edge; '
                    "connect it to a SERVICE port."
                )
            if len(callLinks) > 1:
                raise ValueError(
                    f'CALL port "{callPortKey[0]}.{callPortKey[1]}" is a producer on {len(callLinks)} call edges '
                    f"({', '.join(sorted(callLinks))}); a CALL port targets exactly one SERVICE port."
                )
        for servicePortKey in sorted(self._servicePorts):
            if not callLinksByServicePort.get(servicePortKey):
                raise ValueError(
                    f'SERVICE port "{servicePortKey[0]}.{servicePortKey[1]}" has no call edge; '
                    "connect a CALL port to it."
                )
        for servicePortKey, callLinks in sorted(callLinksByServicePort.items()):
            if len(callLinks) > 1:
                raise ValueError(
                    f'SERVICE port "{servicePortKey[0]}.{servicePortKey[1]}" is the consumer of {len(callLinks)} '
                    f"call edges ({', '.join(sorted(callLinks))}); a SERVICE port consumes exactly one call edge, "
                    "which every caller joins."
                )

        # If no links at all, single-operator case is valid
        if not self._links:
            return False

        if len(injector_consumers) != 1:
            raise ValueError(
                f"Exactly one INJECTOR link (SYNC_INJECTOR or ASYNC_INJECTOR) with a single consumer is required "
                f"(found {len(injector_consumers)})."
            )

        entrypoint_name = injector_consumers[0]
        entrypoint_obj = self._operators.get(entrypoint_name)
        if entrypoint_obj is None:
            raise ValueError(f'Entrypoint operator "{entrypoint_name}" is not present in the graph.')

        # Reachability + DAG checks over all involved operators (plus entrypoint)
        operators = set(operators_in_links) | {entrypoint_name}
        self._validateScatterGatherInvariants(connectionLinks=connectionLinks)
        topologyEdges, callEdges = self._operatorEdges()
        containsLoops = self._validateReachabilityAndCycles(
            entrypoint=entrypoint_name,
            operators=operators,
            edges=topologyEdges,
            callEdges=callEdges,
            allowLoop=allowLoop,
        )

        # Enforce entrypoint consumer restriction only for DAG-only validation mode.
        # When loops are explicitly allowed, entrypoint self-consumption may be intentional.
        # A call into the entrypoint's SERVICE port is a call edge, not a topology
        # loop, and is allowed (dataflow model §7.5).
        if not allowLoop:
            for link_name, plan in self._links.items():
                if plan.getLinkType() in _INJECTOR_LINK_TYPES or plan.getLinkType() == _LINK_TYPE_CALL:
                    continue
                for a in plan.consumers():
                    op_name = self._operatorNameForAttachment(link_name=link_name, attachment=a)
                    if op_name == entrypoint_name:
                        raise ValueError(
                            f'Entrypoint operator is attached as a consumer on link "{link_name}", which is not allowed.'
                        )
        return containsLoops

    # -------------------------- helpers --------------------------

    @staticmethod
    def _operatorNameForAttachment(*, link_name: str, attachment: _Attachment) -> str:
        operatorName = getattr(attachment.operator, "name", None) or (
            attachment.operator.info.get("name") if isinstance(attachment.operator.info, dict) else None
        )
        if not operatorName:
            raise ValueError(f'Link "{link_name}" attachments must reference named operators.')
        return operatorName

    def _rejectDuplicateProducers(self, *, link_name: str, producers: List[_Attachment]) -> None:
        seen: Set[tuple[str, str]] = set()
        for producer in producers:
            key = (self._operatorNameForAttachment(link_name=link_name, attachment=producer), producer.port)
            if key in seen:
                raise ValueError(f'Link "{link_name}" lists producer "{key[0]}.{key[1]}" more than once.')
            seen.add(key)

    @staticmethod
    def _requireEqualPayloadTypes(
        *,
        link_name: str,
        producerLabel: str,
        producerPayloadType: OpNetPayloadType,
        consumerPayloadType: OpNetPayloadType,
    ) -> None:
        if (
            producerPayloadType.serialization_format != consumerPayloadType.serialization_format
            or producerPayloadType.type_url != consumerPayloadType.type_url
        ):
            raise ValueError(
                f'Link "{link_name}" has mixed payload types: producer "{producerLabel}" carries '
                f'"{producerPayloadType.type_url}" but the consumer takes "{consumerPayloadType.type_url}".'
            )

    def _rejectCallPortsOnTopologyLink(
        self,
        *,
        link_name: str,
        linkType: str,
        attachments: List[_Attachment],
    ) -> None:
        for attachment in attachments:
            operatorName = self._operatorNameForAttachment(link_name=link_name, attachment=attachment)
            if self.isCallPort(operatorName=operatorName, portName=attachment.port) or self.isServicePort(
                operatorName=operatorName,
                portName=attachment.port,
            ):
                raise ValueError(
                    f'Link "{link_name}" with link_type {linkType} attaches call port '
                    f'"{operatorName}.{attachment.port}"; CALL and SERVICE ports appear only on CALL links.'
                )

    def _validateCallLink(
        self,
        *,
        link_name: str,
        producers: List[_Attachment],
        consumers: List[_Attachment],
    ) -> str:
        """Check one call edge (dataflow model §7.1) and return its SERVICE port's operator."""
        if len(producers) < 1 or len(consumers) != 1:
            raise ValueError(
                f'Link "{link_name}" with link_type CALL must have at least one CALL port producer '
                "and exactly one SERVICE port consumer."
            )
        consumer = consumers[0]
        consumerName = self._operatorNameForAttachment(link_name=link_name, attachment=consumer)
        serviceTypes = self._servicePorts.get((consumerName, consumer.port))
        if serviceTypes is None:
            raise ValueError(
                f'Link "{link_name}" with link_type CALL must end at a SERVICE port; '
                f'"{consumerName}.{consumer.port}" is not one.'
            )
        serviceRequest, serviceResponse = serviceTypes
        if (
            consumer.payload_type.serialization_format != serviceRequest.serialization_format
            or consumer.payload_type.type_url != serviceRequest.type_url
        ):
            raise ValueError(
                f'Call edge "{link_name}": its consumer, SERVICE port "{consumerName}.{consumer.port}", is attached '
                f'with "{consumer.payload_type.type_url}" but the port takes request "{serviceRequest.type_url}".'
            )
        for producer in producers:
            producerName = self._operatorNameForAttachment(link_name=link_name, attachment=producer)
            callerTypes = self._callPorts.get((producerName, producer.port))
            if callerTypes is None:
                raise ValueError(
                    f'Link "{link_name}" with link_type CALL must start at CALL ports; '
                    f'"{producerName}.{producer.port}" is not one.'
                )
            callerRequest, callerResponse = callerTypes
            if callerRequest != serviceRequest:
                raise ValueError(
                    f'Call edge "{link_name}": CALL port "{producerName}.{producer.port}" sends request '
                    f'"{callerRequest.type_url}" but SERVICE port "{consumerName}.{consumer.port}" takes '
                    f'"{serviceRequest.type_url}".'
                )
            if callerResponse != serviceResponse:
                raise ValueError(
                    f'Call edge "{link_name}": CALL port "{producerName}.{producer.port}" expects response '
                    f'"{callerResponse.type_url}" but SERVICE port "{consumerName}.{consumer.port}" returns '
                    f'"{serviceResponse.type_url}".'
                )
            self._requireEqualPayloadTypes(
                link_name=link_name,
                producerLabel=f"{producerName}.{producer.port}",
                producerPayloadType=producer.payload_type,
                consumerPayloadType=serviceRequest,
            )
        return consumerName

    def _rejectSeveralProducersOnBranchLink(
        self,
        *,
        link_name: str,
        producers: List[_Attachment],
        consumerName: str,
        consumerPort: str,
    ) -> None:
        """Reject a link with several producers that starts at a scatter branch or ends at a gather branch.

        Links inside a branch, between the scatter and the gather, are checked
        with the endpoint reachability in `_validateScatterGatherInvariants`.
        """
        if self.isGatherSubportEndpoint(operatorName=consumerName, endpointPortName=consumerPort):
            raise ValueError(
                f'Link "{link_name}" ends at gather branch "{consumerName}.{consumerPort}" and must have exactly one '
                f"producer (found {len(producers)})."
            )
        for producer in producers:
            producerName = self._operatorNameForAttachment(link_name=link_name, attachment=producer)
            if self.isScatterSubportEndpoint(operatorName=producerName, endpointPortName=producer.port):
                raise ValueError(
                    f'Link "{link_name}" starts at scatter branch "{producerName}.{producer.port}" and must have '
                    f"exactly one producer (found {len(producers)})."
                )

    @staticmethod
    def _validateReachabilityAndCycles(
        *,
        entrypoint: str,
        operators: Set[str],
        edges: Dict[str, Set[str]],
        callEdges: Dict[str, Set[str]],
        allowLoop: bool,
    ) -> bool:
        # Reachability from entrypoint, over topology and call edges: an
        # operator only ever called is reachable through its caller.
        reachable: Set[str] = set()
        q = deque([entrypoint])
        while q:
            cur = q.popleft()
            if cur in reachable:
                continue
            reachable.add(cur)
            for nxt in list(edges.get(cur, ())) + list(callEdges.get(cur, ())):
                if nxt not in reachable:
                    q.append(nxt)

        unreachable = [op for op in operators if op != entrypoint and op not in reachable]
        if unreachable:
            raise ValueError("Unreachable operators from entrypoint: " + ", ".join(sorted(unreachable)))

        # DAG check (Kahn's algorithm) over topology edges only: call graphs may
        # have cycles and recursion (dataflow model §7.5).
        indeg: DefaultDict[str, int] = defaultdict(int)
        for u in operators:
            for v in edges.get(u, ()):
                indeg[v] += 1

        zero = deque([u for u in operators if indeg[u] == 0])
        visited_count = 0
        while zero:
            u = zero.popleft()
            visited_count += 1
            for v in edges.get(u, ()):
                indeg[v] -= 1
                if indeg[v] == 0:
                    zero.append(v)

        containsLoops = visited_count != len(operators)
        if containsLoops and not allowLoop:
            raise ValueError("Graph must be a DAG (cycle detected).")
        return containsLoops

    @classmethod
    def _canonicalizePayloadType(cls, *, link_name: str, payload_type: OpNetPayloadType) -> None:
        if payload_type.serialization_format == OpNetPayloadType.SERIALIZATION_FORMAT_UNSPECIFIED:
            raise ValueError(f'Link "{link_name}" payload_type.serialization_format is required')
        normalized_type_url = (payload_type.type_url or "").strip()
        if not normalized_type_url:
            raise ValueError(f'Link "{link_name}" payload_type.type_url is required')
        if payload_type.serialization_format == OpNetPayloadType.PROTO:
            payload_type.type_url = cls._canonicalizeProtoTypeUrl(
                type_url=normalized_type_url,
                link_name=link_name,
            )
            return
        payload_type.type_url = normalized_type_url

    @classmethod
    def _canonicalizeProtoTypeUrl(cls, *, type_url: str, link_name: Optional[str] = None) -> str:
        normalized_type_url = (type_url or "").strip()
        if not normalized_type_url:
            return normalized_type_url
        if normalized_type_url.startswith(_CANONICAL_ANY_TYPE_PREFIX):
            return normalized_type_url
        return f"{_CANONICAL_ANY_TYPE_PREFIX}{normalized_type_url}"

    @staticmethod
    def _normalizeName(*, label: str, value: str) -> str:
        normalizedValue = (value or "").strip()
        if not normalizedValue:
            raise ValueError(f"{label} must be a non-empty string")
        return normalizedValue

    @staticmethod
    def _validateSubportEndpointNamePart(*, label: str, value: str) -> None:
        if _SUBPORT_ENDPOINT_DELIMITER in value:
            raise ValueError(
                f'{label} "{value}" must not contain "{_SUBPORT_ENDPOINT_DELIMITER}".'
            )

    @classmethod
    def _canonicalizeSubports(
        cls,
        *,
        endpointLabel: str,
        subports: Dict[str, OpNetPayloadType],
    ) -> Dict[str, OpNetPayloadType]:
        canonicalSubports: Dict[str, OpNetPayloadType] = {}
        for subportName, payloadType in subports.items():
            normalizedSubportName = cls._normalizeName(
                label=f"{endpointLabel} subport name",
                value=subportName,
            )
            cls._validateSubportEndpointNamePart(
                label=f"{endpointLabel} subport name",
                value=normalizedSubportName,
            )
            canonicalPayloadType = OpNetPayloadType()
            canonicalPayloadType.CopyFrom(payloadType)
            cls._canonicalizePayloadType(
                link_name=f"{endpointLabel}/{normalizedSubportName}",
                payload_type=canonicalPayloadType,
            )
            canonicalSubports[normalizedSubportName] = canonicalPayloadType
        return canonicalSubports

    @staticmethod
    def _subportPayloadsEqual(
        left: Dict[str, OpNetPayloadType],
        right: Dict[str, OpNetPayloadType],
    ) -> bool:
        if set(left.keys()) != set(right.keys()):
            return False
        for subportName in left:
            if left[subportName] != right[subportName]:
                return False
        return True

    def _validateScatterGatherInvariants(
        self,
        *,
        connectionLinks: List[tuple[str, str, str, str, str, str]],
    ) -> None:
        if not self._scatterPorts and not self._gatherPorts and not self._scatterGatherBindings:
            return
        hasGroupMetadata = bool(
            self._scattererGroupByScatterPort
            or self._gathererGroupByGatherPort
            or self._scatterGatherGroupBindings
            or any(plan.getLinkGroupName() is not None for plan in self._links.values())
        )
        if not hasGroupMetadata:
            self._validateLegacyScatterGatherInvariants(connectionLinks=connectionLinks)
            return

        scatterKeys = sorted(self._scatterPorts.keys())
        gatherKeys = sorted(self._gatherPorts.keys())
        bindingItems = sorted(self._scatterGatherBindings.items())

        for scatterKey in scatterKeys:
            if scatterKey not in self._scatterGatherBindings:
                raise ValueError(
                    f'Unpaired scatter port "{scatterKey[0]}.{scatterKey[1]}": every scatter port must bind to one gather port.'
                )

        gatherToScatters: Dict[tuple[str, str], List[tuple[str, str]]] = defaultdict(list)
        for scatterKey, gatherKey in bindingItems:
            if scatterKey not in self._scatterPorts:
                raise ValueError(
                    f'Scatter/gather binding references unknown scatter port "{scatterKey[0]}.{scatterKey[1]}".'
                )
            if gatherKey not in self._gatherPorts:
                raise ValueError(
                    f'Scatter/gather binding references unknown gather port "{gatherKey[0]}.{gatherKey[1]}".'
                )
            gatherToScatters[gatherKey].append(scatterKey)

        for gatherKey in gatherKeys:
            boundScatters = sorted(gatherToScatters.get(gatherKey, []))
            if not boundScatters:
                raise ValueError(
                    f'Unpaired gather port "{gatherKey[0]}.{gatherKey[1]}": every gather port must be bound from one scatter port.'
                )
            if len(boundScatters) > 1:
                scatterNames = ", ".join(
                    f"{scatterOperatorName}.{scatterPortName}"
                    for scatterOperatorName, scatterPortName in boundScatters
                )
                raise ValueError(
                    f'Gather port "{gatherKey[0]}.{gatherKey[1]}" is bound by multiple scatter ports: {scatterNames}.'
                )

        for scatterKey, gatherKey in bindingItems:
            scatterOperatorName, scatterPortName = scatterKey
            gatherOperatorName, gatherPortName = gatherKey
            scatterSubports = self._scatterPorts[scatterKey]
            gatherSubports = self._gatherPorts[gatherKey]

            if len(scatterSubports) != len(gatherSubports):
                raise ValueError(
                    f'Scatter/gather binding "{scatterOperatorName}.{scatterPortName}" -> '
                    f'"{gatherOperatorName}.{gatherPortName}" has cardinality mismatch: '
                    f"{len(scatterSubports)} scatter subports vs {len(gatherSubports)} gather subports."
                )

            scattererGroupName = self._scattererGroupByScatterPort.get(scatterKey)
            gathererGroupName = self._gathererGroupByGatherPort.get(gatherKey)
            if scattererGroupName is None:
                raise ValueError(
                    f'Scatter port "{scatterOperatorName}.{scatterPortName}" is missing scatterer link group metadata.'
                )
            if gathererGroupName is None:
                raise ValueError(
                    f'Gather port "{gatherOperatorName}.{gatherPortName}" is missing gatherer link group metadata.'
                )
            if self._groupTypeByName.get(scattererGroupName) != _LINK_GROUP_TYPE_SCATTERER:
                raise ValueError(
                    f'Link group "{scattererGroupName}" must be type SCATTERER.'
                )
            if self._groupTypeByName.get(gathererGroupName) != _LINK_GROUP_TYPE_GATHERER:
                raise ValueError(
                    f'Link group "{gathererGroupName}" must be type GATHERER.'
                )
            boundGathererGroupName = self._scatterGatherGroupBindings.get(scattererGroupName)
            if boundGathererGroupName != gathererGroupName:
                raise ValueError(
                    f'Scatterer link group "{scattererGroupName}" must bind to gatherer link group '
                    f'"{gathererGroupName}".'
                )

            scattererLinksBySubport = self._groupSublinksBySubport(groupName=scattererGroupName)
            gathererLinksBySubport = self._groupSublinksBySubport(groupName=gathererGroupName)
            if len(scattererLinksBySubport) != len(scatterSubports):
                raise ValueError(
                    f'Scatterer link group "{scattererGroupName}" has {len(scattererLinksBySubport)} sublinks, '
                    f"but scatter port {scatterOperatorName}.{scatterPortName} declares {len(scatterSubports)} subports."
                )
            if len(gathererLinksBySubport) != len(gatherSubports):
                raise ValueError(
                    f'Gatherer link group "{gathererGroupName}" has {len(gathererLinksBySubport)} sublinks, '
                    f"but gather port {gatherOperatorName}.{gatherPortName} declares {len(gatherSubports)} subports."
                )

            scatterSourceNodes: list[tuple[str, str]] = []
            for subportName, linkName in sorted(scattererLinksBySubport.items()):
                if subportName not in scatterSubports:
                    raise ValueError(
                        f'Scatterer link group "{scattererGroupName}" references unknown scatter subport '
                        f'"{scatterOperatorName}.{scatterPortName}/{subportName}".'
                    )
                plan = self._links[linkName]
                if plan.getLinkType() != _LINK_TYPE_REGULAR:
                    raise ValueError(
                        f'Scatterer link "{linkName}" must use link_type REGULAR.'
                    )
                producers = [a for a in plan._attachments if a.direction == "ingress"]
                if len(producers) != 1:
                    raise ValueError(
                        f'Scatterer link "{linkName}" must have exactly one producer attachment.'
                    )
                producerOperatorName = self._operatorNameForAttachment(
                    link_name=linkName,
                    attachment=producers[0],
                )
                expectedSourceEndpoint = self.canonicalSubportEndpointName(
                    portName=scatterPortName,
                    subportName=subportName,
                )
                if (
                    producerOperatorName != scatterOperatorName
                    or producers[0].port != expectedSourceEndpoint
                ):
                    raise ValueError(
                        f'Scatterer link group "{scattererGroupName}" subport "{subportName}" must start at '
                        f'"{scatterOperatorName}.{expectedSourceEndpoint}".'
                    )
                scatterSourceNodes.append((producerOperatorName, producers[0].port))

            gathererTargetNodes: list[tuple[str, str]] = []
            gathererProducerNodes: list[tuple[str, str]] = []
            gathererRootLinkName = self._gathererRootLinkByGroup.get(gathererGroupName)
            if not gathererRootLinkName:
                raise ValueError(
                    f'Gatherer link group "{gathererGroupName}" is missing root_link.'
                )
            for subportName, linkName in sorted(gathererLinksBySubport.items()):
                if subportName not in gatherSubports:
                    raise ValueError(
                        f'Gatherer link group "{gathererGroupName}" references unknown gather subport '
                        f'"{gatherOperatorName}.{gatherPortName}/{subportName}".'
                    )
                expectedLinkName = (
                    f"{gathererRootLinkName}{_SUBPORT_ENDPOINT_DELIMITER}{subportName}"
                )
                if linkName != expectedLinkName:
                    raise ValueError(
                        f'Gatherer link "{linkName}" must use canonical name "{expectedLinkName}".'
                    )
                plan = self._links[linkName]
                if plan.getLinkType() != _LINK_TYPE_GATHERER_SUBLINK:
                    raise ValueError(
                        f'Gatherer group sublink "{linkName}" must use link_type GATHERER_SUBLINK.'
                    )
                if plan.getParentLinkName() != gathererRootLinkName:
                    raise ValueError(
                        f'Gatherer sublink "{linkName}" must set parent_link="{gathererRootLinkName}".'
                    )
                producers = [a for a in plan._attachments if a.direction == "ingress"]
                consumers = [a for a in plan._attachments if a.direction == "egress"]
                if len(producers) != 1 or len(consumers) != 1:
                    raise ValueError(
                        f'Gatherer sublink "{linkName}" must have exactly one producer and one consumer.'
                    )
                producerOperatorName = self._operatorNameForAttachment(
                    link_name=linkName,
                    attachment=producers[0],
                )
                consumerOperatorName = self._operatorNameForAttachment(
                    link_name=linkName,
                    attachment=consumers[0],
                )
                expectedTargetEndpoint = self.canonicalSubportEndpointName(
                    portName=gatherPortName,
                    subportName=subportName,
                )
                if (
                    consumerOperatorName != gatherOperatorName
                    or consumers[0].port != expectedTargetEndpoint
                ):
                    raise ValueError(
                        f'Gatherer sublink "{linkName}" must terminate at '
                        f'"{gatherOperatorName}.{expectedTargetEndpoint}".'
                    )
                if self.isScatterSubportEndpoint(
                    operatorName=producerOperatorName,
                    endpointPortName=producers[0].port,
                ):
                    raise ValueError(
                        f'Gatherer sublink "{linkName}" must not directly originate from a scatterer subport.'
                    )
                gathererProducerNodes.append((producerOperatorName, producers[0].port))
                gathererTargetNodes.append((consumerOperatorName, consumers[0].port))

            linkAdjacency = self._buildEndpointAdjacency(connectionLinks=connectionLinks)
            sourceReachability = {
                sourceNode: self._endpointReachableNodes(
                    adjacency=linkAdjacency,
                    sourceNode=sourceNode,
                )
                for sourceNode in scatterSourceNodes
            }
            self._rejectSeveralProducersOnScatterGatherPath(
                adjacency=linkAdjacency,
                scatterReachableNodes=set().union(*sourceReachability.values()),
                gathererProducerNodes=gathererProducerNodes,
                scatterOperatorName=scatterOperatorName,
                scatterPortName=scatterPortName,
            )

            gathererBySourceCount = {
                targetNode: 0
                for targetNode in gathererTargetNodes
            }
            sourceByGathererCount = {
                sourceNode: 0
                for sourceNode in scatterSourceNodes
            }
            for sourceNode, reachableNodes in sourceReachability.items():
                for producerNode, targetNode in zip(gathererProducerNodes, gathererTargetNodes):
                    if producerNode in reachableNodes:
                        gathererBySourceCount[targetNode] += 1
                        sourceByGathererCount[sourceNode] += 1
            for targetNode, sourceCount in gathererBySourceCount.items():
                if sourceCount != 1:
                    raise ValueError(
                        f'Gatherer subport "{targetNode[0]}.{targetNode[1]}" must be reachable from exactly one scatterer subport '
                        f"(found {sourceCount})."
                    )
            for sourceNode, gathererCount in sourceByGathererCount.items():
                if gathererCount != 1:
                    raise ValueError(
                        f'Scatterer subport "{sourceNode[0]}.{sourceNode[1]}" must reach exactly one gatherer subport '
                        f"(found {gathererCount})."
                    )

    def _rejectSeveralProducersOnScatterGatherPath(
        self,
        *,
        adjacency: Dict[tuple[str, str], Set[tuple[str, str]]],
        scatterReachableNodes: Set[tuple[str, str]],
        gathererProducerNodes: List[tuple[str, str]],
        scatterOperatorName: str,
        scatterPortName: str,
    ) -> None:
        """Reject a link with several producers on a path from a scatter branch to its gather branch.

        A link is on such a path when one of its producers is reachable from a
        scatter branch and its consumer reaches a gather branch's producer
        (dataflow model §2; scatter/gather design §7.3 rule 7).
        """
        reverseAdjacency: DefaultDict[tuple[str, str], Set[tuple[str, str]]] = defaultdict(set)
        for sourceNode, targetNodes in adjacency.items():
            for targetNode in targetNodes:
                reverseAdjacency[targetNode].add(sourceNode)
        gatherReachingNodes: Set[tuple[str, str]] = set()
        for gathererProducerNode in gathererProducerNodes:
            gatherReachingNodes |= self._endpointReachableNodes(
                adjacency=reverseAdjacency,
                sourceNode=gathererProducerNode,
            )
        for linkName, plan in sorted(self._links.items()):
            producers = plan.producers()
            consumers = plan.consumers()
            if len(producers) < 2 or len(consumers) != 1 or plan.getLinkType() == _LINK_TYPE_CALL:
                continue
            consumerNode = (
                self._operatorNameForAttachment(link_name=linkName, attachment=consumers[0]),
                consumers[0].port,
            )
            producerNodes = [
                (self._operatorNameForAttachment(link_name=linkName, attachment=producer), producer.port)
                for producer in producers
            ]
            if consumerNode in gatherReachingNodes and any(
                producerNode in scatterReachableNodes for producerNode in producerNodes
            ):
                raise ValueError(
                    f'Link "{linkName}" is on a path from scatter port "{scatterOperatorName}.{scatterPortName}" '
                    f"to its gather port and must have exactly one producer (found {len(producers)})."
                )

    def _validateLegacyScatterGatherInvariants(
        self,
        *,
        connectionLinks: List[tuple[str, str, str, str, str, str]],
    ) -> None:
        scatterKeys = sorted(self._scatterPorts.keys())
        gatherKeys = sorted(self._gatherPorts.keys())
        bindingItems = sorted(self._scatterGatherBindings.items())

        for scatterKey in scatterKeys:
            if scatterKey not in self._scatterGatherBindings:
                raise ValueError(
                    f'Unpaired scatter port "{scatterKey[0]}.{scatterKey[1]}": every scatter port must bind to one gather port.'
                )

        gatherToScatters: Dict[tuple[str, str], List[tuple[str, str]]] = defaultdict(list)
        for scatterKey, gatherKey in bindingItems:
            if scatterKey not in self._scatterPorts:
                raise ValueError(
                    f'Scatter/gather binding references unknown scatter port "{scatterKey[0]}.{scatterKey[1]}".'
                )
            if gatherKey not in self._gatherPorts:
                raise ValueError(
                    f'Scatter/gather binding references unknown gather port "{gatherKey[0]}.{gatherKey[1]}".'
                )
            gatherToScatters[gatherKey].append(scatterKey)

        for gatherKey in gatherKeys:
            boundScatters = sorted(gatherToScatters.get(gatherKey, []))
            if not boundScatters:
                raise ValueError(
                    f'Unpaired gather port "{gatherKey[0]}.{gatherKey[1]}": every gather port must be bound from one scatter port.'
                )
            if len(boundScatters) > 1:
                scatterNames = ", ".join(
                    f"{scatterOperatorName}.{scatterPortName}"
                    for scatterOperatorName, scatterPortName in boundScatters
                )
                raise ValueError(
                    f'Gather port "{gatherKey[0]}.{gatherKey[1]}" is bound by multiple scatter ports: {scatterNames}.'
                )

        regularLinks = [
            (linkName, producerOperator, producerPort, consumerOperator, consumerPort)
            for (
                linkName,
                linkType,
                producerOperator,
                producerPort,
                consumerOperator,
                consumerPort,
            ) in connectionLinks
            if linkType == _LINK_TYPE_REGULAR
        ]
        linksByEndpoints: DefaultDict[tuple[str, str, str, str], List[str]] = defaultdict(list)
        linksByProducer: DefaultDict[tuple[str, str], List[tuple[str, str, str]]] = defaultdict(list)
        linksByConsumer: DefaultDict[tuple[str, str], List[tuple[str, str, str]]] = defaultdict(list)
        for linkName, producerOperator, producerPort, consumerOperator, consumerPort in regularLinks:
            linksByEndpoints[
                (producerOperator, producerPort, consumerOperator, consumerPort)
            ].append(linkName)
            linksByProducer[(producerOperator, producerPort)].append(
                (linkName, consumerOperator, consumerPort)
            )
            linksByConsumer[(consumerOperator, consumerPort)].append(
                (linkName, producerOperator, producerPort)
            )

        for scatterKey, gatherKey in bindingItems:
            scatterOperatorName, scatterPortName = scatterKey
            gatherOperatorName, gatherPortName = gatherKey
            scatterSubports = self._scatterPorts[scatterKey]
            gatherSubports = self._gatherPorts[gatherKey]

            if len(scatterSubports) != len(gatherSubports):
                raise ValueError(
                    f'Scatter/gather binding "{scatterOperatorName}.{scatterPortName}" -> '
                    f'"{gatherOperatorName}.{gatherPortName}" has cardinality mismatch: '
                    f"{len(scatterSubports)} scatter subports vs {len(gatherSubports)} gather subports."
                )

            scatterNames = set(scatterSubports.keys())
            gatherNames = set(gatherSubports.keys())
            if scatterNames != gatherNames:
                missingOnGather = sorted(scatterNames - gatherNames)
                missingOnScatter = sorted(gatherNames - scatterNames)
                raise ValueError(
                    f'Scatter/gather binding "{scatterOperatorName}.{scatterPortName}" -> '
                    f'"{gatherOperatorName}.{gatherPortName}" has subport name mismatch; '
                    f"missing on gather={missingOnGather}, missing on scatter={missingOnScatter}."
                )

            for subportName in sorted(scatterNames):
                scatterEndpoint = self.canonicalSubportEndpointName(
                    portName=scatterPortName,
                    subportName=subportName,
                )
                gatherEndpoint = self.canonicalSubportEndpointName(
                    portName=gatherPortName,
                    subportName=subportName,
                )
                matchingLinks = sorted(
                    linksByEndpoints.get(
                        (
                            scatterOperatorName,
                            scatterEndpoint,
                            gatherOperatorName,
                            gatherEndpoint,
                        ),
                        [],
                    )
                )
                if len(matchingLinks) != 1:
                    raise ValueError(
                        f'Gather subport "{gatherOperatorName}.{gatherPortName}/{subportName}" must be reachable '
                        f'from exactly one corresponding scatter subport "{scatterOperatorName}.{scatterPortName}/{subportName}" '
                        f"(found {len(matchingLinks)} links: {matchingLinks})."
                    )

                nonMatchingProducerLinks = sorted(
                    linkName
                    for linkName, consumerOperator, consumerPort in linksByProducer.get(
                        (scatterOperatorName, scatterEndpoint), []
                    )
                    if (
                        consumerOperator != gatherOperatorName
                        or consumerPort != gatherEndpoint
                    )
                )
                if nonMatchingProducerLinks:
                    raise ValueError(
                        f'Scatter subport "{scatterOperatorName}.{scatterPortName}/{subportName}" has non-corresponding links: '
                        f"{nonMatchingProducerLinks}."
                    )

                nonMatchingConsumerLinks = sorted(
                    linkName
                    for linkName, producerOperator, producerPort in linksByConsumer.get(
                        (gatherOperatorName, gatherEndpoint), []
                    )
                    if (
                        producerOperator != scatterOperatorName
                        or producerPort != scatterEndpoint
                    )
                )
                if nonMatchingConsumerLinks:
                    raise ValueError(
                        f'Gather subport "{gatherOperatorName}.{gatherPortName}/{subportName}" has non-corresponding links: '
                        f"{nonMatchingConsumerLinks}."
                    )

    def _groupSublinksBySubport(
        self,
        *,
        groupName: str,
    ) -> Dict[str, str]:
        sublinks: Dict[str, str] = {}
        for linkName, plan in self._links.items():
            if plan.getLinkGroupName() != groupName:
                continue
            subportName = plan.getGroupSubportName()
            if subportName is None:
                raise ValueError(
                    f'Link "{linkName}" is assigned to group "{groupName}" but missing group_subport.'
                )
            existing = sublinks.get(subportName)
            if existing is not None and existing != linkName:
                raise ValueError(
                    f'Link group "{groupName}" has multiple links for subport "{subportName}": '
                    f'"{existing}" and "{linkName}".'
                )
            sublinks[subportName] = linkName
        return sublinks

    @staticmethod
    def _buildEndpointAdjacency(
        *,
        connectionLinks: List[tuple[str, str, str, str, str, str]],
    ) -> Dict[tuple[str, str], Set[tuple[str, str]]]:
        adjacency: Dict[tuple[str, str], Set[tuple[str, str]]] = defaultdict(set)
        ingressEndpointsByOperator: DefaultDict[str, Set[tuple[str, str]]] = defaultdict(set)
        egressEndpointsByOperator: DefaultDict[str, Set[tuple[str, str]]] = defaultdict(set)
        for _, _, producerOperator, producerPort, consumerOperator, consumerPort in connectionLinks:
            producerNode = (producerOperator, producerPort)
            consumerNode = (consumerOperator, consumerPort)
            adjacency[producerNode].add(consumerNode)
            egressEndpointsByOperator[producerOperator].add(producerNode)
            ingressEndpointsByOperator[consumerOperator].add(consumerNode)
        for operatorName, ingressEndpoints in ingressEndpointsByOperator.items():
            egressEndpoints = egressEndpointsByOperator.get(operatorName, set())
            for ingressNode in ingressEndpoints:
                for egressNode in egressEndpoints:
                    adjacency[ingressNode].add(egressNode)
        return adjacency

    @staticmethod
    def _endpointReachableNodes(
        *,
        adjacency: Dict[tuple[str, str], Set[tuple[str, str]]],
        sourceNode: tuple[str, str],
    ) -> Set[tuple[str, str]]:
        reachableNodes: Set[tuple[str, str]] = set()
        queue: deque[tuple[str, str]] = deque([sourceNode])
        while queue:
            currentNode = queue.popleft()
            if currentNode in reachableNodes:
                continue
            reachableNodes.add(currentNode)
            for nextNode in sorted(adjacency.get(currentNode, set())):
                if nextNode not in reachableNodes:
                    queue.append(nextNode)
        return reachableNodes


class _FlowLinkPlan:
    """
    Builder returned by _InternalFlowGraph.getLink(); records producer/consumer for a link.
    Purely in-memory; no backends are touched.

    Each link defaults to link_type REGULAR unless changed by setLinkType.
    An attachment's `direction` is seen from the operator port: a producer is
    attached as "ingress" (it feeds the link) and a consumer as "egress".
    """

    def __init__(self, graph: _InternalFlowGraph, name: str):
        self._graph = graph
        self.name = name
        self._linkType: str = _LINK_TYPE_REGULAR
        self._linkGroupName: Optional[str] = None
        self._groupSubportName: Optional[str] = None
        self._parentLinkName: Optional[str] = None
        self._attachments: List[_Attachment] = []

    def setLinkType(self, *, linkType: str) -> "_FlowLinkPlan":
        normalizedLinkType = (linkType or "").strip().upper()
        if normalizedLinkType not in _SUPPORTED_LINK_TYPES:
            raise ValueError(f'Link "{self.name}" has unsupported link_type "{linkType}".')
        self._linkType = normalizedLinkType
        return self

    def getLinkType(self) -> str:
        return self._linkType

    def setLinkGroupName(self, *, linkGroupName: Optional[str]) -> "_FlowLinkPlan":
        if linkGroupName is None:
            self._linkGroupName = None
            return self
        normalizedLinkGroupName = (linkGroupName or "").strip()
        if not normalizedLinkGroupName:
            raise ValueError(f'Link "{self.name}" link_group must be non-empty when provided.')
        self._linkGroupName = normalizedLinkGroupName
        return self

    def getLinkGroupName(self) -> Optional[str]:
        return self._linkGroupName

    def setGroupSubportName(self, *, groupSubportName: Optional[str]) -> "_FlowLinkPlan":
        if groupSubportName is None:
            self._groupSubportName = None
            return self
        normalizedGroupSubportName = (groupSubportName or "").strip()
        if not normalizedGroupSubportName:
            raise ValueError(f'Link "{self.name}" group_subport must be non-empty when provided.')
        if _SUBPORT_ENDPOINT_DELIMITER in normalizedGroupSubportName:
            raise ValueError(
                f'Link "{self.name}" group_subport must not contain "{_SUBPORT_ENDPOINT_DELIMITER}".'
            )
        self._groupSubportName = normalizedGroupSubportName
        return self

    def getGroupSubportName(self) -> Optional[str]:
        return self._groupSubportName

    def setParentLinkName(self, *, parentLinkName: Optional[str]) -> "_FlowLinkPlan":
        if parentLinkName is None:
            self._parentLinkName = None
            return self
        normalizedParentLinkName = (parentLinkName or "").strip()
        if not normalizedParentLinkName:
            raise ValueError(f'Link "{self.name}" parent_link must be non-empty when provided.')
        self._parentLinkName = normalizedParentLinkName
        return self

    def getParentLinkName(self) -> Optional[str]:
        return self._parentLinkName

    def producers(self) -> List[_Attachment]:
        """Return the producer attachments, in the order they were added."""
        return [a for a in self._attachments if a.direction == "ingress"]

    def consumers(self) -> List[_Attachment]:
        """Return the consumer attachments, in the order they were added."""
        return [a for a in self._attachments if a.direction == "egress"]

    def addProducer(self, operator: OperatorDescriptor, *, port: str, payload_type: OpNetPayloadType) -> "_FlowLinkPlan":
        self._graph._canonicalizePayloadType(link_name=self.name, payload_type=payload_type)
        self._attachments.append(
            _Attachment(operator=operator, port=port, direction="ingress", payload_type=payload_type)
        )
        return self

    def addConsumer(self, operator: OperatorDescriptor, *, port: str, payload_type: OpNetPayloadType) -> "_FlowLinkPlan":
        self._graph._canonicalizePayloadType(link_name=self.name, payload_type=payload_type)
        self._attachments.append(
            _Attachment(operator=operator, port=port, direction="egress", payload_type=payload_type)
        )
        return self
