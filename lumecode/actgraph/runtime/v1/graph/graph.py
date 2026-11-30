from __future__ import annotations

import os
import re
from typing import Any
from typing import Callable
from typing import Mapping
from typing import Optional

from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.graph.internal_graph import _InternalFlowGraph
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumecode.actgraph.runtime.v1.graph.flow_graph import _LINK_TYPE_ASYNC_INJECTOR
from lumecode.actgraph.runtime.v1.graph.flow_graph import _LINK_TYPE_CALL
from lumecode.actgraph.runtime.v1.graph.flow_graph import _LINK_TYPE_GATHERER_SUBLINK
from lumecode.actgraph.runtime.v1.graph.flow_graph import _LINK_TYPE_SYNC_INJECTOR
from lumecode.actgraph.runtime.v1.graph.flow_graph import _LINK_TYPE_SYNC_RETRIEVER
from lumecode.actgraph.runtime.v1.image_build.registry_target import ImageOptions
from lumecode.actgraph.runtime.v1.image_build.registry_target import RegistryTarget
from lumecode.actgraph.runtime.v1.image_build.registry_target import parseImageReference
from lumecode.actgraph.runtime.v1.image_build.requirements_file import resolveRequirementsFile
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
)
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorPortDescriptor,
)
from lumecode.actgraph.runtime.v1.operator.operator_descriptor import OperatorDescriptor
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2


_GRAPH_TYPE_ATTR = "__lumeflow_graph_type__"
_MATERIALIZE_ATTR = "__lumeflow_graph_materialize__"
_VALID_GRAPH_TYPES = frozenset({"sync", "async"})
_CANONICAL_ANY_TYPE_PREFIX = "type.googleapis.com/"


def graph_type(value: str) -> Callable[[type], type]:
    normalized = value.strip().lower()
    if normalized not in _VALID_GRAPH_TYPES:
        raise ValueError(f"graph_type must be one of {sorted(_VALID_GRAPH_TYPES)}, got '{value}'")

    def _decorateGraphClass(cls: type) -> type:
        setattr(cls, _GRAPH_TYPE_ATTR, normalized)
        cls.validateGraphContract()
        return cls

    return _decorateGraphClass


def materialize(method: Callable[..., Any]) -> Callable[..., Any]:
    setattr(method, _MATERIALIZE_ATTR, True)
    return method


class GraphNotCompiledError(RuntimeError):
    """A graph with operators created from a class or a published image was materialized without `compileGraph`."""


def _imageKey(image: str, registry: Optional[RegistryTarget]) -> tuple:
    """Return the key one image read is kept under: the image and the registry's read address.

    `RegistryTarget` holds a dict of labels, so it cannot be a dict key itself.
    Its labels and login do not change which image is read.
    """
    if registry is None:
        return (image, None)
    return (image, registry.url, registry._pullPrefix())


class Graph:
    def __init__(self) -> None:
        self.__class__.validateGraphContract()
        self._resetGraphState()

    @classmethod
    def validateGraphContract(cls) -> None:
        graphType = cls._graphTypeValue()
        if graphType not in _VALID_GRAPH_TYPES:
            raise ValueError(
                f"{cls.__name__} must declare @graph_type('sync'|'async'); got '{graphType}'"
            )
        cls._materializeMethodName()

    @classmethod
    def graphType(cls) -> str:
        cls.validateGraphContract()
        graphType = cls._graphTypeValue()
        if graphType is None:
            raise ValueError(f"{cls.__name__} missing @graph_type annotation")
        return graphType

    @classmethod
    def materializeMethodName(cls) -> str:
        cls.validateGraphContract()
        methodName = cls._materializeMethodName()
        if methodName is None:
            raise ValueError(f"{cls.__name__} missing @materialize method")
        return methodName

    def materializeDag(self) -> dag_pb2.Dag:
        self.__class__.validateGraphContract()
        self._resetGraphState()
        methodName = self.__class__.materializeMethodName()
        materializeMethod = getattr(self, methodName)
        dag = materializeMethod()
        if not isinstance(dag, dag_pb2.Dag):
            raise TypeError(
                f"{self.__class__.__name__}.{methodName} must return dag_pb2.Dag, "
                f"got {type(dag).__name__}"
            )
        return dag

    def createOperatorFromImageDescriptor(
        self,
        *,
        name: str,
        descriptor: OperatorImageDescriptor,
        init_args: Optional[Dict[str, str]] = None,
        workload_identity: Optional[str] = None,
    ) -> OperatorDescriptor:
        """Declare an operator, optionally naming the identity it runs as.

        `workload_identity` is a canonical service principal
        `service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev`
        (identity design §3) and overrides the graph-wide annotation for this
        operator alone. Omitted, the operator falls back to
        `setWorkloadIdentity` and then to the cluster's default workload
        identity.

        Raises:
            InvalidWorkloadIdentityAnnotation: If `workload_identity` does not
                parse, so the mistake surfaces here rather than at submission.
        """
        if not isinstance(descriptor, OperatorImageDescriptor):
            raise TypeError("descriptor must be an OperatorImageDescriptor")
        normalizedName = name.strip()
        if not normalizedName:
            raise ValueError("operator name must be a non-empty string")
        operator = self._flowGraph().createOperatorFromImageDescriptor(
            name=normalizedName,
            descriptor=descriptor,
            init_args=init_args,
            workload_identity=workload_identity,
        )
        self._operatorDescriptors[normalizedName] = descriptor
        # Dataflow model §7.1: before the graph validates, every CALL port must
        # be the producer on exactly one call edge, and every SERVICE port the
        # consumer of exactly one, which all its callers join.
        for callPort in descriptor.callPorts:
            self._flowGraph().defineCallPort(
                operatorName=normalizedName,
                portName=callPort["name"],
                requestPayloadType=self._callPortPayload(normalizedName, callPort, "request"),
                responsePayloadType=self._callPortPayload(normalizedName, callPort, "response"),
            )
        for servicePort in descriptor.servicePorts:
            self._flowGraph().defineServicePort(
                operatorName=normalizedName,
                portName=servicePort["name"],
                requestPayloadType=self._callPortPayload(normalizedName, servicePort, "request"),
                responsePayloadType=self._callPortPayload(normalizedName, servicePort, "response"),
            )
        return operator

    def createOperatorFromClass(
        self,
        name: str,
        operatorClass: type,
        *,
        requirements: str | os.PathLike | None = None,
        image: Optional[ImageOptions] = None,
        init_args: Optional[Dict[str, str]] = None,
        workload_identity: Optional[str] = None,
    ) -> OperatorDescriptor:
        """Declare an operator whose image `compileGraph` builds from `operatorClass`.

        `requirements` is a path to a requirements file, or `None` for only the
        SDK. A relative path is resolved against the directory of the file that
        defines `operatorClass`. `compileGraph` builds one image per class with
        that class's requirements file and `image` options, so every node
        naming a class must name the same resolved file and give the same
        `image`. Until then the graph cannot be materialized. The image's ports
        come from the class's `@operator_ports` contract.

        Raises:
            GraphNotCompiledError: If this graph did not come from
                `compileGraph`, or names a class `compileGraph` did not see.
            TypeError: If `operatorClass` is not a class or `image` is not an
                `ImageOptions`; while `compileGraph` runs, if `requirements` is
                a list or tuple, a `bytes` path, or not a path.
            ValueError: While `compileGraph` runs, if another node names the
                same class with another requirements file or `image`, or if
                `requirements` is empty, is relative and the class's module
                has no file, or names something that is not a file.
            FileNotFoundError: While `compileGraph` runs, if the requirements
                file does not exist.
        """
        if not isinstance(operatorClass, type):
            raise TypeError("operatorClass must be a class")
        if image is not None and not isinstance(image, ImageOptions):
            raise TypeError(f"image must be an ImageOptions or None, got {type(image).__name__}")
        compiledImages = getattr(self, "_compiledImages", {})
        descriptor = compiledImages.get(operatorClass)
        if descriptor is None:
            # compileGraph sets this hook while it collects the class nodes.
            discoveryDescriptorFor = getattr(self, "_discoveryDescriptorFor", None)
            if discoveryDescriptorFor is None and getattr(self, "_compiled", False):
                raise GraphNotCompiledError(
                    f"class {operatorClass.__name__} was not seen when the graph was compiled; "
                    "compile again after changing the graph"
                )
            if discoveryDescriptorFor is None:
                raise GraphNotCompiledError(
                    f"operator {name} names class {operatorClass.__name__}; "
                    "call compileGraph(graph, target=...) first"
                )
            self._recordClassNode(
                name=name,
                operatorClass=operatorClass,
                requirementsFile=resolveRequirementsFile(operatorClass, requirements),
                image=image if image is not None else ImageOptions(),
            )
            descriptor = discoveryDescriptorFor(operatorClass)
        return self.createOperatorFromImageDescriptor(
            name=name,
            descriptor=descriptor,
            init_args=init_args,
            workload_identity=workload_identity,
        )

    def createOperatorFromImage(
        self,
        name: str,
        image: str,
        *,
        registry: Optional[RegistryTarget] = None,
        init_args: Optional[Dict[str, str]] = None,
        workload_identity: Optional[str] = None,
    ) -> OperatorDescriptor:
        """Declare an operator from a published image whose ports `compileGraph` reads from its labels.

        `image` is `<host>[:port]/<repository>:<tag>` or
        `<host>[:port]/<repository>@sha256:<64 hex>`. `compileGraph` resolves a
        tag to a digest and builds the ports from the image's `lore.ports.*`
        labels. With `registry`, `image` must start with its pull address and
        the image is read through its `url` with its login; without it, the
        image is read from its own host with no login.

        Raises:
            ValueError: If `image` is not a full reference.
            GraphNotCompiledError: If this graph did not come from
                `compileGraph`, or names an image `compileGraph` did not see.
        """
        parseImageReference(image)
        if registry is not None and not isinstance(registry, RegistryTarget):
            raise TypeError(f"registry must be a RegistryTarget or None, got {type(registry).__name__}")
        key = _imageKey(image, registry)
        resolvedImages = getattr(self, "_resolvedImages", {})
        descriptor = resolvedImages.get(key)
        if descriptor is None:
            # compileGraph sets this hook while it collects the nodes.
            discoveryImageResolver = getattr(self, "_discoveryImageResolver", None)
            if discoveryImageResolver is None and getattr(self, "_compiled", False):
                raise GraphNotCompiledError(
                    f"image {image} was not seen when the graph was compiled; "
                    "compile again after changing the graph"
                )
            if discoveryImageResolver is None:
                raise GraphNotCompiledError(
                    f"operator {name} names image {image}; call compileGraph(graph) first"
                )
            # Kept here, so each image is read once per compile and the compiled graph reuses it.
            descriptor = discoveryImageResolver(image, registry)
            self._resolvedImages[key] = descriptor
        return self.createOperatorFromImageDescriptor(
            name=name,
            descriptor=descriptor,
            init_args=init_args,
            workload_identity=workload_identity,
        )

    def connect(
        self,
        *,
        from_: dict[str, str],
        to: dict[str, str],
        linkName: Optional[str] = None,
    ) -> None:
        """Connect a producer port to a consumer port.

        From an egress port (or scatter subport) to an ingress port (or gather
        subport), this adds the producer to a topology-declared link. Connecting
        several producers with the same `linkName` and the same consumer gives
        that link several producers (dataflow model §2).

        From a CALL port to a SERVICE port, this declares a call edge (dataflow
        model §7.1): the request and response types must match. Without
        `linkName`, every caller of one SERVICE port joins one call edge named
        after it.
        """
        fromOperatorName, fromPortName = self._parseEndpoint(endpoint=from_, endpointName="from")
        toOperatorName, toPortName = self._parseEndpoint(endpoint=to, endpointName="to")

        fromOperator = self._requireOperator(operatorName=fromOperatorName)
        toOperator = self._requireOperator(operatorName=toOperatorName)

        fromCallPort = self._findCallPortDescriptor(
            operatorName=fromOperatorName, portName=fromPortName, section="callPorts"
        )
        toServicePort = self._findCallPortDescriptor(
            operatorName=toOperatorName, portName=toPortName, section="servicePorts"
        )
        fromIsCallPort = fromCallPort is not None or self._findCallPortDescriptor(
            operatorName=fromOperatorName, portName=fromPortName, section="servicePorts"
        ) is not None
        toIsCallPort = toServicePort is not None or self._findCallPortDescriptor(
            operatorName=toOperatorName, portName=toPortName, section="callPorts"
        ) is not None
        if fromIsCallPort or toIsCallPort:
            if fromCallPort is None or toServicePort is None:
                raise ValueError(
                    f"a call edge runs from a CALL port to a SERVICE port; '{fromOperatorName}.{fromPortName}' -> "
                    f"'{toOperatorName}.{toPortName}' is not one, and CALL and SERVICE ports never appear on "
                    "topology-declared links"
                )
            self._connectCall(
                fromOperator=fromOperator,
                fromOperatorName=fromOperatorName,
                callPort=fromCallPort,
                toOperator=toOperator,
                toOperatorName=toOperatorName,
                servicePort=toServicePort,
                linkName=linkName,
            )
            return

        (
            normalizedFromPortName,
            fromSubportName,
        ) = self._splitPortAndOptionalSubport(
            endpointName="from",
            portName=fromPortName,
        )
        (
            normalizedToPortName,
            toSubportName,
        ) = self._splitPortAndOptionalSubport(
            endpointName="to",
            portName=toPortName,
        )

        if fromSubportName is not None and toSubportName is not None:
            raise ValueError(
                "Direct scatterer-subport to gatherer-subport connections are not allowed. "
                "Route through at least one intervening regular operator port."
            )

        if fromSubportName is None:
            fromPort = self._requirePortDescriptor(
                operatorName=fromOperatorName,
                portName=normalizedFromPortName,
                direction="egress",
            )
            fromPayload = self._payloadFromDescriptor(port=fromPort)
            resolvedFromEndpointPort = normalizedFromPortName
        else:
            fromPayload = self._flowGraph().getScatterSubportPayload(
                operatorName=fromOperatorName,
                portName=normalizedFromPortName,
                subportName=fromSubportName,
            )
            resolvedFromEndpointPort = _InternalFlowGraph.canonicalSubportEndpointName(
                portName=normalizedFromPortName,
                subportName=fromSubportName,
            )

        if toSubportName is None:
            toPort = self._requirePortDescriptor(
                operatorName=toOperatorName,
                portName=normalizedToPortName,
                direction="ingress",
            )
            toPayload = self._payloadFromDescriptor(port=toPort)
            resolvedToEndpointPort = normalizedToPortName
        else:
            toPayload = self._flowGraph().getGatherSubportPayload(
                operatorName=toOperatorName,
                portName=normalizedToPortName,
                subportName=toSubportName,
            )
            resolvedToEndpointPort = _InternalFlowGraph.canonicalSubportEndpointName(
                portName=normalizedToPortName,
                subportName=toSubportName,
            )

        self._ensurePayloadsCompatible(
            fromPayload=fromPayload,
            toPayload=toPayload,
            fromEndpoint=f"{fromOperatorName}.{resolvedFromEndpointPort}",
            toEndpoint=f"{toOperatorName}.{resolvedToEndpointPort}",
        )

        if toSubportName is not None:
            if isinstance(linkName, str) and linkName.strip():
                raise ValueError(
                    "linkName must not be provided when destination is a gatherer subport."
                )
            gathererRootLinkName = self._flowGraph().getGathererRootLinkForGatherPort(
                gatherOperatorName=toOperatorName,
                gatherPortName=normalizedToPortName,
            )
            if gathererRootLinkName is None:
                raise ValueError(
                    f'Gather port "{toOperatorName}.{normalizedToPortName}" must be declared via '
                    "defineScatterGather before connecting gatherer subports."
                )
            resolvedLinkName = _InternalFlowGraph.canonicalSubportEndpointName(
                portName=gathererRootLinkName,
                subportName=toSubportName,
            )
        else:
            resolvedLinkName = self._resolveLinkName(
                linkName=linkName,
                defaultValue=self._autoGeneratedLinkName(
                    fromOperatorName=fromOperatorName,
                    fromPortName=resolvedFromEndpointPort,
                    toOperatorName=toOperatorName,
                    toPortName=resolvedToEndpointPort,
                ),
            )

        scattererGroupName = None
        if fromSubportName is not None:
            scattererGroupName = self._flowGraph().getScattererGroupForScatterPort(
                scatterOperatorName=fromOperatorName,
                scatterPortName=normalizedFromPortName,
            )
            if scattererGroupName is None:
                raise ValueError(
                    f'Scatter port "{fromOperatorName}.{normalizedFromPortName}" must be declared via '
                    "defineScatterGather before connecting scatterer subports."
                )
        gathererGroupName = None
        if toSubportName is not None:
            gathererGroupName = self._flowGraph().getGathererGroupForGatherPort(
                gatherOperatorName=toOperatorName,
                gatherPortName=normalizedToPortName,
            )
            gathererRootLinkName = self._flowGraph().getGathererRootLinkForGatherPort(
                gatherOperatorName=toOperatorName,
                gatherPortName=normalizedToPortName,
            )
            if gathererGroupName is None or gathererRootLinkName is None:
                raise ValueError(
                    f'Gather port "{toOperatorName}.{normalizedToPortName}" must be declared via '
                    "defineScatterGather before connecting gatherer subports."
                )

        plan = self._flowGraph().getLink(name=resolvedLinkName)
        self._addProducerAndSoleConsumer(
            plan=plan,
            producer=fromOperator,
            producerPort=resolvedFromEndpointPort,
            producerPayload=fromPayload,
            consumer=toOperator,
            consumerName=toOperatorName,
            consumerPort=resolvedToEndpointPort,
            consumerPayload=toPayload,
        )
        if fromSubportName is not None:
            self._flowGraph().annotateLinkGroupMembership(
                linkName=resolvedLinkName,
                linkGroupName=scattererGroupName,
                groupSubportName=fromSubportName,
            )
        if toSubportName is not None:
            self._flowGraph().annotateLinkGroupMembership(
                linkName=resolvedLinkName,
                linkGroupName=gathererGroupName,
                groupSubportName=toSubportName,
                parentLinkName=gathererRootLinkName,
                linkType=_LINK_TYPE_GATHERER_SUBLINK,
            )

    def _connectCall(
        self,
        *,
        fromOperator: OperatorDescriptor,
        fromOperatorName: str,
        callPort: Mapping[str, Any],
        toOperator: OperatorDescriptor,
        toOperatorName: str,
        servicePort: Mapping[str, Any],
        linkName: Optional[str],
    ) -> None:
        fromEndpoint = f"{fromOperatorName}.{callPort['name']}"
        toEndpoint = f"{toOperatorName}.{servicePort['name']}"
        for payloadKey in ("request", "response"):
            self._ensurePayloadsCompatible(
                fromPayload=self._callPortPayload(fromOperatorName, callPort, payloadKey),
                toPayload=self._callPortPayload(toOperatorName, servicePort, payloadKey),
                fromEndpoint=f"{fromEndpoint} {payloadKey}",
                toEndpoint=f"{toEndpoint} {payloadKey}",
            )
        resolvedLinkName = self._resolveLinkName(
            linkName=linkName,
            defaultValue=self._sanitizeLinkName(f"call-{toOperatorName}-{servicePort['name']}"),
        )
        plan = self._flowGraph().getLink(name=resolvedLinkName)
        if plan.getLinkType() != _LINK_TYPE_CALL:
            if plan._attachments:
                raise ValueError(
                    f"link '{resolvedLinkName}' is a {plan.getLinkType()} link; a call edge needs its own link"
                )
            plan.setLinkType(linkType=_LINK_TYPE_CALL)
        request = self._callPortPayload(toOperatorName, servicePort, "request")
        self._addProducerAndSoleConsumer(
            plan=plan,
            producer=fromOperator,
            producerPort=callPort["name"],
            producerPayload=self._callPortPayload(fromOperatorName, callPort, "request"),
            consumer=toOperator,
            consumerName=toOperatorName,
            consumerPort=servicePort["name"],
            consumerPayload=request,
        )

    def _addProducerAndSoleConsumer(
        self,
        *,
        plan: Any,
        producer: OperatorDescriptor,
        producerPort: str,
        producerPayload: opnet_types_pb2.OpNetPayloadType,
        consumer: OperatorDescriptor,
        consumerName: str,
        consumerPort: str,
        consumerPayload: opnet_types_pb2.OpNetPayloadType,
    ) -> None:
        """Add a producer to `plan`, and its consumer unless the link already has it.

        A link has one consumer (dataflow model §2): another connect to the same
        link must name the same consumer port.
        """
        existingConsumers = plan.consumers()
        for existing in existingConsumers:
            if (existing.operator.name, existing.port) != (consumerName, consumerPort):
                raise ValueError(
                    f"link '{plan.name}' already ends at '{existing.operator.name}.{existing.port}'; "
                    f"a link has one consumer, so it cannot also end at '{consumerName}.{consumerPort}'"
                )
        plan.addProducer(producer, port=producerPort, payload_type=producerPayload)
        if not existingConsumers:
            plan.addConsumer(consumer, port=consumerPort, payload_type=consumerPayload)

    def _findCallPortDescriptor(
        self,
        *,
        operatorName: str,
        portName: str,
        section: str,
    ) -> Optional[Mapping[str, Any]]:
        descriptor = self._operatorDescriptors.get(operatorName)
        if descriptor is None:
            return None
        for port in getattr(descriptor, section):
            if port["name"] == portName:
                return port
        return None

    def _callPortPayload(
        self,
        operatorName: str,
        port: Mapping[str, Any],
        payloadKey: str,
    ) -> opnet_types_pb2.OpNetPayloadType:
        return self._payloadFromScatterGatherSubportDescriptor(
            sectionLabel=f"{operatorName}.{port['name']} {payloadKey}",
            subportDescriptor=port[payloadKey],
        )

    def defineScatterGather(
        self,
        *,
        scatterPort: dict[str, str],
        gatherPort: dict[str, str],
        scattererGroupName: Optional[str] = None,
        gathererGroupName: Optional[str] = None,
        gathererRootLinkName: Optional[str] = None,
    ) -> None:
        scatterOperatorName, scatterPortName = self._parseEndpoint(
            endpoint=scatterPort,
            endpointName="scatterPort",
        )
        gatherOperatorName, gatherPortName = self._parseEndpoint(
            endpoint=gatherPort,
            endpointName="gatherPort",
        )
        self._requireOperator(operatorName=scatterOperatorName)
        self._requireOperator(operatorName=gatherOperatorName)

        scatterPortDescriptor = self._requireScatterPortDescriptor(
            operatorName=scatterOperatorName,
            scatterPortName=scatterPortName,
        )
        gatherPortDescriptor = self._requireGatherPortDescriptor(
            operatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
        )
        scatterSubports = self._payloadsForScatterSubports(
            operatorName=scatterOperatorName,
            scatterPortName=scatterPortName,
            scatterPortDescriptor=scatterPortDescriptor,
        )
        gatherSubports = self._payloadsForGatherSubports(
            operatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
            gatherPortDescriptor=gatherPortDescriptor,
        )
        self._flowGraph().defineScatterGather(
            scatterOperatorName=scatterOperatorName,
            scatterPortName=scatterPortName,
            scatterEgressSubports=scatterSubports,
            gatherOperatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
            gatherIngressSubports=gatherSubports,
            scattererGroupName=scattererGroupName,
            gathererGroupName=gathererGroupName,
            gathererRootLinkName=gathererRootLinkName,
        )

    def scatterSubportRef(
        self,
        *,
        operatorName: str,
        scatterPortName: str,
        subportName: str,
    ) -> dict[str, str]:
        return {
            "operator_name": operatorName,
            "port_name": _InternalFlowGraph.canonicalSubportEndpointName(
                portName=scatterPortName,
                subportName=subportName,
            ),
        }

    def gatherSubportRef(
        self,
        *,
        operatorName: str,
        gatherPortName: str,
        subportName: str,
    ) -> dict[str, str]:
        return {
            "operator_name": operatorName,
            "port_name": _InternalFlowGraph.canonicalSubportEndpointName(
                portName=gatherPortName,
                subportName=subportName,
            ),
        }

    def setIngress(
        self,
        *,
        to: dict[str, str],
        linkName: Optional[str] = None,
    ) -> None:
        toOperatorName, toPortName = self._parseEndpoint(endpoint=to, endpointName="to")
        toOperator = self._requireOperator(operatorName=toOperatorName)
        toPort = self._requirePortDescriptor(
            operatorName=toOperatorName,
            portName=toPortName,
            direction="ingress",
        )
        toPayload = self._payloadFromDescriptor(port=toPort)

        injectorType = (
            _LINK_TYPE_SYNC_INJECTOR
            if self.__class__.graphType() == "sync"
            else _LINK_TYPE_ASYNC_INJECTOR
        )
        resolvedLinkName = self._resolveLinkName(
            linkName=linkName,
            defaultValue=self._autoGeneratedIngressLinkName(
                toOperatorName=toOperatorName,
                toPortName=toPortName,
            ),
        )

        self._flowGraph().getLink(name=resolvedLinkName).setLinkType(linkType=injectorType).addConsumer(
            toOperator,
            port=toPortName,
            payload_type=toPayload,
        )

    def setEgress(
        self,
        *,
        from_: dict[str, str],
        linkName: Optional[str] = None,
    ) -> None:
        if self.__class__.graphType() != "sync":
            raise ValueError("setEgress is only allowed on @graph_type('sync') graphs")

        fromOperatorName, fromPortName = self._parseEndpoint(endpoint=from_, endpointName="from")
        fromOperator = self._requireOperator(operatorName=fromOperatorName)
        fromPort = self._requirePortDescriptor(
            operatorName=fromOperatorName,
            portName=fromPortName,
            direction="egress",
        )
        fromPayload = self._payloadFromDescriptor(port=fromPort)

        resolvedLinkName = self._resolveLinkName(
            linkName=linkName,
            defaultValue=self._autoGeneratedEgressLinkName(
                fromOperatorName=fromOperatorName,
                fromPortName=fromPortName,
            ),
        )

        self._flowGraph().getLink(name=resolvedLinkName).setLinkType(
            linkType=_LINK_TYPE_SYNC_RETRIEVER
        ).addProducer(
            fromOperator,
            port=fromPortName,
            payload_type=fromPayload,
        )

    def setAllowLoops(self, value: bool) -> None:
        self._flowGraph().setAllowLoops(value)

    def getAllowLoops(self) -> bool:
        return self._flowGraph().getAllowLoops()

    def setDagName(self, name: str) -> None:
        self._flowGraph().setName(name)

    def setWorkloadIdentity(self, value: Optional[str]) -> None:
        """Set the workload identity every unannotated operator runs as.

        A canonical service principal
        `service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev`
        (identity design §3); `None` clears it and leaves the cluster's default
        in effect.

        Raises:
            InvalidWorkloadIdentityAnnotation: If `value` does not parse.
        """
        self._flowGraph().setWorkloadIdentity(value)

    def getWorkloadIdentity(self) -> Optional[str]:
        """Return the graph-wide workload identity annotation, if any."""
        return self._flowGraph().getWorkloadIdentity()

    def createDag(self) -> dag_pb2.Dag:
        return self._flowGraph().createDag()

    def validate(self, *, allowLoop: bool = False) -> bool:
        return self._flowGraph().validate(allowLoop=allowLoop)

    def protoPayload(self, schema: str) -> opnet_types_pb2.OpNetPayloadType:
        return self._flowGraph().protoPayload(schema)

    def jsonPayload(self, schema: str) -> opnet_types_pb2.OpNetPayloadType:
        return self._flowGraph().jsonPayload(schema)

    @classmethod
    def _graphTypeValue(cls) -> Optional[str]:
        value = getattr(cls, _GRAPH_TYPE_ATTR, None)
        if not isinstance(value, str):
            return None
        return value.strip().lower()

    @classmethod
    def _materializeMethodName(cls) -> Optional[str]:
        names: list[str] = []
        for name, rawValue in cls.__dict__.items():
            candidate = rawValue
            if isinstance(rawValue, staticmethod):
                candidate = rawValue.__func__
            elif isinstance(rawValue, classmethod):
                candidate = rawValue.__func__
            if callable(candidate) and getattr(candidate, _MATERIALIZE_ATTR, False):
                names.append(name)

        if len(names) == 1:
            return names[0]
        if len(names) == 0:
            raise ValueError(f"{cls.__name__} must define exactly one @materialize method")
        raise ValueError(
            f"{cls.__name__} defines multiple @materialize methods: {sorted(names)}"
        )

    def _resetGraphState(self) -> None:
        # `_compiledImages`, `_classNodes` and `_resolvedImages`, set by
        # compileGraph, stay: every materialize rebuilds the class and image
        # nodes from them.
        self._graphFacade = FlowGraph()
        self._operatorDescriptors: dict[str, OperatorImageDescriptor] = {}

    def _recordClassNode(
        self,
        *,
        name: str,
        operatorClass: type,
        requirementsFile: str | None,
        image: ImageOptions,
    ) -> None:
        """Record the build inputs of a class node; one class gets one image."""
        recorded = self._classNodes.get(operatorClass)
        if recorded is not None and recorded != (requirementsFile, image):
            raise ValueError(
                f"operator {name} names class {operatorClass.__name__} with requirements file "
                f"{requirementsFile} and image {image!r}, but another node names it with "
                f"requirements file {recorded[0]} and image {recorded[1]!r}; "
                "one class gets one image"
            )
        self._classNodes[operatorClass] = (requirementsFile, image)

    def _flowGraph(self) -> FlowGraph:
        graph = getattr(self, "_graphFacade", None)
        if graph is None:
            self._resetGraphState()
            graph = self._graphFacade
        return graph

    def _parseEndpoint(self, *, endpoint: dict[str, str], endpointName: str) -> tuple[str, str]:
        if not isinstance(endpoint, dict):
            raise TypeError(f"{endpointName} endpoint must be a dictionary")
        operatorName = str(endpoint.get("operator_name", "")).strip()
        portName = str(endpoint.get("port_name", "")).strip()
        if not operatorName:
            raise ValueError(f"{endpointName}.operator_name must be a non-empty string")
        if not portName:
            raise ValueError(f"{endpointName}.port_name must be a non-empty string")
        return operatorName, portName

    def _splitPortAndOptionalSubport(
        self,
        *,
        endpointName: str,
        portName: str,
    ) -> tuple[str, Optional[str]]:
        parsedSubport = _InternalFlowGraph.parseSubportEndpointName(
            endpointPortName=portName,
        )
        if parsedSubport is None:
            return portName, None
        _InternalFlowGraph._validateSubportEndpointNamePart(
            label=f"{endpointName}.port_name",
            value=parsedSubport[0],
        )
        _InternalFlowGraph._validateSubportEndpointNamePart(
            label=f"{endpointName}.subport_name",
            value=parsedSubport[1],
        )
        return parsedSubport[0], parsedSubport[1]

    def _requireOperator(self, *, operatorName: str) -> OperatorDescriptor:
        try:
            return self._flowGraph().getOperator(name=operatorName)
        except ValueError as exc:
            raise ValueError(
                f"operator '{operatorName}' must be created via createOperatorFromImageDescriptor before wiring"
            ) from exc

    def _requirePortDescriptor(
        self,
        *,
        operatorName: str,
        portName: str,
        direction: str,
    ) -> OperatorPortDescriptor:
        descriptor = self._operatorDescriptors.get(operatorName)
        if descriptor is None:
            raise ValueError(
                f"operator '{operatorName}' does not have an associated OperatorImageDescriptor"
            )

        matches = [
            port
            for port in descriptor.ports
            if port.name == portName and port.direction == direction
        ]
        if len(matches) == 0:
            raise ValueError(
                f"operator '{operatorName}' port '{portName}' is not declared as {direction}"
            )
        if len(matches) > 1:
            raise ValueError(
                f"operator '{operatorName}' port '{portName}' is ambiguously declared as {direction}"
            )
        return matches[0]

    def _requireScatterPortDescriptor(
        self,
        *,
        operatorName: str,
        scatterPortName: str,
    ) -> Mapping[str, object]:
        descriptor = self._operatorDescriptors.get(operatorName)
        if descriptor is None:
            raise ValueError(
                f"operator '{operatorName}' does not have an associated OperatorImageDescriptor"
            )
        matches = [
            scatterPort
            for scatterPort in descriptor.scatterPorts
            if scatterPort.get("name") == scatterPortName
        ]
        if not matches:
            raise ValueError(
                f"operator '{operatorName}' scatter port '{scatterPortName}' is not declared"
            )
        if len(matches) > 1:
            raise ValueError(
                f"operator '{operatorName}' scatter port '{scatterPortName}' is ambiguously declared"
            )
        return matches[0]

    def _requireGatherPortDescriptor(
        self,
        *,
        operatorName: str,
        gatherPortName: str,
    ) -> Mapping[str, object]:
        descriptor = self._operatorDescriptors.get(operatorName)
        if descriptor is None:
            raise ValueError(
                f"operator '{operatorName}' does not have an associated OperatorImageDescriptor"
            )
        matches = [
            gatherPort
            for gatherPort in descriptor.gatherPorts
            if gatherPort.get("name") == gatherPortName
        ]
        if not matches:
            raise ValueError(
                f"operator '{operatorName}' gather port '{gatherPortName}' is not declared"
            )
        if len(matches) > 1:
            raise ValueError(
                f"operator '{operatorName}' gather port '{gatherPortName}' is ambiguously declared"
            )
        return matches[0]

    def _payloadsForScatterSubports(
        self,
        *,
        operatorName: str,
        scatterPortName: str,
        scatterPortDescriptor: Mapping[str, object],
    ) -> dict[str, opnet_types_pb2.OpNetPayloadType]:
        rawSubports = scatterPortDescriptor.get("egress")
        if not isinstance(rawSubports, list):
            raise ValueError(
                f"operator '{operatorName}' scatter port '{scatterPortName}' must declare egress subports"
            )
        payloads: dict[str, opnet_types_pb2.OpNetPayloadType] = {}
        for subport in rawSubports:
            if not isinstance(subport, Mapping):
                raise ValueError(
                    f"operator '{operatorName}' scatter port '{scatterPortName}' has invalid subport metadata"
                )
            subportName = str(subport.get("name", "")).strip()
            if not subportName:
                raise ValueError(
                    f"operator '{operatorName}' scatter port '{scatterPortName}' has unnamed subport"
                )
            if subportName in payloads:
                raise ValueError(
                    f"operator '{operatorName}' scatter port '{scatterPortName}' has duplicate subport '{subportName}'"
                )
            payloads[subportName] = self._payloadFromScatterGatherSubportDescriptor(
                sectionLabel=f"{operatorName}.{scatterPortName}/{subportName}",
                subportDescriptor=subport,
            )
        return payloads

    def _payloadsForGatherSubports(
        self,
        *,
        operatorName: str,
        gatherPortName: str,
        gatherPortDescriptor: Mapping[str, object],
    ) -> dict[str, opnet_types_pb2.OpNetPayloadType]:
        rawSubports = gatherPortDescriptor.get("ingress")
        if not isinstance(rawSubports, list):
            raise ValueError(
                f"operator '{operatorName}' gather port '{gatherPortName}' must declare ingress subports"
            )
        payloads: dict[str, opnet_types_pb2.OpNetPayloadType] = {}
        for subport in rawSubports:
            if not isinstance(subport, Mapping):
                raise ValueError(
                    f"operator '{operatorName}' gather port '{gatherPortName}' has invalid subport metadata"
                )
            subportName = str(subport.get("name", "")).strip()
            if not subportName:
                raise ValueError(
                    f"operator '{operatorName}' gather port '{gatherPortName}' has unnamed subport"
                )
            if subportName in payloads:
                raise ValueError(
                    f"operator '{operatorName}' gather port '{gatherPortName}' has duplicate subport '{subportName}'"
                )
            payloads[subportName] = self._payloadFromScatterGatherSubportDescriptor(
                sectionLabel=f"{operatorName}.{gatherPortName}/{subportName}",
                subportDescriptor=subport,
            )
        return payloads

    def _payloadFromScatterGatherSubportDescriptor(
        self,
        *,
        sectionLabel: str,
        subportDescriptor: Mapping[str, object],
    ) -> opnet_types_pb2.OpNetPayloadType:
        serializationFormat = subportDescriptor.get("serialization_format")
        typeUrl = str(subportDescriptor.get("type_url", "")).strip()
        if not typeUrl:
            raise ValueError(f"{sectionLabel} type_url must be a non-empty string")
        payload = opnet_types_pb2.OpNetPayloadType()
        payload.serialization_format = self._serializationFormatEnum(
            serializationFormat=serializationFormat,
        )
        payload.type_url = self._canonicalizeTypeUrl(
            serializationFormat=payload.serialization_format,
            typeUrl=typeUrl,
        )
        return payload

    def _payloadFromDescriptor(self, *, port: OperatorPortDescriptor) -> opnet_types_pb2.OpNetPayloadType:
        payload = opnet_types_pb2.OpNetPayloadType()
        payload.serialization_format = self._serializationFormatEnum(
            serializationFormat=port.serializationFormat
        )
        payload.type_url = self._canonicalizeTypeUrl(
            serializationFormat=payload.serialization_format,
            typeUrl=port.typeUrl,
        )
        return payload

    def _serializationFormatEnum(self, *, serializationFormat: object) -> int:
        if isinstance(serializationFormat, int):
            if serializationFormat == opnet_types_pb2.OpNetPayloadType.SERIALIZATION_FORMAT_UNSPECIFIED:
                raise ValueError("serialization format must not be SERIALIZATION_FORMAT_UNSPECIFIED")
            return serializationFormat

        normalized = str(serializationFormat).strip().upper()
        if "." in normalized:
            normalized = normalized.split(".")[-1]

        if normalized == "PROTO":
            return opnet_types_pb2.OpNetPayloadType.PROTO
        if normalized == "JSON":
            return opnet_types_pb2.OpNetPayloadType.JSON
        if normalized in {"", "SERIALIZATION_FORMAT_UNSPECIFIED"}:
            raise ValueError("serialization format must be PROTO or JSON")

        raise ValueError(f"unsupported serialization format '{serializationFormat}'")

    def _canonicalizeTypeUrl(self, *, serializationFormat: int, typeUrl: str) -> str:
        normalizedTypeUrl = typeUrl.strip()
        if not normalizedTypeUrl:
            raise ValueError("type_url must be non-empty")

        if serializationFormat != opnet_types_pb2.OpNetPayloadType.PROTO:
            return normalizedTypeUrl

        if normalizedTypeUrl.startswith(_CANONICAL_ANY_TYPE_PREFIX):
            return normalizedTypeUrl
        if "/" in normalizedTypeUrl:
            return normalizedTypeUrl
        return f"{_CANONICAL_ANY_TYPE_PREFIX}{normalizedTypeUrl}"

    def _ensurePayloadsCompatible(
        self,
        *,
        fromPayload: opnet_types_pb2.OpNetPayloadType,
        toPayload: opnet_types_pb2.OpNetPayloadType,
        fromEndpoint: str,
        toEndpoint: str,
    ) -> None:
        if fromPayload.serialization_format != toPayload.serialization_format:
            raise ValueError(
                f"serialization format mismatch between '{fromEndpoint}' and '{toEndpoint}'"
            )
        if fromPayload.type_url != toPayload.type_url:
            raise ValueError(
                f"type_url mismatch between '{fromEndpoint}' and '{toEndpoint}' after canonicalization"
            )

    def _resolveLinkName(self, *, linkName: Optional[str], defaultValue: str) -> str:
        if linkName is None:
            return defaultValue
        normalized = linkName.strip()
        if not normalized:
            raise ValueError("linkName must be a non-empty string when provided")
        return normalized

    def _autoGeneratedLinkName(
        self,
        *,
        fromOperatorName: str,
        fromPortName: str,
        toOperatorName: str,
        toPortName: str,
    ) -> str:
        return self._sanitizeLinkName(
            f"{fromOperatorName}-{fromPortName}-{toOperatorName}-{toPortName}"
        )

    def _autoGeneratedIngressLinkName(self, *, toOperatorName: str, toPortName: str) -> str:
        return self._sanitizeLinkName(f"ingress-{toOperatorName}-{toPortName}")

    def _autoGeneratedEgressLinkName(self, *, fromOperatorName: str, fromPortName: str) -> str:
        return self._sanitizeLinkName(f"egress-{fromOperatorName}-{fromPortName}")

    def _sanitizeLinkName(self, value: str) -> str:
        sanitized = re.sub(r"[^A-Za-z0-9]+", "-", value.strip())
        sanitized = sanitized.strip("-")
        if not sanitized:
            raise ValueError("auto-generated link name is empty")
        return sanitized
