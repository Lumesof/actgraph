from __future__ import annotations

from typing import Dict, Optional

from lumecode.actgraph.runtime.v1.graph.internal_graph import _InternalFlowGraph
from lumecode.actgraph.runtime.v1.operator.init_args import validateInitArgs
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
)
from lumecode.actgraph.runtime.v1.operator.operator_descriptor import OperatorDescriptor
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.identity_resolution import (
    GRAPH_ANNOTATION_SUBJECT,
    operatorAnnotationSubject,
    parseIdentityAnnotation,
    validateDagWorkloadIdentities,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2

_LINK_TYPE_REGULAR = "REGULAR"
_LINK_TYPE_SYNC_INJECTOR = "SYNC_INJECTOR"
_LINK_TYPE_ASYNC_INJECTOR = "ASYNC_INJECTOR"
_LINK_TYPE_SYNC_RETRIEVER = "SYNC_RETRIEVER"
_LINK_TYPE_GATHERER_SUBLINK = "GATHERER_SUBLINK"
_LINK_TYPE_CALL = "CALL"
_INJECTOR_LINK_TYPES = {_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_ASYNC_INJECTOR}
_CALL_PORT_DIRECTIONS = (dag_pb2.Port.CALL, dag_pb2.Port.SERVICE)


def _egressOperatorsAndPorts(link: dag_pb2.Link) -> list[tuple[str, str]]:
    """Return the operator and port of every producer of the link, in order.

    A subport producer's port is `<port>/<subport>`, the endpoint name the
    graph uses. A link may have several producers (dataflow model §2); the
    graph's validation decides how many each link type allows.
    """

    producers: list[tuple[str, str]] = []
    for index, endpoint in enumerate(link.egress_endpoints):
        endpointKind = endpoint.WhichOneof("endpoint")
        if endpointKind == "port":
            producer = (endpoint.port.operator, endpoint.port.port)
        elif endpointKind == "subport":
            producer = (endpoint.subport.operator, f"{endpoint.subport.port}/{endpoint.subport.subport}")
        else:
            producer = ("", "")
        if not producer[0] or not producer[1]:
            raise ValueError(
                f'Link "{link.name}" egress_endpoints[{index}] must name an operator and a port.'
            )
        producers.append(producer)
    return producers


_DEFAULT_MIN_INSTANCES = 1
_DEFAULT_MAX_INSTANCES = 1


class FlowGraph:
    """Internal graph-builder for constructing and validating Flow DAGs.

    This class wraps the in-memory planning graph and provides methods for:

    1. Declaring operators and links.
    2. Assigning typed ingress/egress ports.
    3. Validating graph integrity.
    4. Materializing a ``dag_pb2.Dag`` for submission.
    """

    def __init__(
        self,
        *,
        backend: object | None = None,
        dag: Optional[dag_pb2.Dag] = None,
        name: Optional[str] = None,
    ):
        self._backend = backend
        self._graph = _InternalFlowGraph()
        self._name = name
        self._workloadIdentity: Optional[str] = None
        self._operatorWorkloadIdentities: Dict[str, str] = {}
        if dag is not None:
            self._loadDag(dag=dag, name_override=name)

    # -------- plan-building APIs (delegated to _InternalFlowGraph) --------

    def getLink(self, *, name: str):
        """Return an existing logical link plan, or create it if missing."""
        return self._graph.getLink(name=name)

    def getOperator(
        self,
        *,
        name: str,
        info: Optional[Dict[str, str]] = None,
        is_entrypoint: bool = False,
        init_args: Optional[Dict[str, str]] = None,
        workload_identity: Optional[str] = None,
    ) -> OperatorDescriptor:
        """Return an existing operator plan, or create it if missing.

        Args:
            name: Operator name.
            info: Optional metadata dictionary (for example image URL metadata).
            is_entrypoint: Marks this operator as graph entrypoint when true.
            init_args: Optional operator init args forwarded as CLI flags (e.g. {"threshold": "5"}).
            workload_identity: Optional service principal this operator runs as,
                overriding the graph annotation. `None` leaves any existing
                annotation untouched, because this method doubles as a lookup;
                pass `""` or call `setOperatorWorkloadIdentity` to clear one.

        Raises:
            ValueError: If init_args contains an unusable key or a non-string value.
            InvalidWorkloadIdentityAnnotation: If workload_identity is not a valid
                service principal.
        """
        validateInitArgs(init_args, operatorName=name)
        if workload_identity is not None:
            self.setOperatorWorkloadIdentity(name=name, value=workload_identity)
        return self._graph.getOperator(
            name=name, info=info, is_entrypoint=is_entrypoint, init_args=init_args
        )

    def createOperator(
        self,
        *,
        name: str,
        info: Dict[str, str],
        is_entrypoint: bool = False,
        init_args: Optional[Dict[str, str]] = None,
        workload_identity: Optional[str] = None,
    ) -> OperatorDescriptor:
        """Create and return a new operator plan.

        Args:
            init_args: Optional operator init args forwarded as CLI flags (e.g. {"threshold": "5"}).
            workload_identity: Optional service principal this operator runs as,
                overriding the graph annotation. `None` leaves any existing
                annotation untouched, because this method doubles as a lookup;
                pass `""` or call `setOperatorWorkloadIdentity` to clear one.

        Raises:
            ValueError: If an operator with the same name already exists, or
                init_args contains an unusable key or a non-string value.
            InvalidWorkloadIdentityAnnotation: If workload_identity is not a valid
                service principal.
        """
        validateInitArgs(init_args, operatorName=name)
        if workload_identity is not None:
            self.setOperatorWorkloadIdentity(name=name, value=workload_identity)
        return self._graph.createOperator(name=name, info=info, is_entrypoint=is_entrypoint, init_args=init_args)

    def createOperatorFromImageDescriptor(
        self,
        *,
        name: str,
        descriptor: OperatorImageDescriptor,
        init_args: Optional[Dict[str, str]] = None,
        workload_identity: Optional[str] = None,
    ) -> OperatorDescriptor:
        """Create and return a new operator plan from an image descriptor.

        Raises:
            TypeError: If descriptor is not an OperatorImageDescriptor.
            ValueError: If init_args contains an unusable key or a non-string value.
            InvalidWorkloadIdentityAnnotation: If workload_identity is not a valid
                service principal.
        """
        if not isinstance(descriptor, OperatorImageDescriptor):
            raise TypeError("descriptor must be an OperatorImageDescriptor")
        validateInitArgs(init_args, operatorName=name)
        if workload_identity is not None:
            self.setOperatorWorkloadIdentity(name=name, value=workload_identity)
        return self._graph.createOperator(
            name=name,
            # Dataflow model §6.1: the image's declared KV stores reach the DAG.
            info={"url": descriptor.imageUrl, "kv_stores": tuple(descriptor.kvStores)},
            is_entrypoint=False,
            init_args=init_args,
        )

    def protoPayload(self, schema: str) -> opnet_types_pb2.OpNetPayloadType:
        """Build a protobuf payload-type descriptor for ports and links."""
        return self._graph.protoPayload(schema)

    def jsonPayload(self, schema: str) -> opnet_types_pb2.OpNetPayloadType:
        """Build a JSON payload-type descriptor for ports and links."""
        return self._graph.jsonPayload(schema)

    def addProducer(
        self,
        *,
        link_name: str,
        operator: OperatorDescriptor,
        port: str,
        payload_type: opnet_types_pb2.OpNetPayloadType,
    ):
        """Attach a producer endpoint to a named link and return the link plan."""
        link = self._graph.getLink(name=link_name)
        return link.addProducer(operator, port=port, payload_type=payload_type)

    def addConsumer(
        self,
        *,
        link_name: str,
        operator: OperatorDescriptor,
        port: str,
        payload_type: opnet_types_pb2.OpNetPayloadType,
    ):
        """Attach a consumer endpoint to a named link and return the link plan."""
        link = self._graph.getLink(name=link_name)
        return link.addConsumer(operator, port=port, payload_type=payload_type)

    def defineScatterGather(
        self,
        *,
        scatterOperatorName: str,
        scatterPortName: str,
        scatterEgressSubports: Dict[str, opnet_types_pb2.OpNetPayloadType],
        gatherOperatorName: str,
        gatherPortName: str,
        gatherIngressSubports: Dict[str, opnet_types_pb2.OpNetPayloadType],
        scattererGroupName: Optional[str] = None,
        gathererGroupName: Optional[str] = None,
        gathererRootLinkName: Optional[str] = None,
    ) -> None:
        normalizedScattererGroupName = (
            scattererGroupName.strip()
            if isinstance(scattererGroupName, str) and scattererGroupName.strip()
            else f"scatterer::{scatterOperatorName}.{scatterPortName}"
        )
        normalizedGathererGroupName = (
            gathererGroupName.strip()
            if isinstance(gathererGroupName, str) and gathererGroupName.strip()
            else f"gatherer::{gatherOperatorName}.{gatherPortName}"
        )
        normalizedGathererRootLinkName = (
            gathererRootLinkName.strip()
            if isinstance(gathererRootLinkName, str) and gathererRootLinkName.strip()
            else f"gatherer-link::{gatherOperatorName}.{gatherPortName}"
        )
        self._graph.defineScatterPort(
            operatorName=scatterOperatorName,
            portName=scatterPortName,
            egressSubports=scatterEgressSubports,
        )
        self._graph.defineGatherPort(
            operatorName=gatherOperatorName,
            portName=gatherPortName,
            ingressSubports=gatherIngressSubports,
        )
        self._graph.defineScatterGatherBinding(
            scatterOperatorName=scatterOperatorName,
            scatterPortName=scatterPortName,
            gatherOperatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
        )
        self._graph.defineScatterGatherLinkGroups(
            scatterOperatorName=scatterOperatorName,
            scatterPortName=scatterPortName,
            gatherOperatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
            scattererGroupName=normalizedScattererGroupName,
            gathererGroupName=normalizedGathererGroupName,
            gathererRootLinkName=normalizedGathererRootLinkName,
        )

    def defineCallPort(
        self,
        *,
        operatorName: str,
        portName: str,
        requestPayloadType: opnet_types_pb2.OpNetPayloadType,
        responsePayloadType: opnet_types_pb2.OpNetPayloadType,
    ) -> None:
        """Declare a CALL port (dataflow model §7.1); `createDag` requires it to have a call edge."""
        self._graph.defineCallPort(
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
        requestPayloadType: opnet_types_pb2.OpNetPayloadType,
        responsePayloadType: opnet_types_pb2.OpNetPayloadType,
    ) -> None:
        """Declare a SERVICE port (dataflow model §7.1), the one entrypoint a call lands on."""
        self._graph.defineServicePort(
            operatorName=operatorName,
            portName=portName,
            requestPayloadType=requestPayloadType,
            responsePayloadType=responsePayloadType,
        )

    def getScatterSubportPayload(
        self,
        *,
        operatorName: str,
        portName: str,
        subportName: str,
    ) -> opnet_types_pb2.OpNetPayloadType:
        return self._graph.getScatterSubportPayload(
            operatorName=operatorName,
            portName=portName,
            subportName=subportName,
        )

    def getGatherSubportPayload(
        self,
        *,
        operatorName: str,
        portName: str,
        subportName: str,
    ) -> opnet_types_pb2.OpNetPayloadType:
        return self._graph.getGatherSubportPayload(
            operatorName=operatorName,
            portName=portName,
            subportName=subportName,
        )

    def getScattererGroupForScatterPort(
        self,
        *,
        scatterOperatorName: str,
        scatterPortName: str,
    ) -> Optional[str]:
        return self._graph.getScattererGroupForScatterPort(
            scatterOperatorName=scatterOperatorName,
            scatterPortName=scatterPortName,
        )

    def getGathererGroupForGatherPort(
        self,
        *,
        gatherOperatorName: str,
        gatherPortName: str,
    ) -> Optional[str]:
        return self._graph.getGathererGroupForGatherPort(
            gatherOperatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
        )

    def getGathererRootLinkForGatherPort(
        self,
        *,
        gatherOperatorName: str,
        gatherPortName: str,
    ) -> Optional[str]:
        return self._graph.getGathererRootLinkForGatherPort(
            gatherOperatorName=gatherOperatorName,
            gatherPortName=gatherPortName,
        )

    def annotateLinkGroupMembership(
        self,
        *,
        linkName: str,
        linkGroupName: str,
        groupSubportName: str,
        parentLinkName: Optional[str] = None,
        linkType: Optional[str] = None,
    ) -> None:
        plan = self.getLink(name=linkName)
        plan.setLinkGroupName(linkGroupName=linkGroupName)
        plan.setGroupSubportName(groupSubportName=groupSubportName)
        plan.setParentLinkName(parentLinkName=parentLinkName)
        if linkType is not None:
            plan.setLinkType(linkType=linkType)

    def createDag(self) -> dag_pb2.Dag:
        """Validate and serialize this graph into ``dag_pb2.Dag``.

        Returns:
            Fully-populated DAG protobuf ready for ``SubmitJob``.
        """
        # Validate to ensure we only emit valid DAGs (and that entrypoint is present/unique).
        self.validate(allowLoop=self._graph.getAllowLoops())

        dag_msg = dag_pb2.Dag()
        if self._name:
            dag_msg.name = self._name

        # Write graph_type derived from the injector link type.
        graph_type_str = self._graph.getGraphType()
        if graph_type_str == "SYNC":
            dag_msg.graph_type = dag_pb2.GraphType.SYNC
        elif graph_type_str == "ASYNC":
            dag_msg.graph_type = dag_pb2.GraphType.ASYNC

        dag_msg.allow_loops = self._graph.getAllowLoops()
        if self._workloadIdentity:
            dag_msg.default_workload_identity = self._workloadIdentity

        # Operators
        operator_msgs: Dict[str, dag_pb2.Operator] = {}
        for name, op in sorted(self._graph.iterOperators()):
            op_msg = dag_msg.operators.add()
            op_msg.name = name
            op_msg.image_url = getattr(op, "_url", op.info.get("url", ""))
            min_instances, max_instances = self._resolveOperatorInstancePolicy(op.info)
            op_msg.instance_policy.num_min_instances = min_instances
            op_msg.instance_policy.num_max_instances = max_instances
            init_args = self._graph.getOperatorInitArgs(name)
            if init_args:
                op_msg.init_args.update(init_args)
            operatorWorkloadIdentity = self._operatorWorkloadIdentities.get(name)
            if operatorWorkloadIdentity:
                op_msg.workload_identity = operatorWorkloadIdentity
            op_msg.kv_stores.extend(sorted(op.info.get("kv_stores", ())))
            if not op_msg.image_url:
                raise ValueError(f'Operator "{name}" is missing required url/image_url.')
            operator_msgs[name] = op_msg

        for scatterPortSpec in self._graph.iterScatterPortSpecs():
            op_msg = operator_msgs.get(scatterPortSpec.operatorName)
            if op_msg is None:
                raise ValueError(
                    f'Scatter port references unknown operator "{scatterPortSpec.operatorName}".'
                )
            scatterPortMsg = op_msg.scatter_ports.add()
            scatterPortMsg.name = scatterPortSpec.portName
            for subportSpec in scatterPortSpec.egressSubports:
                subportMsg = scatterPortMsg.egress_subports.add()
                subportMsg.name = subportSpec.name
                subportMsg.payload_type.CopyFrom(subportSpec.payloadType)

        for gatherPortSpec in self._graph.iterGatherPortSpecs():
            op_msg = operator_msgs.get(gatherPortSpec.operatorName)
            if op_msg is None:
                raise ValueError(
                    f'Gather port references unknown operator "{gatherPortSpec.operatorName}".'
                )
            gatherPortMsg = op_msg.gather_ports.add()
            gatherPortMsg.name = gatherPortSpec.portName
            for subportSpec in gatherPortSpec.ingressSubports:
                subportMsg = gatherPortMsg.ingress_subports.add()
                subportMsg.name = subportSpec.name
                subportMsg.payload_type.CopyFrom(subportSpec.payloadType)

        for bindingSpec in self._graph.iterScatterGatherBindingSpecs():
            bindingMsg = dag_msg.scatter_gather_bindings.add()
            bindingMsg.scatter_port.operator = bindingSpec.scatterOperatorName
            bindingMsg.scatter_port.port = bindingSpec.scatterPortName
            bindingMsg.gather_port.operator = bindingSpec.gatherOperatorName
            bindingMsg.gather_port.port = bindingSpec.gatherPortName
        for linkGroupSpec in self._graph.iterLinkGroupSpecs():
            linkGroupMsg = dag_msg.link_groups.add()
            linkGroupMsg.name = linkGroupSpec.name
            linkGroupMsg.anchor_port.operator = linkGroupSpec.anchorOperatorName
            linkGroupMsg.anchor_port.port = linkGroupSpec.anchorPortName
            if linkGroupSpec.groupType == "SCATTERER":
                linkGroupMsg.group_type = dag_pb2.LinkGroup.SCATTERER
            elif linkGroupSpec.groupType == "GATHERER":
                linkGroupMsg.group_type = dag_pb2.LinkGroup.GATHERER
            else:
                raise ValueError(
                    f'Link group "{linkGroupSpec.name}" has unsupported type "{linkGroupSpec.groupType}".'
                )
            if linkGroupSpec.rootLinkName:
                linkGroupMsg.root_link = linkGroupSpec.rootLinkName
            for sublinkSpec in linkGroupSpec.sublinks:
                sublinkMsg = linkGroupMsg.sublinks.add()
                sublinkMsg.subport = sublinkSpec.subportName
                sublinkMsg.link_name = sublinkSpec.linkName
        for groupBinding in self._graph.iterScatterGatherGroupBindingSpecs():
            groupBindingMsg = dag_msg.scatter_gather_group_bindings.add()
            groupBindingMsg.scatterer_group = groupBinding.scattererGroupName
            groupBindingMsg.gatherer_group = groupBinding.gathererGroupName

        # Links (and derive ports)
        ports_seen: Dict[str, set[tuple[str, int]]] = {}

        def _attachPort(op_name: str, port_name: str, direction: dag_pb2.Port.Direction, payload_type):
            op_msg = operator_msgs.get(op_name)
            if op_msg is None:
                raise ValueError(f'Port references unknown operator "{op_name}".')
            seen = ports_seen.setdefault(op_name, set())
            key = (port_name, direction)
            if key in seen:
                return
            port_msg = op_msg.ports.add()
            port_msg.name = port_name
            port_msg.direction = direction
            port_msg.payload_type.CopyFrom(payload_type)
            seen.add(key)

        def _setEndpointRef(
            *,
            endpointMsg: dag_pb2.EndpointRef,
            operatorName: str,
            endpointPortName: str,
        ) -> None:
            parsedSubport = _InternalFlowGraph.parseSubportEndpointName(
                endpointPortName=endpointPortName,
            )
            if parsedSubport is None:
                endpointMsg.port.operator = operatorName
                endpointMsg.port.port = endpointPortName
                return
            endpointMsg.subport.operator = operatorName
            endpointMsg.subport.port = parsedSubport[0]
            endpointMsg.subport.subport = parsedSubport[1]

        for link_name, plan in sorted(self._graph.iterLinks()):
            producers = [a for a in plan._attachments if a.direction == "ingress"]
            consumers = [a for a in plan._attachments if a.direction == "egress"]
            linkType = plan.getLinkType()
            link_msg = dag_msg.links.add()
            link_msg.name = link_name
            link_msg.link_type = self._linkTypeToProtoEnum(linkType=linkType)
            if plan.getParentLinkName():
                link_msg.parent_link = plan.getParentLinkName()
            if plan.getLinkGroupName():
                link_msg.link_group = plan.getLinkGroupName()
            if plan.getGroupSubportName():
                link_msg.group_subport = plan.getGroupSubportName()

            if linkType in (_LINK_TYPE_REGULAR, _LINK_TYPE_GATHERER_SUBLINK):
                if len(producers) < 1 or len(consumers) != 1:
                    raise ValueError(
                        f'Link "{link_name}" with link_type {linkType} must have at least one producer and exactly one consumer.'
                    )
                cons = consumers[0]
                cons_payload_type = self._ensurePayloadTypeValid(link_name, cons.payload_type)
                cons_name = self._resolveOperatorName(link_name=link_name, attachment=cons)
                if not self._graph.isGatherSubportEndpoint(
                    operatorName=cons_name,
                    endpointPortName=cons.port,
                ):
                    _attachPort(cons_name, cons.port, dag_pb2.Port.INGRESS, cons_payload_type)

                # Every producer of the link is written (dataflow model §2).
                for prod in producers:
                    prod_payload_type = self._ensurePayloadTypeValid(link_name, prod.payload_type)
                    prod_name = self._resolveOperatorName(link_name=link_name, attachment=prod)
                    if not self._graph.isScatterSubportEndpoint(
                        operatorName=prod_name,
                        endpointPortName=prod.port,
                    ):
                        _attachPort(prod_name, prod.port, dag_pb2.Port.EGRESS, prod_payload_type)
                    _setEndpointRef(
                        endpointMsg=link_msg.egress_endpoints.add(),
                        operatorName=prod_name,
                        endpointPortName=prod.port,
                    )

                link_msg.ingress_operator = cons_name
                link_msg.ingress_port = cons.port
                _setEndpointRef(
                    endpointMsg=link_msg.ingress_endpoint,
                    operatorName=cons_name,
                    endpointPortName=cons.port,
                )
                link_msg.payload_type.CopyFrom(cons_payload_type)
                continue

            if linkType == _LINK_TYPE_CALL:
                # A call edge (dataflow model §7.1): CALL ports to one SERVICE
                # port. Its ports are written below, from the declarations.
                if len(producers) < 1 or len(consumers) != 1:
                    raise ValueError(
                        f'Link "{link_name}" with link_type CALL must have at least one producer and exactly one consumer.'
                    )
                cons = consumers[0]
                cons_payload_type = self._ensurePayloadTypeValid(link_name, cons.payload_type)
                cons_name = self._resolveOperatorName(link_name=link_name, attachment=cons)
                for prod in producers:
                    _setEndpointRef(
                        endpointMsg=link_msg.egress_endpoints.add(),
                        operatorName=self._resolveOperatorName(link_name=link_name, attachment=prod),
                        endpointPortName=prod.port,
                    )
                link_msg.ingress_operator = cons_name
                link_msg.ingress_port = cons.port
                _setEndpointRef(
                    endpointMsg=link_msg.ingress_endpoint,
                    operatorName=cons_name,
                    endpointPortName=cons.port,
                )
                link_msg.payload_type.CopyFrom(cons_payload_type)
                continue

            if linkType in _INJECTOR_LINK_TYPES:
                if len(producers) != 0 or len(consumers) != 1:
                    raise ValueError(
                        f'Link "{link_name}" with link_type {linkType} must have no producer and exactly one consumer.'
                    )
                cons = consumers[0]
                cons_payload_type = self._ensurePayloadTypeValid(link_name, cons.payload_type)
                cons_name = self._resolveOperatorName(link_name=link_name, attachment=cons)
                _attachPort(cons_name, cons.port, dag_pb2.Port.INGRESS, cons_payload_type)

                link_msg.ingress_operator = cons_name
                link_msg.ingress_port = cons.port
                _setEndpointRef(
                    endpointMsg=link_msg.ingress_endpoint,
                    operatorName=cons_name,
                    endpointPortName=cons.port,
                )
                link_msg.payload_type.CopyFrom(cons_payload_type)
                dag_msg.dag_ingress.operator = cons_name
                dag_msg.dag_ingress.port = cons.port
                continue

            if linkType == _LINK_TYPE_SYNC_RETRIEVER:
                if len(producers) != 1 or len(consumers) != 0:
                    raise ValueError(
                        f'Link "{link_name}" with link_type SYNC_RETRIEVER must have exactly one producer and no consumer.'
                    )
                prod = producers[0]
                prod_payload_type = self._ensurePayloadTypeValid(link_name, prod.payload_type)
                prod_name = self._resolveOperatorName(link_name=link_name, attachment=prod)
                _attachPort(prod_name, prod.port, dag_pb2.Port.EGRESS, prod_payload_type)

                _setEndpointRef(
                    endpointMsg=link_msg.egress_endpoints.add(),
                    operatorName=prod_name,
                    endpointPortName=prod.port,
                )
                link_msg.payload_type.CopyFrom(prod_payload_type)
                dag_msg.dag_egress.operator = prod_name
                dag_msg.dag_egress.port = prod.port
                continue

            raise ValueError(f'Link "{link_name}" has unsupported link_type "{linkType}".')

        # Every declared CALL and SERVICE port (dataflow model §7.1), with its
        # request and response types. Validation above made sure each CALL port
        # and each SERVICE port has its call edge.
        for direction, specs in (
            (dag_pb2.Port.CALL, self._graph.iterCallPortSpecs()),
            (dag_pb2.Port.SERVICE, self._graph.iterServicePortSpecs()),
        ):
            for spec in specs:
                op_msg = operator_msgs.get(spec.operatorName)
                if op_msg is None:
                    raise ValueError(f'Port references unknown operator "{spec.operatorName}".')
                port_msg = op_msg.ports.add()
                port_msg.name = spec.portName
                port_msg.direction = direction
                port_msg.payload_type.CopyFrom(spec.requestPayloadType)
                port_msg.response_payload_type.CopyFrom(spec.responsePayloadType)

        return dag_msg

    def validate(self, *, allowLoop: bool = False) -> bool:
        """Validate the graph and return whether loops are present.

        Args:
            allowLoop: When false, cyclic graphs are rejected.
        """
        return self._graph.validate(allowLoop=allowLoop)

    # -------- graph property accessors --------

    def setAllowLoops(self, value: bool) -> None:
        """Set whether this graph allows cycles."""
        self._graph.setAllowLoops(value)

    def getAllowLoops(self) -> bool:
        """Return whether this graph allows cycles."""
        return self._graph.getAllowLoops()

    def getName(self) -> Optional[str]:
        """Return the DAG name, if set."""
        return self._name

    def setName(self, name: Optional[str]) -> None:
        """Set the DAG name."""
        if name is None:
            self._name = None
            return
        normalizedName = str(name).strip()
        if not normalizedName:
            raise ValueError("name must be a non-empty string when provided")
        self._name = normalizedName

    def setWorkloadIdentity(self, value: Optional[str]) -> None:
        """Set the graph-wide workload identity annotation.

        `value` is a canonical service principal
        `service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev`
        (identity design §3). `None` or empty clears the annotation, which
        leaves every unannotated operator on the cluster's default workload
        identity.

        Validated here rather than only at submission so a user who mistypes a
        principal learns about it while building the graph.

        Raises:
            InvalidWorkloadIdentityAnnotation: If `value` does not parse.
        """
        if not value:
            self._workloadIdentity = None
            return
        parseIdentityAnnotation(value, subject=GRAPH_ANNOTATION_SUBJECT)
        self._workloadIdentity = value

    def getWorkloadIdentity(self) -> Optional[str]:
        """Return the graph-wide workload identity annotation, if any."""
        return self._workloadIdentity

    def setOperatorWorkloadIdentity(self, *, name: str, value: Optional[str]) -> None:
        """Set one operator's workload identity annotation.

        An operator annotation overrides the graph annotation for that operator
        and nothing else (identity design §8 step 1). `None` or empty clears it.

        Raises:
            InvalidWorkloadIdentityAnnotation: If `value` does not parse.
        """
        if not value:
            self._operatorWorkloadIdentities.pop(name, None)
            return
        parseIdentityAnnotation(value, subject=operatorAnnotationSubject(name))
        self._operatorWorkloadIdentities[name] = value

    def getOperatorWorkloadIdentity(self, name: str) -> Optional[str]:
        """Return `name`'s workload identity annotation, if any."""
        return self._operatorWorkloadIdentities.get(name)

    def getGraphType(self) -> str:
        """Return 'SYNC', 'ASYNC', or 'UNKNOWN' derived from the injector link type."""
        return self._graph.getGraphType()

    def getDagIngress(self) -> Optional[tuple[str, str]]:
        """Return (operator, port) for the DAG ingress, derived from the injector link."""
        return self._graph.getDagIngress()

    def getDagEgress(self) -> Optional[tuple[str, str]]:
        """Return (operator, port) for the DAG egress, derived from the SYNC_RETRIEVER link."""
        return self._graph.getDagEgress()

    def iterOperatorSpecs(self):
        """Yield OperatorSpec for each operator in the graph."""
        return self._graph.iterOperatorSpecs()

    def iterLinkSpecs(self):
        """Yield LinkSpec for each link in the graph."""
        return self._graph.iterLinkSpecs()

    def buildBfsLevels(self) -> list[list[str]]:
        """Return BFS-ordered operator name levels from the dag_ingress entrypoint.

        Raises ValueError if no injector link is set or unreachable operators exist.
        """
        return self._graph.buildBfsLevels()

    def _loadDag(self, *, dag: dag_pb2.Dag, name_override: Optional[str]) -> None:
        """Hydrate the in-memory graph from a Dag proto."""
        if name_override and dag.name and dag.name != name_override:
            raise ValueError(f'DAG name "{dag.name}" does not match override "{name_override}".')

        if dag.graph_type == dag_pb2.GraphType.GRAPH_TYPE_UNSPECIFIED:
            raise ValueError("Dag.graph_type must be set to SYNC or ASYNC.")

        # Before anything is hydrated: a graph carrying an annotation that is
        # not a service principal can never be admitted, and `SubmitJob` turns
        # this `ValueError` into `INVALID_ARGUMENT` before it writes job state.
        validateDagWorkloadIdentities(dag=dag)
        self._workloadIdentity = dag.default_workload_identity or None
        self._operatorWorkloadIdentities = {
            op_msg.name: op_msg.workload_identity
            for op_msg in dag.operators
            if op_msg.workload_identity
        }

        self._name = name_override if name_override is not None else (dag.name or None)
        self._graphType = dag.graph_type
        self._graph.setAllowLoops(dag.allow_loops)

        # Operators first (collect port definitions for validation)
        operator_ports: Dict[str, Dict[tuple[str, int], opnet_types_pb2.OpNetPayloadType]] = {}
        call_ports: Dict[
            str,
            Dict[tuple[str, int], tuple[opnet_types_pb2.OpNetPayloadType, opnet_types_pb2.OpNetPayloadType]],
        ] = {}
        scatter_ports: Dict[str, Dict[str, Dict[str, opnet_types_pb2.OpNetPayloadType]]] = {}
        gather_ports: Dict[str, Dict[str, Dict[str, opnet_types_pb2.OpNetPayloadType]]] = {}
        for op_msg in dag.operators:
            if not op_msg.name:
                raise ValueError("DAG operator entry is missing a name")
            if not op_msg.image_url:
                raise ValueError(f'Operator "{op_msg.name}" is missing required image_url')

            info_map = {"url": op_msg.image_url}
            min_instances, max_instances = self._policyFromProto(op_msg=op_msg)
            info_map["instancePolicyMin"] = min_instances
            info_map["instancePolicyMax"] = max_instances
            info_map["kv_stores"] = tuple(op_msg.kv_stores)

            is_entrypoint = op_msg.name == dag.dag_ingress.operator and bool(dag.dag_ingress.operator)
            init_args = dict(op_msg.init_args) if op_msg.init_args else None
            self._graph.createOperator(name=op_msg.name, info=info_map, is_entrypoint=is_entrypoint, init_args=init_args)

            ports_for_op: Dict[tuple[str, int], opnet_types_pb2.OpNetPayloadType] = {}
            call_ports_for_op: Dict[tuple[str, int], tuple[opnet_types_pb2.OpNetPayloadType, opnet_types_pb2.OpNetPayloadType]] = {}
            for port in op_msg.ports:
                if not port.name:
                    raise ValueError(f'Operator "{op_msg.name}" port is missing a name')
                if port.direction == dag_pb2.Port.Direction.DIRECTION_UNSPECIFIED:
                    raise ValueError(f'Operator "{op_msg.name}" port "{port.name}" has unspecified direction')
                canonical_port_payload = self._ensurePayloadTypeValid(f"{op_msg.name}.{port.name}", port.payload_type)
                key = (port.name, port.direction)
                if key in ports_for_op or key in call_ports_for_op:
                    raise ValueError(
                        f'Operator "{op_msg.name}" has duplicate port "{port.name}" with direction {port.direction}'
                    )
                if port.direction in _CALL_PORT_DIRECTIONS:
                    # Dataflow model §7.1: payload_type is the request; the
                    # response is required on a CALL or SERVICE port.
                    if not port.HasField("response_payload_type"):
                        raise ValueError(
                            f'Operator "{op_msg.name}" port "{port.name}" is a call port and must set response_payload_type'
                        )
                    call_ports_for_op[key] = (
                        canonical_port_payload,
                        self._ensurePayloadTypeValid(
                            f"{op_msg.name}.{port.name} response", port.response_payload_type
                        ),
                    )
                    continue
                if port.HasField("response_payload_type"):
                    raise ValueError(
                        f'Operator "{op_msg.name}" port "{port.name}" sets response_payload_type, '
                        "which only a CALL or SERVICE port carries"
                    )
                ports_for_op[key] = canonical_port_payload
            for call_port_name, _ in call_ports_for_op:
                if sum(1 for name, _ in call_ports_for_op if name == call_port_name) > 1 or any(
                    name == call_port_name for name, _ in ports_for_op
                ):
                    raise ValueError(
                        f'Operator "{op_msg.name}" port "{call_port_name}" is declared as a call port and as another '
                        "port; a port is either a call port or a topology-declared port, never both"
                    )
            operator_ports[op_msg.name] = ports_for_op
            call_ports[op_msg.name] = call_ports_for_op

            scatter_ports_for_op: Dict[str, Dict[str, opnet_types_pb2.OpNetPayloadType]] = {}
            for scatter_port in op_msg.scatter_ports:
                if not scatter_port.name:
                    raise ValueError(
                        f'Operator "{op_msg.name}" scatter_port is missing a name'
                    )
                if scatter_port.name in scatter_ports_for_op:
                    raise ValueError(
                        f'Operator "{op_msg.name}" has duplicate scatter_port "{scatter_port.name}"'
                    )
                scatter_subports: Dict[str, opnet_types_pb2.OpNetPayloadType] = {}
                for subport in scatter_port.egress_subports:
                    if not subport.name:
                        raise ValueError(
                            f'Operator "{op_msg.name}" scatter_port "{scatter_port.name}" has an unnamed subport'
                        )
                    if subport.name in scatter_subports:
                        raise ValueError(
                            f'Operator "{op_msg.name}" scatter_port "{scatter_port.name}" has duplicate subport "{subport.name}"'
                        )
                    scatter_subports[subport.name] = self._ensurePayloadTypeValid(
                        f"{op_msg.name}.{scatter_port.name}/{subport.name}",
                        subport.payload_type,
                    )
                scatter_ports_for_op[scatter_port.name] = scatter_subports
            scatter_ports[op_msg.name] = scatter_ports_for_op

            gather_ports_for_op: Dict[str, Dict[str, opnet_types_pb2.OpNetPayloadType]] = {}
            for gather_port in op_msg.gather_ports:
                if not gather_port.name:
                    raise ValueError(
                        f'Operator "{op_msg.name}" gather_port is missing a name'
                    )
                if gather_port.name in gather_ports_for_op:
                    raise ValueError(
                        f'Operator "{op_msg.name}" has duplicate gather_port "{gather_port.name}"'
                    )
                gather_subports: Dict[str, opnet_types_pb2.OpNetPayloadType] = {}
                for subport in gather_port.ingress_subports:
                    if not subport.name:
                        raise ValueError(
                            f'Operator "{op_msg.name}" gather_port "{gather_port.name}" has an unnamed subport'
                        )
                    if subport.name in gather_subports:
                        raise ValueError(
                            f'Operator "{op_msg.name}" gather_port "{gather_port.name}" has duplicate subport "{subport.name}"'
                        )
                    gather_subports[subport.name] = self._ensurePayloadTypeValid(
                        f"{op_msg.name}.{gather_port.name}/{subport.name}",
                        subport.payload_type,
                    )
                gather_ports_for_op[gather_port.name] = gather_subports
            gather_ports[op_msg.name] = gather_ports_for_op

        for operator_name, scatter_ports_for_operator in scatter_ports.items():
            for scatter_port_name, subports in scatter_ports_for_operator.items():
                self._graph.defineScatterPort(
                    operatorName=operator_name,
                    portName=scatter_port_name,
                    egressSubports=subports,
                )
        for operator_name, gather_ports_for_operator in gather_ports.items():
            for gather_port_name, subports in gather_ports_for_operator.items():
                self._graph.defineGatherPort(
                    operatorName=operator_name,
                    portName=gather_port_name,
                    ingressSubports=subports,
                )
        for operator_name, call_ports_for_operator in call_ports.items():
            for (port_name, direction), (request, response) in call_ports_for_operator.items():
                defineCallOrServicePort = (
                    self._graph.defineCallPort if direction == dag_pb2.Port.CALL else self._graph.defineServicePort
                )
                defineCallOrServicePort(
                    operatorName=operator_name,
                    portName=port_name,
                    requestPayloadType=request,
                    responsePayloadType=response,
                )
        for binding in dag.scatter_gather_bindings:
            if not binding.scatter_port.operator or not binding.scatter_port.port:
                raise ValueError("Dag.scatter_gather_bindings.scatter_port must set operator and port.")
            if not binding.gather_port.operator or not binding.gather_port.port:
                raise ValueError("Dag.scatter_gather_bindings.gather_port must set operator and port.")
            self._graph.defineScatterGatherBinding(
                scatterOperatorName=binding.scatter_port.operator,
                scatterPortName=binding.scatter_port.port,
                gatherOperatorName=binding.gather_port.operator,
                gatherPortName=binding.gather_port.port,
            )
        scattererGroupByAnchor: Dict[tuple[str, str], str] = {}
        gathererGroupByAnchor: Dict[tuple[str, str], str] = {}
        gathererRootByGroupName: Dict[str, str] = {}
        for linkGroup in dag.link_groups:
            if not linkGroup.name:
                raise ValueError("Dag.link_groups.name must be non-empty.")
            if not linkGroup.anchor_port.operator or not linkGroup.anchor_port.port:
                raise ValueError(
                    f'Dag.link_groups "{linkGroup.name}" must set anchor_port.operator and anchor_port.port.'
                )
            if linkGroup.group_type == dag_pb2.LinkGroup.SCATTERER:
                groupType = "SCATTERER"
                rootLinkName = None
                scattererGroupByAnchor[
                    (linkGroup.anchor_port.operator, linkGroup.anchor_port.port)
                ] = linkGroup.name
            elif linkGroup.group_type == dag_pb2.LinkGroup.GATHERER:
                groupType = "GATHERER"
                if not linkGroup.root_link:
                    raise ValueError(
                        f'Dag.link_groups "{linkGroup.name}" with group_type GATHERER must set root_link.'
                    )
                rootLinkName = linkGroup.root_link
                gathererGroupByAnchor[
                    (linkGroup.anchor_port.operator, linkGroup.anchor_port.port)
                ] = linkGroup.name
                gathererRootByGroupName[linkGroup.name] = linkGroup.root_link
            else:
                raise ValueError(
                    f'Dag.link_groups "{linkGroup.name}" has unsupported group_type {linkGroup.group_type}.'
                )
            self._graph.defineLinkGroup(
                groupName=linkGroup.name,
                groupType=groupType,
                anchorOperatorName=linkGroup.anchor_port.operator,
                anchorPortName=linkGroup.anchor_port.port,
                rootLinkName=rootLinkName,
            )
        pendingGroupBindings: list[tuple[str, str]] = []
        for groupBinding in dag.scatter_gather_group_bindings:
            if not groupBinding.scatterer_group or not groupBinding.gatherer_group:
                raise ValueError(
                    "Dag.scatter_gather_group_bindings entries must set scatterer_group and gatherer_group."
                )
            pendingGroupBindings.append(
                (groupBinding.scatterer_group, groupBinding.gatherer_group)
            )
        for binding in dag.scatter_gather_bindings:
            scatterAnchor = (binding.scatter_port.operator, binding.scatter_port.port)
            gatherAnchor = (binding.gather_port.operator, binding.gather_port.port)
            scattererGroupName = scattererGroupByAnchor.get(
                scatterAnchor,
                f"scatterer::{binding.scatter_port.operator}.{binding.scatter_port.port}",
            )
            gathererGroupName = gathererGroupByAnchor.get(
                gatherAnchor,
                f"gatherer::{binding.gather_port.operator}.{binding.gather_port.port}",
            )
            gathererRootLinkName = gathererRootByGroupName.get(
                gathererGroupName,
                f"gatherer-link::{binding.gather_port.operator}.{binding.gather_port.port}",
            )
            self._graph.defineScatterGatherLinkGroups(
                scatterOperatorName=binding.scatter_port.operator,
                scatterPortName=binding.scatter_port.port,
                gatherOperatorName=binding.gather_port.operator,
                gatherPortName=binding.gather_port.port,
                scattererGroupName=scattererGroupName,
                gathererGroupName=gathererGroupName,
                gathererRootLinkName=gathererRootLinkName,
            )
        for scattererGroupName, gathererGroupName in pendingGroupBindings:
            self._graph.defineScatterGatherGroupBinding(
                scattererGroupName=scattererGroupName,
                gathererGroupName=gathererGroupName,
            )

        # Links
        for link_msg in dag.links:
            if not link_msg.name:
                raise ValueError("DAG link entry is missing a name")
            linkType = self._normalizeLinkTypeFromProto(linkType=link_msg.link_type)
            canonical_link_payload = self._ensurePayloadTypeValid(link_msg.name, link_msg.payload_type)

            plan = self._graph.getLink(name=link_msg.name)
            plan.setLinkType(linkType=linkType)
            plan.setParentLinkName(parentLinkName=(link_msg.parent_link or None))
            plan.setLinkGroupName(linkGroupName=(link_msg.link_group or None))
            plan.setGroupSubportName(groupSubportName=(link_msg.group_subport or None))
            # An injector's producer count is checked by count below, before any
            # entry is parsed (an empty entry is still a producer).
            egressProducers = [] if linkType in _INJECTOR_LINK_TYPES else _egressOperatorsAndPorts(link_msg)

            if linkType in (_LINK_TYPE_REGULAR, _LINK_TYPE_GATHERER_SUBLINK):
                # Several producers are allowed here; validation decides
                # where exactly one is required (dataflow model §2).
                if not egressProducers or not link_msg.ingress_operator:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type {linkType} must have both ingress and egress operators set.'
                    )
                if not link_msg.ingress_port:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type {linkType} must have both ingress and egress ports set.'
                    )
                consumer = self._requireLinkOperator(linkName=link_msg.name, operatorName=link_msg.ingress_operator)
                cons_port_type = self._payloadForLinkEndpoint(
                    linkName=link_msg.name,
                    operatorName=link_msg.ingress_operator,
                    portName=link_msg.ingress_port,
                    directionKind="ingress",
                    regularPortsForOperator=operator_ports.get(link_msg.ingress_operator, {}),
                )
                if cons_port_type != canonical_link_payload:
                    raise ValueError(
                        f'Link "{link_msg.name}" payload_type does not match operator '
                        f'"{link_msg.ingress_operator}" port "{link_msg.ingress_port}".'
                    )
                for egressOperator, egressPort in egressProducers:
                    producer = self._requireLinkOperator(linkName=link_msg.name, operatorName=egressOperator)
                    prod_port_type = self._payloadForLinkEndpoint(
                        linkName=link_msg.name,
                        operatorName=egressOperator,
                        portName=egressPort,
                        directionKind="egress",
                        regularPortsForOperator=operator_ports.get(egressOperator, {}),
                    )
                    if prod_port_type != canonical_link_payload:
                        raise ValueError(
                            f'Link "{link_msg.name}" payload_type does not match operator '
                            f'"{egressOperator}" port "{egressPort}".'
                        )
                    plan.addProducer(producer, port=egressPort, payload_type=canonical_link_payload)
                plan.addConsumer(consumer, port=link_msg.ingress_port, payload_type=canonical_link_payload)
                continue

            if linkType == _LINK_TYPE_CALL:
                # A call edge (dataflow model §7.1): CALL ports to one SERVICE
                # port; validation checks every caller's request and response
                # against the SERVICE port.
                if not egressProducers or not link_msg.ingress_operator or not link_msg.ingress_port:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type CALL must name at least one CALL port producer '
                        "and a SERVICE port consumer."
                    )
                consumer = self._requireLinkOperator(linkName=link_msg.name, operatorName=link_msg.ingress_operator)
                serviceTypes = call_ports.get(link_msg.ingress_operator, {}).get(
                    (link_msg.ingress_port, dag_pb2.Port.SERVICE)
                )
                if serviceTypes is None:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type CALL must end at a SERVICE port; '
                        f'"{link_msg.ingress_operator}.{link_msg.ingress_port}" is not one.'
                    )
                if serviceTypes[0] != canonical_link_payload:
                    raise ValueError(
                        f'Link "{link_msg.name}" payload_type does not match the request of SERVICE port '
                        f'"{link_msg.ingress_operator}.{link_msg.ingress_port}".'
                    )
                for egressOperator, egressPort in egressProducers:
                    producer = self._requireLinkOperator(linkName=link_msg.name, operatorName=egressOperator)
                    callerTypes = call_ports.get(egressOperator, {}).get((egressPort, dag_pb2.Port.CALL))
                    if callerTypes is None:
                        raise ValueError(
                            f'Link "{link_msg.name}" with link_type CALL must start at CALL ports; '
                            f'"{egressOperator}.{egressPort}" is not one.'
                        )
                    plan.addProducer(producer, port=egressPort, payload_type=callerTypes[0])
                plan.addConsumer(consumer, port=link_msg.ingress_port, payload_type=canonical_link_payload)
                continue

            if linkType in _INJECTOR_LINK_TYPES:
                if link_msg.egress_endpoints:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type {linkType} must not have a producer.'
                    )
                if not link_msg.ingress_operator or not link_msg.ingress_port:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type {linkType} must set ingress operator and ingress port.'
                    )
                try:
                    consumer = self._graph.getOperator(name=link_msg.ingress_operator)
                except ValueError as e:
                    raise ValueError(
                        f'Link "{link_msg.name}" references unknown ingress operator "{link_msg.ingress_operator}".'
                    ) from e

                cons_ports = operator_ports.get(link_msg.ingress_operator, {})
                cons_port_type = self._portPayloadForDirections(
                    linkName=link_msg.name,
                    operatorName=link_msg.ingress_operator,
                    portName=link_msg.ingress_port,
                    directionKind="ingress",
                    portsForOperator=cons_ports,
                    allowedDirections=(dag_pb2.Port.INGRESS,),
                )
                if cons_port_type != canonical_link_payload:
                    raise ValueError(
                        f'Link "{link_msg.name}" payload_type does not match operator '
                        f'"{link_msg.ingress_operator}" port "{link_msg.ingress_port}".'
                    )
                plan.addConsumer(consumer, port=link_msg.ingress_port, payload_type=canonical_link_payload)
                continue

            if linkType == _LINK_TYPE_SYNC_RETRIEVER:
                if link_msg.ingress_operator or link_msg.ingress_port:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type SYNC_RETRIEVER must not set ingress operator or ingress port.'
                    )
                if len(egressProducers) != 1:
                    raise ValueError(
                        f'Link "{link_msg.name}" with link_type SYNC_RETRIEVER must have exactly one producer '
                        f"(found {len(egressProducers)})."
                    )
                egressOperator, egressPort = egressProducers[0]
                try:
                    producer = self._graph.getOperator(name=egressOperator)
                except ValueError as e:
                    raise ValueError(
                        f'Link "{link_msg.name}" references unknown egress operator "{egressOperator}".'
                    ) from e

                prod_ports = operator_ports.get(egressOperator, {})
                prod_port_type = self._portPayloadForDirections(
                    linkName=link_msg.name,
                    operatorName=egressOperator,
                    portName=egressPort,
                    directionKind="egress",
                    portsForOperator=prod_ports,
                    allowedDirections=(dag_pb2.Port.EGRESS,),
                )
                if prod_port_type != canonical_link_payload:
                    raise ValueError(
                        f'Link "{link_msg.name}" payload_type does not match operator '
                        f'"{egressOperator}" port "{egressPort}".'
                    )
                plan.addProducer(producer, port=egressPort, payload_type=canonical_link_payload)
                continue

            raise ValueError(f'Link "{link_msg.name}" has unsupported link_type "{linkType}".')

        # Validate graph_type consistency with derived type from link structure.
        derived_graph_type = self._graph.getGraphType()
        if derived_graph_type == "SYNC" and dag.graph_type != dag_pb2.GraphType.SYNC:
            raise ValueError(
                "Dag.graph_type must be SYNC when a SYNC_INJECTOR link is present."
            )
        if derived_graph_type == "ASYNC" and dag.graph_type != dag_pb2.GraphType.ASYNC:
            raise ValueError(
                "Dag.graph_type must be ASYNC when an ASYNC_INJECTOR link is present."
            )

        # Validate dag_ingress and dag_egress explicit proto fields.
        if not dag.dag_ingress.operator or not dag.dag_ingress.port:
            raise ValueError("Dag.dag_ingress.operator and Dag.dag_ingress.port are required.")
        op_names = set(self._graph._operators.keys())
        if dag.dag_ingress.operator not in op_names:
            raise ValueError(
                f'Dag.dag_ingress.operator "{dag.dag_ingress.operator}" is not a known operator.'
            )
        ingress_op_ports = {
            p.name for op in dag.operators if op.name == dag.dag_ingress.operator for p in op.ports
        }
        if dag.dag_ingress.port not in ingress_op_ports:
            raise ValueError(
                f'Dag.dag_ingress.port "{dag.dag_ingress.port}" is not a port on '
                f'operator "{dag.dag_ingress.operator}".'
            )
        if dag.graph_type == dag_pb2.GraphType.SYNC:
            if not dag.dag_egress.operator or not dag.dag_egress.port:
                raise ValueError(
                    "Dag.dag_egress.operator and Dag.dag_egress.port are required for SYNC dags."
                )
            if dag.dag_egress.operator not in op_names:
                raise ValueError(
                    f'Dag.dag_egress.operator "{dag.dag_egress.operator}" is not a known operator.'
                )
            egress_op_ports = {
                p.name for op in dag.operators if op.name == dag.dag_egress.operator for p in op.ports
            }
            if dag.dag_egress.port not in egress_op_ports:
                raise ValueError(
                    f'Dag.dag_egress.port "{dag.dag_egress.port}" is not a port on '
                    f'operator "{dag.dag_egress.operator}".'
                )
        elif dag.graph_type == dag_pb2.GraphType.ASYNC:
            if dag.dag_egress.operator or dag.dag_egress.port:
                raise ValueError("Dag.dag_egress must not be set for ASYNC dags.")

    @staticmethod
    def _ensurePayloadTypeValid(
        link_name: str,
        payload_type: opnet_types_pb2.OpNetPayloadType,
    ) -> opnet_types_pb2.OpNetPayloadType:
        """Return a validated canonicalized payload_type copy."""
        canonical_payload_type = opnet_types_pb2.OpNetPayloadType()
        canonical_payload_type.CopyFrom(payload_type)
        _InternalFlowGraph._canonicalizePayloadType(link_name=link_name, payload_type=canonical_payload_type)
        return canonical_payload_type

    @staticmethod
    def _linkTypeToProtoEnum(*, linkType: str) -> dag_pb2.Link.LinkType:
        normalized = (linkType or "").strip().upper()
        if normalized == _LINK_TYPE_REGULAR:
            return dag_pb2.Link.REGULAR
        if normalized == _LINK_TYPE_SYNC_INJECTOR:
            return dag_pb2.Link.SYNC_INJECTOR
        if normalized == _LINK_TYPE_ASYNC_INJECTOR:
            return dag_pb2.Link.ASYNC_INJECTOR
        if normalized == _LINK_TYPE_SYNC_RETRIEVER:
            return dag_pb2.Link.SYNC_RETRIEVER
        if normalized == _LINK_TYPE_GATHERER_SUBLINK:
            return dag_pb2.Link.GATHERER_SUBLINK
        if normalized == _LINK_TYPE_CALL:
            return dag_pb2.Link.CALL
        raise ValueError(f'Unsupported link_type "{linkType}".')

    @staticmethod
    def _normalizeLinkTypeFromProto(*, linkType: int) -> str:
        if linkType in (dag_pb2.Link.LINK_TYPE_UNSPECIFIED, dag_pb2.Link.REGULAR):
            return _LINK_TYPE_REGULAR
        if linkType == dag_pb2.Link.SYNC_INJECTOR:
            return _LINK_TYPE_SYNC_INJECTOR
        if linkType == dag_pb2.Link.ASYNC_INJECTOR:
            return _LINK_TYPE_ASYNC_INJECTOR
        if linkType == dag_pb2.Link.SYNC_RETRIEVER:
            return _LINK_TYPE_SYNC_RETRIEVER
        if linkType == dag_pb2.Link.GATHERER_SUBLINK:
            return _LINK_TYPE_GATHERER_SUBLINK
        if linkType == dag_pb2.Link.CALL:
            return _LINK_TYPE_CALL
        raise ValueError(f"Unsupported link_type enum value: {linkType}")

    def _requireLinkOperator(self, *, linkName: str, operatorName: str) -> OperatorDescriptor:
        try:
            return self._graph.getOperator(name=operatorName)
        except ValueError as e:
            raise ValueError(f'Link "{linkName}" references unknown operator "{operatorName}".') from e

    @staticmethod
    def _resolveOperatorName(*, link_name: str, attachment) -> str:
        op_name = getattr(attachment.operator, "name", None) or (
            attachment.operator.info.get("name") if isinstance(attachment.operator.info, dict) else None
        )
        if not op_name:
            raise ValueError(f'Link "{link_name}" attachment references unnamed operator.')
        return op_name

    def _policyFromProto(self, *, op_msg: dag_pb2.Operator) -> tuple[int, int]:
        policy = dag_pb2.OperatorInstancePolicy(
            num_min_instances=_DEFAULT_MIN_INSTANCES,
            num_max_instances=_DEFAULT_MAX_INSTANCES,
        )
        policy.MergeFrom(op_msg.instance_policy)
        num_min_instances = int(policy.num_min_instances)
        num_max_instances = int(policy.num_max_instances)
        self._validateOperatorInstancePolicy(
            operator_name=op_msg.name,
            num_min_instances=num_min_instances,
            num_max_instances=num_max_instances,
        )
        return num_min_instances, num_max_instances

    @staticmethod
    def _resolveOperatorInstancePolicy(info: dict[str, object]) -> tuple[int, int]:
        raw_min = info.get("instancePolicyMin", _DEFAULT_MIN_INSTANCES)
        raw_max = info.get("instancePolicyMax", _DEFAULT_MAX_INSTANCES)
        try:
            num_min_instances = int(raw_min)
            num_max_instances = int(raw_max)
        except (TypeError, ValueError) as exc:
            raise ValueError("Operator instance policy values must be integers.") from exc
        FlowGraph._validateOperatorInstancePolicy(
            operator_name=str(info.get("name", "")),
            num_min_instances=num_min_instances,
            num_max_instances=num_max_instances,
        )
        return num_min_instances, num_max_instances

    @staticmethod
    def _validateOperatorInstancePolicy(
        *,
        operator_name: str,
        num_min_instances: int,
        num_max_instances: int,
    ) -> None:
        if num_min_instances <= 0 or num_max_instances <= 0:
            raise ValueError(
                f'Operator "{operator_name}" instance policy must set positive '
                f"num_min_instances and num_max_instances."
            )
        if num_min_instances != num_max_instances:
            raise ValueError(
                f'Operator "{operator_name}" instance policy must satisfy '
                "num_min_instances == num_max_instances."
            )

    @staticmethod
    def _portPayloadForDirections(
        *,
        linkName: str,
        operatorName: str,
        portName: str,
        directionKind: str,
        portsForOperator: Dict[tuple[str, int], opnet_types_pb2.OpNetPayloadType],
        allowedDirections: tuple[int, ...],
    ) -> opnet_types_pb2.OpNetPayloadType:
        matches = [portsForOperator.get((portName, direction)) for direction in allowedDirections]
        present = [payload for payload in matches if payload is not None]
        if not present:
            raise ValueError(
                f'Link "{linkName}" {directionKind} port "{portName}" is missing on operator "{operatorName}".'
            )
        if len(present) > 1:
            raise ValueError(
                f'Link "{linkName}" {directionKind} port "{portName}" is ambiguously defined on operator "{operatorName}".'
            )
        return present[0]

    def _payloadForLinkEndpoint(
        self,
        *,
        linkName: str,
        operatorName: str,
        portName: str,
        directionKind: str,
        regularPortsForOperator: Dict[tuple[str, int], opnet_types_pb2.OpNetPayloadType],
    ) -> opnet_types_pb2.OpNetPayloadType:
        candidates: list[opnet_types_pb2.OpNetPayloadType] = []
        regularDirections = (
            (dag_pb2.Port.EGRESS,) if directionKind == "egress" else (dag_pb2.Port.INGRESS,)
        )
        regularPayload = self._tryPortPayloadForDirections(
            linkName=linkName,
            operatorName=operatorName,
            portName=portName,
            directionKind=directionKind,
            portsForOperator=regularPortsForOperator,
            allowedDirections=regularDirections,
        )
        if regularPayload is not None:
            candidates.append(regularPayload)

        scatterGatherPayload = self._scatterGatherEndpointPayload(
            operatorName=operatorName,
            endpointPortName=portName,
            directionKind=directionKind,
        )
        if scatterGatherPayload is not None:
            candidates.append(scatterGatherPayload)

        if not candidates:
            raise ValueError(
                f'Link "{linkName}" {directionKind} port "{portName}" is missing on operator "{operatorName}".'
            )
        if len(candidates) > 1:
            raise ValueError(
                f'Link "{linkName}" {directionKind} port "{portName}" is ambiguously defined on operator "{operatorName}".'
            )
        return candidates[0]

    def _scatterGatherEndpointPayload(
        self,
        *,
        operatorName: str,
        endpointPortName: str,
        directionKind: str,
    ) -> Optional[opnet_types_pb2.OpNetPayloadType]:
        parsed = _InternalFlowGraph.parseSubportEndpointName(endpointPortName=endpointPortName)
        if parsed is None:
            return None
        parentPortName, subportName = parsed
        try:
            if directionKind == "egress":
                return self._graph.getScatterSubportPayload(
                    operatorName=operatorName,
                    portName=parentPortName,
                    subportName=subportName,
                )
            return self._graph.getGatherSubportPayload(
                operatorName=operatorName,
                portName=parentPortName,
                subportName=subportName,
            )
        except ValueError:
            return None

    @staticmethod
    def _tryPortPayloadForDirections(
        *,
        linkName: str,
        operatorName: str,
        portName: str,
        directionKind: str,
        portsForOperator: Dict[tuple[str, int], opnet_types_pb2.OpNetPayloadType],
        allowedDirections: tuple[int, ...],
    ) -> Optional[opnet_types_pb2.OpNetPayloadType]:
        try:
            return FlowGraph._portPayloadForDirections(
                linkName=linkName,
                operatorName=operatorName,
                portName=portName,
                directionKind=directionKind,
                portsForOperator=portsForOperator,
                allowedDirections=allowedDirections,
            )
        except ValueError:
            return None
