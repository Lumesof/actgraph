from __future__ import annotations

from dataclasses import dataclass
import random

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeGcd
from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeLcm
from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeProduct
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumesof.actgraph import (
    Graph,
    OperatorImageDescriptor,
    OperatorPortDescriptor,
    graph_type,
    materialize,
)

_ENTRYPOINT_OPERATOR = "entrypoint"
_LCM_OPERATOR = "lcm-calculator"
_GCD_OPERATOR = "gcd-calculator"
_PRODUCT_OPERATOR = "product-calculator"

_SCATTERER_GROUP = "scatterer-group"
_GATHERER_GROUP = "gatherer-group"
_GATHERER_ROOT_LINK = "gatherer-root"

_SCATTER_PORT = "fanout"
_GATHER_PORT = "inputs"

_SUBPORT_LCM = "lcm"
_SUBPORT_GCD = "gcd"

_INPUT_TYPE = scatter_gather_smoketest_pb2.NumberPair.DESCRIPTOR.full_name
_LCM_TYPE = scatter_gather_smoketest_pb2.LcmResult.DESCRIPTOR.full_name
_GCD_TYPE = scatter_gather_smoketest_pb2.GcdResult.DESCRIPTOR.full_name
_PRODUCT_TYPE = scatter_gather_smoketest_pb2.ProductResult.DESCRIPTOR.full_name


@dataclass(frozen=True)
class SmokeCase:
    m: int
    n: int


def buildDeterministicCases(*, caseCount: int = 12) -> list[SmokeCase]:
    rng = random.Random(20260428)
    return [SmokeCase(m=rng.randint(1, 120), n=rng.randint(1, 120)) for _ in range(caseCount)]


def expectedProductForCase(*, case: SmokeCase) -> int:
    return computeProduct(
        left=computeLcm(m=case.m, n=case.n),
        right=computeGcd(m=case.m, n=case.n),
    )


def buildExpectedResultForCase(*, case: SmokeCase) -> scatter_gather_smoketest_pb2.ProductResult:
    lcmValue = computeLcm(m=case.m, n=case.n)
    gcdValue = computeGcd(m=case.m, n=case.n)
    return scatter_gather_smoketest_pb2.ProductResult(
        pair=scatter_gather_smoketest_pb2.NumberPair(m=case.m, n=case.n),
        lcm=lcmValue,
        gcd=gcdValue,
        product=computeProduct(left=lcmValue, right=gcdValue),
        identity_holds=(computeProduct(left=case.m, right=case.n) == computeProduct(left=lcmValue, right=gcdValue)),
    )


def serializeRequest(*, case: SmokeCase) -> bytes:
    return scatter_gather_smoketest_pb2.NumberPair(m=case.m, n=case.n).SerializeToString()


def deserializeRequest(*, payload: bytes) -> SmokeCase:
    request = scatter_gather_smoketest_pb2.NumberPair()
    request.ParseFromString(payload)
    return SmokeCase(m=request.m, n=request.n)


def serializeResponse(*, response: scatter_gather_smoketest_pb2.ProductResult) -> bytes:
    return response.SerializeToString()


def deserializeResponse(*, payload: bytes) -> scatter_gather_smoketest_pb2.ProductResult:
    response = scatter_gather_smoketest_pb2.ProductResult()
    response.ParseFromString(payload)
    return response


def verifyResponsePayload(*, case: SmokeCase, payload: bytes) -> tuple[bool, str]:
    response = deserializeResponse(payload=payload)
    expected = buildExpectedResultForCase(case=case)
    if response != expected:
        return False, (
            f"response mismatch for case=({case.m},{case.n}) "
            f"expected={expected} actual={response}"
        )
    return True, ""


@graph_type("sync")
class _ScatterGatherSmokeGraph(Graph):
    def __init__(
        self,
        *,
        entrypointImage: str,
        lcmImage: str,
        gcdImage: str,
        productImage: str,
    ) -> None:
        self._entrypointImage = entrypointImage
        self._lcmImage = lcmImage
        self._gcdImage = gcdImage
        self._productImage = productImage

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("scatter-gather-smoketest-sync")
        self.createOperatorFromImageDescriptor(
            name=_ENTRYPOINT_OPERATOR,
            descriptor=_buildEntrypointDescriptor(imageUrl=self._entrypointImage),
        )
        self.createOperatorFromImageDescriptor(
            name=_LCM_OPERATOR,
            descriptor=_buildLcmDescriptor(imageUrl=self._lcmImage),
        )
        self.createOperatorFromImageDescriptor(
            name=_GCD_OPERATOR,
            descriptor=_buildGcdDescriptor(imageUrl=self._gcdImage),
        )
        self.createOperatorFromImageDescriptor(
            name=_PRODUCT_OPERATOR,
            descriptor=_buildProductDescriptor(imageUrl=self._productImage),
        )

        self.defineScatterGather(
            scatterPort={"operator_name": _ENTRYPOINT_OPERATOR, "port_name": _SCATTER_PORT},
            gatherPort={"operator_name": _PRODUCT_OPERATOR, "port_name": _GATHER_PORT},
            scattererGroupName=_SCATTERER_GROUP,
            gathererGroupName=_GATHERER_GROUP,
            gathererRootLinkName=_GATHERER_ROOT_LINK,
        )

        self.setIngress(
            to={"operator_name": _ENTRYPOINT_OPERATOR, "port_name": "input"},
            linkName="inject-input",
        )
        self.connect(
            from_={"operator_name": _ENTRYPOINT_OPERATOR, "port_name": f"{_SCATTER_PORT}/{_SUBPORT_LCM}"},
            to={"operator_name": _LCM_OPERATOR, "port_name": "input"},
            linkName="scatter-to-lcm",
        )
        self.connect(
            from_={"operator_name": _ENTRYPOINT_OPERATOR, "port_name": f"{_SCATTER_PORT}/{_SUBPORT_GCD}"},
            to={"operator_name": _GCD_OPERATOR, "port_name": "input"},
            linkName="scatter-to-gcd",
        )
        self.connect(
            from_={"operator_name": _ENTRYPOINT_OPERATOR, "port_name": "root_anchor"},
            to={"operator_name": _PRODUCT_OPERATOR, "port_name": "root"},
            linkName=_GATHERER_ROOT_LINK,
        )
        self.connect(
            from_={"operator_name": _LCM_OPERATOR, "port_name": "output"},
            to={"operator_name": _PRODUCT_OPERATOR, "port_name": f"{_GATHER_PORT}/{_SUBPORT_LCM}"},
        )
        self.connect(
            from_={"operator_name": _GCD_OPERATOR, "port_name": "output"},
            to={"operator_name": _PRODUCT_OPERATOR, "port_name": f"{_GATHER_PORT}/{_SUBPORT_GCD}"},
        )
        self.setEgress(
            from_={"operator_name": _PRODUCT_OPERATOR, "port_name": "output"},
            linkName="retrieve-output",
        )
        return self.createDag()


def buildSyncDag(
    *,
    entrypointImage: str,
    lcmImage: str,
    gcdImage: str,
    productImage: str,
) -> dag_pb2.Dag:
    return _ScatterGatherSmokeGraph(
        entrypointImage=entrypointImage,
        lcmImage=lcmImage,
        gcdImage=gcdImage,
        productImage=productImage,
    ).materializeDag()


def _buildEntrypointDescriptor(*, imageUrl: str) -> OperatorImageDescriptor:
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=(
            _ingressPort(name="input", typeUrl=_INPUT_TYPE),
            _egressPort(name="root_anchor", typeUrl=_LCM_TYPE),
        ),
        scatterPorts=(
            {
                "name": _SCATTER_PORT,
                "egress": [
                    _scatterGatherSubportDescriptor(name=_SUBPORT_LCM, typeUrl=_INPUT_TYPE),
                    _scatterGatherSubportDescriptor(name=_SUBPORT_GCD, typeUrl=_INPUT_TYPE),
                ],
            },
        ),
    )


def _buildLcmDescriptor(*, imageUrl: str) -> OperatorImageDescriptor:
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=(
            _ingressPort(name="input", typeUrl=_INPUT_TYPE),
            _egressPort(name="output", typeUrl=_LCM_TYPE),
        ),
    )


def _buildGcdDescriptor(*, imageUrl: str) -> OperatorImageDescriptor:
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=(
            _ingressPort(name="input", typeUrl=_INPUT_TYPE),
            _egressPort(name="output", typeUrl=_GCD_TYPE),
        ),
    )


def _buildProductDescriptor(*, imageUrl: str) -> OperatorImageDescriptor:
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=(
            _ingressPort(name="root", typeUrl=_LCM_TYPE),
            _egressPort(name="output", typeUrl=_PRODUCT_TYPE),
        ),
        gatherPorts=(
            {
                "name": _GATHER_PORT,
                "ingress": [
                    _scatterGatherSubportDescriptor(name=_SUBPORT_LCM, typeUrl=_LCM_TYPE),
                    _scatterGatherSubportDescriptor(name=_SUBPORT_GCD, typeUrl=_GCD_TYPE),
                ],
            },
        ),
    )


def _ingressPort(*, name: str, typeUrl: str) -> OperatorPortDescriptor:
    return OperatorPortDescriptor(
        name=name,
        direction="ingress",
        serializationFormat="PROTO",
        typeUrl=typeUrl,
    )


def _egressPort(*, name: str, typeUrl: str) -> OperatorPortDescriptor:
    return OperatorPortDescriptor(
        name=name,
        direction="egress",
        serializationFormat="PROTO",
        typeUrl=typeUrl,
    )


def _scatterGatherSubportDescriptor(*, name: str, typeUrl: str) -> dict[str, str]:
    return {
        "name": name,
        "serialization_format": "PROTO",
        "type_url": typeUrl,
    }
