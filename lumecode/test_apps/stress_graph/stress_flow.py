"""The 25-operator, 4-replica stress graph, and the check of its answers.

One synchronous job of 25 operators, each at exactly four instances (100
instances), built only from the even-odd smoke operators the smoke kit already
publishes: the sync sorter (`input` -> `even_out` / `odd_out`, by parity) and
the sync verifier (`even_in` / `odd_in` -> `output`, a `VerdictMessage` that
echoes the number with `pass` when it arrived on the port of its parity).

    request -> sorter-entry -> sorter-root --even--> sorter-even-01 -> ... -> sorter-even-11 --+
                                           \\--odd--> sorter-odd-01  -> ... -> sorter-odd-11  --+--> verifier -> reply

Each track sorter's two outputs go to the next level: its `even_out` to the
next even-track sorter and its `odd_out` to the next odd-track sorter, so every
level's two links have two producers each (dataflow model §2). A number stays
on the track of its parity: an even number crosses sorter-entry, sorter-root,
the eleven even-track sorters and the verifier (14 operators), an odd number
the odd track. The cross links carry nothing unless a sorter misroutes, and a
misroute reaches the verifier on the wrong port and comes back `fail`.

Every request is a `NumberMessage` and every answer a `VerdictMessage` with the
request's own number and `pass` (the sorters' threshold is 0, so none drops a
non-negative number): `checkReplies` checks `lumectl requests submit-sync`
output against its payloads file.
"""

from __future__ import annotations

import base64
import binascii
import json

from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2

DAG_NAME = "stress-25x4-sync"
# Instances per operator: `num_min_instances` and `num_max_instances` alike.
INSTANCES_PER_OPERATOR = 4
# Sorters per parity track.
TRACK_DEPTH = 11

ENTRY_SORTER = "sorter-entry"
ROOT_SORTER = "sorter-root"
VERIFIER = "verifier"
REQUEST_LINK = "request"
REPLY_LINK = "reply"

NUMBER_TYPE_URL = f"type.googleapis.com/{even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name}"
VERDICT_TYPE_URL = f"type.googleapis.com/{even_odd_operator_pb2.VerdictMessage.DESCRIPTOR.full_name}"

_SORTER_INPUT = "input"
_SORTER_EVEN = "even_out"
_SORTER_ODD = "odd_out"
_VERIFIER_EVEN = "even_in"
_VERIFIER_ODD = "odd_in"
_VERIFIER_OUTPUT = "output"
_PARITIES = ("even", "odd")
_SORTER_OUTPUT_BY_PARITY = {"even": _SORTER_EVEN, "odd": _SORTER_ODD}
_VERIFIER_INPUT_BY_PARITY = {"even": _VERIFIER_EVEN, "odd": _VERIFIER_ODD}
#: How many failures `checkReplies` callers print in full.
SHOWN_FAILURES = 20


def trackSorter(parity: str, level: int) -> str:
    """The track sorter at `level` (1 to TRACK_DEPTH) of the `parity` track."""
    return f"sorter-{parity}-{level:02d}"


def sorterNames() -> list[str]:
    return [
        ENTRY_SORTER,
        ROOT_SORTER,
        *(trackSorter(parity, level) for parity in _PARITIES for level in range(1, TRACK_DEPTH + 1)),
    ]


def _payload(typeUrl: str) -> opnet_types_pb2.OpNetPayloadType:
    return opnet_types_pb2.OpNetPayloadType(
        serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
        type_url=typeUrl,
    )


def buildStressDag(*, sorterImage: str, verifierImage: str) -> dag_pb2.Dag:
    """The graph above, on the sorter and verifier images given (pinned by digest)."""
    dag = dag_pb2.Dag()
    dag.name = DAG_NAME
    dag.graph_type = dag_pb2.GraphType.SYNC

    def addOperator(name: str, image: str, ports: list[tuple[str, int, str]]) -> dag_pb2.Operator:
        node = dag.operators.add()
        node.name = name
        node.image_url = image
        node.instance_policy.num_min_instances = INSTANCES_PER_OPERATOR
        node.instance_policy.num_max_instances = INSTANCES_PER_OPERATOR
        for portName, direction, typeUrl in ports:
            port = node.ports.add()
            port.name = portName
            port.direction = direction
            port.payload_type.CopyFrom(_payload(typeUrl))
        return node

    def addLink(
        name: str,
        linkType: int,
        typeUrl: str,
        *,
        producers: list[tuple[str, str]] = (),
        consumer: tuple[str, str] | None = None,
    ) -> None:
        link = dag.links.add()
        link.name = name
        link.link_type = linkType
        link.payload_type.CopyFrom(_payload(typeUrl))
        for operatorName, portName in producers:
            link.egress_endpoints.add(port={"operator": operatorName, "port": portName})
        if consumer is not None:
            link.ingress_operator, link.ingress_port = consumer
            link.ingress_endpoint.port.operator, link.ingress_endpoint.port.port = consumer

    ingress, egress = dag_pb2.Port.INGRESS, dag_pb2.Port.EGRESS
    for name in sorterNames():
        sorter = addOperator(
            name,
            sorterImage,
            [
                (_SORTER_INPUT, ingress, NUMBER_TYPE_URL),
                (_SORTER_EVEN, egress, NUMBER_TYPE_URL),
                (_SORTER_ODD, egress, NUMBER_TYPE_URL),
            ],
        )
        # Route every number, as the smoke kit's even-odd DAG does.
        sorter.init_args["threshold"] = "0"
    addOperator(
        VERIFIER,
        verifierImage,
        [
            (_VERIFIER_EVEN, ingress, NUMBER_TYPE_URL),
            (_VERIFIER_ODD, ingress, NUMBER_TYPE_URL),
            (_VERIFIER_OUTPUT, egress, VERDICT_TYPE_URL),
        ],
    )

    addLink(REQUEST_LINK, dag_pb2.Link.SYNC_INJECTOR, NUMBER_TYPE_URL, consumer=(ENTRY_SORTER, _SORTER_INPUT))
    addLink(
        "entry-to-root",
        dag_pb2.Link.REGULAR,
        NUMBER_TYPE_URL,
        producers=[(ENTRY_SORTER, _SORTER_EVEN), (ENTRY_SORTER, _SORTER_ODD)],
        consumer=(ROOT_SORTER, _SORTER_INPUT),
    )
    for level in range(1, TRACK_DEPTH + 2):
        for parity in _PARITIES:
            output = _SORTER_OUTPUT_BY_PARITY[parity]
            if level == 1:
                producers = [(ROOT_SORTER, output)]
            else:
                producers = [(trackSorter(source, level - 1), output) for source in _PARITIES]
            if level <= TRACK_DEPTH:
                name = f"{parity}-{level:02d}"
                consumer = (trackSorter(parity, level), _SORTER_INPUT)
            else:
                name = f"verify-{parity}"
                consumer = (VERIFIER, _VERIFIER_INPUT_BY_PARITY[parity])
            addLink(name, dag_pb2.Link.REGULAR, NUMBER_TYPE_URL, producers=producers, consumer=consumer)
    addLink(REPLY_LINK, dag_pb2.Link.SYNC_RETRIEVER, VERDICT_TYPE_URL, producers=[(VERIFIER, _VERIFIER_OUTPUT)])

    dag.dag_ingress.operator = ENTRY_SORTER
    dag.dag_ingress.port = _SORTER_INPUT
    dag.dag_egress.operator = VERIFIER
    dag.dag_egress.port = _VERIFIER_OUTPUT
    return dag


def checkReplies(*, payloadsPath: str, resultsPath: str) -> tuple[int, int, list[str]]:
    """How many requests the payloads file holds, how many were answered correctly, and every failure.

    `payloadsPath` is a `requests submit-sync --payloads-file` (one
    `payload_base64` per line, a `NumberMessage`); `resultsPath` is its
    `--output-file` (per request, `line` and `reply_base64`, or `error`). Each
    answer must be the `VerdictMessage` of the line's own number with `pass`.
    """
    numbers: dict[int, int] = {}
    with open(payloadsPath, encoding="utf-8") as payloads:
        line = 0
        for raw in payloads:
            if not raw.strip():
                continue
            line += 1
            request = base64.b64decode(json.loads(raw)["payload_base64"], validate=True)
            numbers[line] = even_odd_operator_pb2.NumberMessage.FromString(request).number
    failures: list[str] = []
    seen: set[int] = set()
    correct = 0
    with open(resultsPath, encoding="utf-8") as results:
        for index, raw in enumerate(results, start=1):
            if not raw.strip():
                continue
            try:
                record = json.loads(raw)
                line = int(record["line"])
            except (ValueError, KeyError, TypeError):
                failures.append(f"results line {index}: not a submit-sync record")
                continue
            if line not in numbers:
                failures.append(f"line {line}: answered, but the payloads file has no such line")
                continue
            if line in seen:
                failures.append(f"line {line}: answered twice")
                continue
            seen.add(line)
            if "error" in record:
                failures.append(f"line {line}: {json.dumps(record['error'], sort_keys=True)}")
                continue
            try:
                reply = base64.b64decode(record["reply_base64"], validate=True)
                answer = even_odd_operator_pb2.VerdictMessage.FromString(reply)
            except (KeyError, TypeError, binascii.Error, ValueError) as exc:
                failures.append(f"line {line}: no VerdictMessage reply ({type(exc).__name__})")
                continue
            except Exception as exc:  # noqa: BLE001 -- protobuf's DecodeError: that line fails.
                failures.append(f"line {line}: the reply is not a VerdictMessage ({type(exc).__name__})")
                continue
            if answer.number == numbers[line] and answer.verdict == "pass":
                correct += 1
            else:
                failures.append(
                    f"line {line}: expected number={numbers[line]} verdict='pass', "
                    f"got number={answer.number} verdict={answer.verdict!r}"
                )
    for line in sorted(set(numbers) - seen):
        failures.append(f"line {line}: no answer")
    return len(numbers), correct, failures
