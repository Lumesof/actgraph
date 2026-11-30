"""Resolve the workload identity each operator of a graph runs as.

Identity design §8 step 1: a job's graph names the workload identities it uses.
An annotation on the graph applies to every operator, an annotation on an
operator overrides it for that operator, and an operator with neither runs as
the cluster's **default workload identity**, fixed when the cluster was created.

This module is the single place that precedence lives. Flow Server validates
the annotations at submission (through `FlowGraph`, before any state is
written) and resolves them at admission, when the cluster default is known;
`resolvedIdentitySet` is the set it sends to the Security Controller's
`AdmitJob`.

Annotations are canonical service principals as defined by identity design §3
and parsed by `//lumecode/iam/service_identity_tokens:contract`. Parsing is
delegated rather than restated so a form the token verifier rejects can never
be one a graph was accepted with.
"""

from __future__ import annotations

from lumecode.iam.service_identity_tokens.contract import (
    InvalidServiceTokenError,
    ServicePrincipal,
    parseServicePrincipal,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2

__all__ = [
    "GRAPH_ANNOTATION_SUBJECT",
    "NAMESPACE_KEY_INFIX",
    "InvalidWorkloadIdentityAnnotation",
    "identityKeyForNamespace",
    "operatorAnnotationSubject",
    "parseIdentityAnnotation",
    "resolveOperatorIdentities",
    "resolvedIdentitySet",
    "validateDagWorkloadIdentities",
]

GRAPH_ANNOTATION_SUBJECT = "graph"

#: Operator execution design §8.1: an identity's namespace is
#: `<control-namespace>-id-<key>`, where the key is 20 random base32 characters
#: the Security Controller drew when it first admitted the principal, and the
#: `lumeflow-identity` label on the identity's Pods carries that same key.
NAMESPACE_KEY_INFIX = "-id-"


def identityKeyForNamespace(namespace: str) -> str:
    """The `lumeflow-identity` label value for pods in `namespace`.

    Read off the namespace, never recomputed from the principal. The key is a
    random draw the Security Controller made and stored on the identity's row;
    it is not a function of anything Flow Server holds, so the namespace
    `ResolveServiceAccount` returned is the only place the value exists here.
    Deriving it any other way is what the previous rule did -- the label was
    `sha256(principal)[:16]`, computed independently on both sides -- and the
    failure it invited was a Pod whose label disagreed with the namespace it sat
    in, with nothing on either side to notice.

    A namespace that carries no infix yields the empty string rather than
    raising: the local development backend names a placement nothing reads, and
    a label is not worth failing a launch over.
    """
    _, infix, key = namespace.rpartition(NAMESPACE_KEY_INFIX)
    return key if infix else ""


class InvalidWorkloadIdentityAnnotation(ValueError):
    """A `workload_identity` annotation on a graph or operator does not parse.

    A `ValueError` on purpose: `FlowGraph._loadDag` already reports every other
    malformed field that way and `SubmitJob` turns a `ValueError` from graph
    loading into `INVALID_ARGUMENT`, so a bad annotation is rejected by the
    same path and before any job state is written.
    """

    def __init__(self, *, subject: str, value: str) -> None:
        super().__init__(
            f"{subject} workload_identity \"{value}\" is not a valid service "
            f"principal of the form "
            f"service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev"
        )
        self.subject = subject
        self.value = value


def operatorAnnotationSubject(operatorName: str) -> str:
    """The subject string naming `operatorName` in an annotation error."""
    return f'Operator "{operatorName}"'


def parseIdentityAnnotation(value: str, *, subject: str) -> ServicePrincipal:
    """Parse one annotation, blaming `subject` if it does not.

    Raises:
        InvalidWorkloadIdentityAnnotation: naming `subject` and `value`.
    """
    try:
        return parseServicePrincipal(value)
    except InvalidServiceTokenError as exc:
        raise InvalidWorkloadIdentityAnnotation(subject=subject, value=value) from exc


def validateDagWorkloadIdentities(*, dag: dag_pb2.Dag) -> None:
    """Check every non-empty annotation on `dag` and its operators.

    Empty is not an error: it means "not annotated" and defers to the next
    level of precedence. Resolution is deliberately not performed here, because
    it needs the cluster default, which is a cluster property the submission
    path does not carry.

    Raises:
        InvalidWorkloadIdentityAnnotation: on the first malformed annotation.
    """
    if dag.default_workload_identity:
        parseIdentityAnnotation(
            dag.default_workload_identity, subject=GRAPH_ANNOTATION_SUBJECT
        )
    for operator in dag.operators:
        if operator.workload_identity:
            parseIdentityAnnotation(
                operator.workload_identity,
                subject=operatorAnnotationSubject(operator.name),
            )


def resolveOperatorIdentities(
    dag: dag_pb2.Dag, *, cluster_default: str
) -> dict[str, ServicePrincipal]:
    """Map every operator name in `dag` to the identity it runs as.

    Precedence is operator annotation, then graph annotation, then
    `cluster_default` (identity design §8 step 1).

    `cluster_default` is parsed unconditionally, even when every operator is
    annotated and it would never be used. A cluster configured with a default
    that is not a service principal is broken for every job that ever omits an
    annotation, and that must surface where the value was set rather than as an
    intermittent per-job rejection much later.

    Raises:
        ValueError: if `cluster_default` is not a valid service principal.
        InvalidWorkloadIdentityAnnotation: if a graph or operator annotation is
            not a valid service principal.
    """
    try:
        defaultPrincipal = parseServicePrincipal(cluster_default)
    except InvalidServiceTokenError as exc:
        raise ValueError(
            f"cluster default workload identity \"{cluster_default}\" is not a "
            f"valid service principal of the form "
            f"service:<name>@<uuid>-(workloads|cluster|connection).lumesof.dev"
        ) from exc

    graphPrincipal = (
        parseIdentityAnnotation(
            dag.default_workload_identity, subject=GRAPH_ANNOTATION_SUBJECT
        )
        if dag.default_workload_identity
        else defaultPrincipal
    )

    resolution: dict[str, ServicePrincipal] = {}
    for operator in dag.operators:
        if operator.workload_identity:
            resolution[operator.name] = parseIdentityAnnotation(
                operator.workload_identity,
                subject=operatorAnnotationSubject(operator.name),
            )
        else:
            resolution[operator.name] = graphPrincipal
    return resolution


def resolvedIdentitySet(
    resolution: dict[str, ServicePrincipal],
) -> frozenset[ServicePrincipal]:
    """The distinct identities a resolution uses.

    This is the set `AdmitJob` carries: the Security Controller records one
    reference per (job, identity), so two operators sharing an identity are one
    entry, not two.
    """
    return frozenset(resolution.values())
