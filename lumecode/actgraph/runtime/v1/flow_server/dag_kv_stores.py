"""Validation of a DAG's declared KV stores (ActGraph dataflow model section 6.1)."""

from __future__ import annotations

from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.opnet.kv_store_names import validateKvStoreNames


def validateDagKvStores(*, dag: dag_pb2.Dag) -> None:
    """Raise `ValueError` for an operator whose `kv_stores` holds an invalid or repeated name.

    Checked when a DAG is accepted: a name the substrate refuses, or a repeat,
    would otherwise fail every replica's sidecar at startup. The rule is
    `kv_store_names.py`'s, which the OpNet server applies again at CreateNodes.
    """

    for operator in dag.operators:
        try:
            validateKvStoreNames(operator.kv_stores)
        except ValueError as exc:
            raise ValueError(f'Operator "{operator.name}" {exc}') from None
