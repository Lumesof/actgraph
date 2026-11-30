"""The even/odd example graph, its messages, and the local cluster it runs on.

`EvenOddGraph` builds the same DAG as the even/odd smoke test, so an app built on
the public wheel can submit it and call it. The sorter and verifier images are
published to the public SDK registry with every release.
"""

from __future__ import annotations


# The user approved two internal imports for this module on 2026-10-30: the
# local token store (then `flow_server.cluster_state`, now its successor
# `local_state`, #8438) and the example protos.
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.runtime.v1.operator.tests.even_odd_operator_pb2 import (
    NumberMessage,
    VerdictMessage,
)
from lumesof.actgraph import (
    Graph,
    OperatorImageDescriptor,
    OperatorPortDescriptor,
    dag_pb2,
    graph_type,
    materialize,
)

__all__ = [
    "CLUSTER_ENV_VAR",
    "EvenOddGraph",
    "NumberMessage",
    "VerdictMessage",
    "readLocalCapabilityToken",
    "resolveLocalCluster",
]

#: The environment variable an example reads the cluster from when no
#: `--cluster` is given.
CLUSTER_ENV_VAR = "LUMECTL_CLUSTER"


@graph_type("sync")
class EvenOddGraph(Graph):
    """A sorter that routes numbers by parity into a verifier that answers."""

    def __init__(self, *, sorterImage: str, verifierImage: str) -> None:
        self._sorterImage = sorterImage
        self._verifierImage = verifierImage

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("even-odd-lifecycle-dag")

        self.createOperatorFromImageDescriptor(
            name="even-odd-sorter",
            init_args={"threshold": "0"},
            descriptor=OperatorImageDescriptor(
                imageUrl=self._sorterImage,
                ports=(
                    OperatorPortDescriptor(
                        name="input",
                        direction="ingress",
                        serializationFormat="PROTO",
                        typeUrl=NumberMessage.DESCRIPTOR.full_name,
                    ),
                    OperatorPortDescriptor(
                        name="even_out",
                        direction="egress",
                        serializationFormat="PROTO",
                        typeUrl=NumberMessage.DESCRIPTOR.full_name,
                    ),
                    OperatorPortDescriptor(
                        name="odd_out",
                        direction="egress",
                        serializationFormat="PROTO",
                        typeUrl=NumberMessage.DESCRIPTOR.full_name,
                    ),
                ),
            ),
        )
        self.createOperatorFromImageDescriptor(
            name="even-odd-verifier",
            descriptor=OperatorImageDescriptor(
                imageUrl=self._verifierImage,
                ports=(
                    OperatorPortDescriptor(
                        name="even_in",
                        direction="ingress",
                        serializationFormat="PROTO",
                        typeUrl=NumberMessage.DESCRIPTOR.full_name,
                    ),
                    OperatorPortDescriptor(
                        name="odd_in",
                        direction="ingress",
                        serializationFormat="PROTO",
                        typeUrl=NumberMessage.DESCRIPTOR.full_name,
                    ),
                    OperatorPortDescriptor(
                        name="output",
                        direction="egress",
                        serializationFormat="PROTO",
                        typeUrl=VerdictMessage.DESCRIPTOR.full_name,
                    ),
                ),
            ),
        )

        self.setIngress(
            to={"operator_name": "even-odd-sorter", "port_name": "input"},
            linkName="link-input",
        )
        self.connect(
            from_={"operator_name": "even-odd-sorter", "port_name": "even_out"},
            to={"operator_name": "even-odd-verifier", "port_name": "even_in"},
            linkName="link-even",
        )
        self.connect(
            from_={"operator_name": "even-odd-sorter", "port_name": "odd_out"},
            to={"operator_name": "even-odd-verifier", "port_name": "odd_in"},
            linkName="link-odd",
        )
        self.setEgress(
            from_={"operator_name": "even-odd-verifier", "port_name": "output"},
            linkName="link-output",
        )

        return self.createDag()


def readLocalCapabilityToken(*, clusterId: str) -> str:
    """Return the fixed capability token a `fake`-mode deploy stored on this machine.

    It is read from `lumectl`'s local state database (`lumectl.db` in
    `$LUMESOF_CONFIG_DIR`, else `~/.config/lumesof`); the read creates no
    database.

    Raises:
        ValueError: when `clusterId` is not a UUID (the message names the
            input), or when the stored token is empty (the message names the
            database).
        FileNotFoundError: when this machine has no token for the cluster,
            because the deploy ran on another machine or never ran. The
            message names the database that was read.
        local_state.LocalStateError: when the database exists but cannot be
            read. The error carries the path.
    """
    canonicalId = local_state.canonicalClusterUuid(clusterId)
    path = local_state.configDir() / local_state.DATABASE_FILE_NAME
    token = None
    if path.exists():
        with local_state.LocalStateStore.open(path.parent) as store:
            token = store.readFixedCapabilityToken(canonicalId)
    if token is None:
        raise FileNotFoundError(
            f"no capability token for cluster {canonicalId} in {path}; "
            f"the deploy that writes it ran on another machine or never ran"
        )
    token = token.strip()
    if not token:
        raise ValueError(f"the capability token for cluster {canonicalId} in {path} is empty")
    return token


def resolveLocalCluster(selector: str) -> local_state.ClusterRow:
    """The cluster `selector` names among the direct clusters `lumectl` recorded here.

    The rule `lumectl --cluster` resolves by: text that parses as a UUID is
    matched against UUIDs only, any other text against names only. The
    records are read from `lumectl`'s local state database (`lumectl.db` in
    `$LUMESOF_CONFIG_DIR`, else `~/.config/lumesof`); the read creates no
    database.

    Raises:
        ValueError: when `selector` is empty, or names more than one cluster
            (a name is unique per provider only); the message names each
            match and its UUID.
        LookupError: when no recorded cluster matches; the message names
            `lumectl clusters list`.
        local_state.LocalStateError: when the database exists but cannot be
            read. The error carries the path.
    """
    selector = (selector or "").strip()
    if not selector:
        raise ValueError(
            f"name the cluster with --cluster <name|uuid> or ${CLUSTER_ENV_VAR}; "
            "`lumectl clusters list` shows them"
        )
    try:
        canonicalUuid = local_state.canonicalClusterUuid(selector)
    except ValueError:
        canonicalUuid = None
    path = local_state.configDir() / local_state.DATABASE_FILE_NAME
    rows: list[local_state.ClusterRow] = []
    if path.exists():
        with local_state.LocalStateStore.open(path.parent) as store:
            if canonicalUuid is not None:
                row = store.getClusterByUuid(canonicalUuid)
                rows = [] if row is None else [row]
            else:
                rows = [row for row in store.listClusters() if row.clusterName == selector]
    if not rows:
        raise LookupError(
            f"No cluster {selector!r} is recorded on this machine ({path}). Run "
            "`lumectl clusters list` to see the clusters --cluster can name."
        )
    if len(rows) > 1:
        matches = "; ".join(f"{row.provider}:{row.clusterName} ({row.clusterUuid})" for row in rows)
        raise ValueError(
            f"--cluster {selector!r} matches {len(rows)} clusters: {matches}. "
            "Pass the UUID of the one you mean."
        )
    return rows[0]
