"""Public Lumesof SDK import surface.

Import user-facing symbols from this module:

    from lumesof.actgraph import Client, Graph, Job, SyncJobClient, Operator, Proto, Test

`Client` talks to one cluster's cluster API over HTTP; its results
(`JobInfo`, `JobStatus`, `CancelResult`, `DeleteResult`, `InjectResult`) are
dataclasses, a sync call's reply is its payload bytes, and its refusals are
`ClusterApiError`.
"""

from typing import TYPE_CHECKING

from lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client import (
    ConfigQueryClientError,
    async_getRequiredStringConfigValue,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.image_build.operator_image_builder import (
    SdkVersionError,
    buildOperatorImage,
    compileGraph,
)
from lumecode.actgraph.runtime.v1.image_build.registry_target import (
    ImageOptions,
    RegistryTarget,
    loreImage,
    loreTarget,
)
from lumecode.actgraph.runtime.v1.identity.credentials import (
    Credentials,
    CredentialsRejected,
    CredentialsUnavailable,
)
from lumecode.actgraph.runtime.v1.operator.kv_store import (
    KvConflictError,
    KvEntry,
    KvKeyAbsentError,
    KvKeyExistsError,
    KvPage,
    KvRequestError,
    KvStore,
    KvVersionMismatchError,
)
from lumecode.actgraph.runtime.v1.operator.operator import (
    Operator,
    OperatorPorts,
    operator_ports,
)
from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.promise import (
    CallDeadlockError,
    Future,
    Promise,
    PromiseBlobRef,
    PromiseCallResult,
    PromiseError,
    PromiseErrorKind,
    PromiseFailedError,
    PromiseQuotaError,
    StalePromiseError,
)
from lumecode.actgraph.runtime.v1.graph.graph import Graph
from lumecode.actgraph.runtime.v1.graph.graph import GraphNotCompiledError
from lumecode.actgraph.runtime.v1.graph.graph import graph_type
from lumecode.actgraph.runtime.v1.graph.graph import materialize
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
    OperatorPortDescriptor,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumesof._actgraph_sdk import (
    AsyncJobClient,
    CancelResult,
    Client,
    ClusterApiError,
    DeleteResult,
    InjectResult,
    Job,
    JobArtifactRef,
    JobClientTypeError,
    JobInfo,
    JobResolutionError,
    JobStatus,
    JobTypeMismatchError,
    SyncCallOutcomeUnknownError,
    SyncJobClient,
    Test,
    test,
)


class _ProtoNamespace:
    """Namespace of protobuf modules required by the public ActGraph SDK."""

    flow_server = flow_server_pb2
    dag = dag_pb2
    opnet_types = opnet_types_pb2
    operator = operator_pb2


Proto = _ProtoNamespace()

if TYPE_CHECKING:
    import google.auth.credentials


def googleCredentials(connectionId: str) -> "google.auth.credentials.Credentials":
    """A Google credential for a `WORKLOAD` connection, for the calling workload.

    See `lumecode.actgraph.runtime.v1.identity.connection_credentials`. The
    implementation, and google-auth with it, loads on the first call:
    operators import this module, and their images need not ship google-auth.
    """
    from lumecode.actgraph.runtime.v1.identity.connection_credentials import (
        googleCredentials as _googleCredentials,
    )

    return _googleCredentials(connectionId)


__all__ = [
    "KvConflictError",
    "KvEntry",
    "KvKeyAbsentError",
    "KvKeyExistsError",
    "KvPage",
    "KvRequestError",
    "KvStore",
    "KvVersionMismatchError",
    "CallDeadlockError",
    "Future",
    "Promise",
    "PromiseBlobRef",
    "PromiseCallResult",
    "PromiseError",
    "PromiseErrorKind",
    "PromiseFailedError",
    "PromiseQuotaError",
    "StalePromiseError",
    "AsyncJobClient",
    "CancelResult",
    "Client",
    "ClusterApiError",
    "ConfigQueryClientError",
    "Credentials",
    "CredentialsRejected",
    "CredentialsUnavailable",
    "DeleteResult",
    "Graph",
    "GraphNotCompiledError",
    "ImageOptions",
    "InjectResult",
    "Job",
    "JobArtifactRef",
    "JobClientTypeError",
    "JobInfo",
    "JobResolutionError",
    "JobStatus",
    "JobTypeMismatchError",
    "Operator",
    "OperatorImageDescriptor",
    "OperatorPortDescriptor",
    "OperatorPorts",
    "Proto",
    "RegistryTarget",
    "SdkVersionError",
    "SyncCallOutcomeUnknownError",
    "SyncJobClient",
    "operator_ports",
    "googleCredentials",
    "graph_type",
    "materialize",
    "Test",
    "async_getRequiredStringConfigValue",
    "buildOperatorImage",
    "compileGraph",
    "dag_pb2",
    "loreImage",
    "loreTarget",
    "flow_server_pb2",
    "opnet_types_pb2",
    "operator_pb2",
    "test",
]
