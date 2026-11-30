"""`lumectl clusters attach-pull-connection`, `detach-pull-connection` and `list-pull-connections`.

The lumectl design's *Clusters*. An image pull connection attachment maps a
repository URL prefix on a managed (`lumesof`) cluster to the Cloud
Connection its Security Controller obtains pull credentials through (Cluster
Manager design sections 3 and 5). The three commands are the CLI over Cluster
Manager's gateway routes for it, through the one Cluster Manager client
(`core/cluster_manager_client.py`):

    attach  POST   /api/v1/clusters/{id}/image-pull-connections                 202
    detach  DELETE /api/v1/clusters/{id}/image-pull-connections/{attachment_id} 202
    list    GET    /api/v1/clusters/{id}/image-pull-connections                 200

The cluster is the `CLUSTER` positional, its name or UUID resolved as the
other `clusters` commands resolve it; only a `lumesof` cluster has
attachments, and every call addresses it by its UUID. Attach and detach are
operations: without `--wait` the command prints the operation id; with it,
the operation is followed as `clusters delete --wait` follows its own
(`waitForOperation`: a failed one `12`, one past `--wait-timeout` `13`, each
naming the operation). The operation carries no attachment id, so a waited
attach lists the cluster's attachments and prints the one it made.
"""

from __future__ import annotations

import argparse
import math
import os
import re
import sys
import time
import uuid
from collections.abc import Mapping
from typing import Any, Callable, TextIO

from lumecode.actgraph.lumectl.clusters.kubeconfig_warning import isTty
from lumecode.actgraph.lumectl.core.cluster_manager_client import (
    PROVIDER_LUMESOF,
    ClusterManagerAccess,
    ClusterManagerClient,
    ImagePullConnection,
    ManagedCluster,
    Operation,
)
from lumecode.actgraph.lumectl.core.cluster_resolution import (
    CLUSTER_ARGUMENT,
    CLUSTER_ARGUMENT_HELP,
    resolveCluster,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse

ATTACH_COMMAND = "clusters attach-pull-connection"
DETACH_COMMAND = "clusters detach-pull-connection"
LIST_COMMAND = "clusters list-pull-connections"
CONNECTION_FLAG = "--connection"
REPOSITORY_PREFIX_FLAG = "--repository-prefix"
WAIT_TIMEOUT_FLAG = "--wait-timeout"
#: How long `--wait` follows an attach or detach by default: one delivery to
#: the cluster, not a create.
DEFAULT_PULL_CONNECTION_WAIT_TIMEOUT_SECONDS = 600

# A registry host, optionally with a port: what a Docker auths key starts with.
_HOST_PATTERN = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?(?::[0-9]+)?$")
# A repository path segment, as Cluster Manager's grammar takes it: lower case only.
_SEGMENT_PATTERN = re.compile(r"^[a-z0-9._-]+$")


# -- attach -----------------------------------------------------------------


def runClustersAttachPullConnection(
    args: argparse.Namespace,
    *,
    cluster_manager: ClusterManagerAccess | None = None,
    stderr: TextIO | None = None,
    environ: Mapping[str, str] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
) -> CommandResponse:
    """Attach `--repository-prefix` through `--connection` to the cluster.

    The flags are checked (exit `10`) before any request. Without `--wait`
    the attach's operation id; with it, the attachment the operation made.
    """
    # Imported here: `clusters/commands.py` carries the create path's dependencies.
    from lumecode.actgraph.lumectl.clusters.commands import _requireConnectionUuid

    connectionText = str(getattr(args, "connection", "") or "").strip()
    if not connectionText:
        raise makeError(
            ErrorType.validation,
            f"{ATTACH_COMMAND} needs {CONNECTION_FLAG} <uuid>: the Cloud Connection the cluster pulls "
            "the prefix's images through. `lumectl connections list` shows each connection's id.",
            details={"flag": CONNECTION_FLAG},
        )
    connectionId = _requireConnectionUuid(connectionText)
    prefix = requireRepositoryPrefix(str(getattr(args, "repository_prefix", "") or ""))
    waitTimeout = _waitTimeout(args)
    environ = os.environ if environ is None else environ
    clusterManager = cluster_manager or ClusterManagerAccess.fromArgs(args, environ=environ)
    cluster = _resolveManaged(args, command=ATTACH_COMMAND, clusterManager=clusterManager)
    described = f"{PROVIDER_LUMESOF}:{cluster.clusterName}"
    client = clusterManager.requireClient()
    operationId = client.attachImagePullConnection(
        cluster.clusterUuid,
        repositoryUrlPrefix=prefix,
        connectionId=connectionId,
        idempotencyKey=str(uuid.uuid4()),
    )
    data: dict[str, Any] = {
        # The prefix as typed is the message's; `data.attachment` carries it as
        # Cluster Manager normalized it.
        **_clusterData(cluster),
        "provider_connection_reference": connectionId,
        "operation_id": operationId,
    }
    if waitTimeout is None:
        return CommandResponse(
            command=ATTACH_COMMAND,
            success=True,
            message=(
                f"Attaching {prefix} to {described} ({cluster.clusterUuid}) through connection "
                f"{connectionId}; Cluster Manager delivers it to the cluster in the background. "
                f"Operation: {operationId}. `lumectl {LIST_COMMAND} {cluster.clusterName}` shows it."
            ),
            data=data,
        )
    operation = _follow(
        args,
        client=client,
        operationId=operationId,
        described=f"{prefix} to {described}",
        verb="attach",
        cluster=cluster,
        header=f"Attaching {prefix} to {described} ({cluster.clusterUuid})...",
        waitTimeout=waitTimeout,
        stderr=stderr,
        sleep=sleep,
        clock=clock,
    )
    attachment = _findAttachment(
        client=client,
        cluster=cluster,
        prefix=prefix,
        connectionId=connectionId,
        operationId=operationId,
    )
    return CommandResponse(
        command=ATTACH_COMMAND,
        success=True,
        message=(
            f"Attached {attachment.repositoryUrlPrefix} to {described} through connection {connectionId}.\n"
            f"Attachment: {attachment.attachmentId}"
        ),
        data={**data, "operation_status": operation.status, "attachment": attachment.toData()},
    )


def _findAttachment(
    *,
    client: ClusterManagerClient,
    cluster: ManagedCluster,
    prefix: str,
    connectionId: str,
    operationId: str,
) -> ImagePullConnection:
    """The attachment a finished attach made: the one whose latest operation it
    is. Cluster Manager normalizes the prefix, so the operation, not the typed
    prefix, identifies it. None is `12`, naming the operation."""
    hint = f"`lumectl {LIST_COMMAND} {cluster.clusterName}` shows the cluster's attachments."
    details = {**_clusterData(cluster), "operation_id": operationId, "operation_status": "SUCCEEDED"}
    failure: LumeCliError | None = None
    try:
        listed = client.listImagePullConnections(cluster.clusterUuid).connections
    except LumeCliError as exc:
        # Built inside the `except` and raised after it: no `__context__`.
        failure = makeError(
            ErrorType.dependency,
            f"Cluster Manager's attach of {prefix} to {PROVIDER_LUMESOF}:{cluster.clusterName} "
            f"(operation {operationId}) SUCCEEDED, but the attachment could not be read back "
            f"({exc.message}). {hint}",
            details={**(exc.details or {}), **details},
        )
    if failure is not None:
        raise failure
    for entry in listed:
        if entry.latestOperationId == operationId:
            return entry
    raise makeError(
        ErrorType.dependency,
        f"Cluster Manager's attach of {prefix} to {PROVIDER_LUMESOF}:{cluster.clusterName} "
        f"through connection {connectionId} (operation {operationId}) succeeded, but the cluster "
        f"lists no attachment of that operation. `lumectl {LIST_COMMAND} {cluster.clusterName}` "
        "shows what it lists.",
        details={**details, "repository_url_prefix": prefix},
    )


def requireRepositoryPrefix(text: str) -> str:
    """`--repository-prefix` as given: a registry host with an optional
    repository path, no scheme and no trailing slash -- a Docker auths key.
    Exit `10` naming the flag otherwise. Cluster Manager normalizes and
    validates it again (its `422` is exit `10` too)."""
    text = text.strip()
    problem = ""
    if not text:
        problem = "is required: the registry host and repository path to attach, such as us-central1-docker.pkg.dev/<project>/<repository>"
    elif "://" in text:
        problem = f"takes no scheme, got {text!r}: give the host and path alone"
    elif text.endswith("/"):
        problem = f"takes no trailing slash, got {text!r}"
    else:
        host, _, path = text.partition("/")
        if not _HOST_PATTERN.match(host):
            problem = f"must start with a registry host, got {text!r}"
        elif path and not all(_SEGMENT_PATTERN.match(segment) for segment in path.split("/")):
            problem = (
                f"has a repository path segment outside [a-z0-9._-] (lower case only), got {text!r}"
            )
    if problem:
        raise makeError(
            ErrorType.validation,
            f"{REPOSITORY_PREFIX_FLAG} {problem}.",
            details={"flag": REPOSITORY_PREFIX_FLAG, **({"value": text} if text else {})},
        )
    return text


# -- detach -----------------------------------------------------------------


def runClustersDetachPullConnection(
    args: argparse.Namespace,
    *,
    cluster_manager: ClusterManagerAccess | None = None,
    stderr: TextIO | None = None,
    environ: Mapping[str, str] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
) -> CommandResponse:
    """Detach the attachment by its id; with `--wait`, followed to its end."""
    attachmentId = str(getattr(args, "attachment_id", "") or "").strip()
    if not attachmentId:
        raise makeError(
            ErrorType.validation,
            f"{DETACH_COMMAND} needs the attachment's id; `lumectl {LIST_COMMAND} <cluster>` shows each one.",
            details={"argument": "ATTACHMENT_ID"},
        )
    waitTimeout = _waitTimeout(args)
    environ = os.environ if environ is None else environ
    clusterManager = cluster_manager or ClusterManagerAccess.fromArgs(args, environ=environ)
    cluster = _resolveManaged(args, command=DETACH_COMMAND, clusterManager=clusterManager)
    described = f"{PROVIDER_LUMESOF}:{cluster.clusterName}"
    client = clusterManager.requireClient()
    operationId = client.detachImagePullConnection(
        cluster.clusterUuid, attachmentId, idempotencyKey=str(uuid.uuid4())
    )
    data: dict[str, Any] = {**_clusterData(cluster), "attachment_id": attachmentId, "operation_id": operationId}
    if waitTimeout is None:
        return CommandResponse(
            command=DETACH_COMMAND,
            success=True,
            message=(
                f"Detaching image pull connection {attachmentId} from {described} ({cluster.clusterUuid}); "
                f"Cluster Manager delivers it to the cluster in the background. Operation: {operationId}."
            ),
            data=data,
        )
    operation = _follow(
        args,
        client=client,
        operationId=operationId,
        described=f"image pull connection {attachmentId} from {described}",
        verb="detach",
        cluster=cluster,
        header=f"Detaching image pull connection {attachmentId} from {described} ({cluster.clusterUuid})...",
        waitTimeout=waitTimeout,
        stderr=stderr,
        sleep=sleep,
        clock=clock,
    )
    return CommandResponse(
        command=DETACH_COMMAND,
        success=True,
        message=f"Detached image pull connection {attachmentId} from {described}.",
        data={**data, "operation_status": operation.status},
    )


# -- list -------------------------------------------------------------------


def runClustersListPullConnections(
    args: argparse.Namespace,
    *,
    cluster_manager: ClusterManagerAccess | None = None,
    environ: Mapping[str, str] | None = None,
) -> CommandResponse:
    """The cluster's live attachments, one line each, and the set version."""
    environ = os.environ if environ is None else environ
    clusterManager = cluster_manager or ClusterManagerAccess.fromArgs(args, environ=environ)
    cluster = _resolveManaged(args, command=LIST_COMMAND, clusterManager=clusterManager)
    described = f"{PROVIDER_LUMESOF}:{cluster.clusterName}"
    listed = clusterManager.requireClient().listImagePullConnections(cluster.clusterUuid)
    if listed.connections:
        lines = [
            f"{entry.attachmentId} {entry.repositoryUrlPrefix} "
            f"connection={entry.providerConnectionReference or '-'} {entry.latestOperationStatus}"
            for entry in listed.connections
        ]
        message = "\n".join(lines)
    else:
        message = f"No image pull connections on {described}."
    return CommandResponse(
        command=LIST_COMMAND,
        success=True,
        message=message,
        data={
            **_clusterData(cluster),
            "connections": [entry.toData() for entry in listed.connections],
            "version": listed.version,
        },
    )


# -- shared -----------------------------------------------------------------


def _resolveManaged(
    args: argparse.Namespace, *, command: str, clusterManager: ClusterManagerAccess
) -> ManagedCluster:
    """The `lumesof` cluster `CLUSTER` names, by the one resolution rule narrowed
    to `lumesof`, as the other managed-only paths resolve it: a direct record is
    not among them (`11`), and with no usable account the sign-in instruction (`15`)."""
    record = resolveCluster(
        selector=str(getattr(args, "cluster", "") or ""),
        provider=PROVIDER_LUMESOF,
        command=command,
        clusterManager=clusterManager,
        selectorName=CLUSTER_ARGUMENT,
    )
    # `--provider lumesof` matches Cluster Manager's clusters only.
    return record  # type: ignore[return-value]


def _waitTimeout(args: argparse.Namespace) -> float | None:
    """`--wait-timeout` when `--wait` is given, else None; refused (`10`) before
    any request when it is not a finite positive number."""
    given = getattr(args, "wait_timeout", None)
    waitTimeout = float(DEFAULT_PULL_CONNECTION_WAIT_TIMEOUT_SECONDS if given is None else given)
    if not (math.isfinite(waitTimeout) and waitTimeout > 0):
        raise makeError(
            ErrorType.validation,
            f"{WAIT_TIMEOUT_FLAG} must be a finite positive number of seconds, got {waitTimeout:g}.",
            details={"flag": WAIT_TIMEOUT_FLAG},
        )
    return waitTimeout if bool(getattr(args, "wait", False)) else None


def _follow(
    args: argparse.Namespace,
    *,
    client: ClusterManagerClient,
    operationId: str,
    described: str,
    verb: str,
    cluster: ManagedCluster,
    header: str,
    waitTimeout: float,
    stderr: TextIO | None,
    sleep: Callable[[float], None],
    clock: Callable[[], float],
) -> Operation:
    """Follow the operation to its end as `clusters delete --wait` does; an
    error past the acceptance points at `list-pull-connections` for the outcome."""
    from lumecode.actgraph.lumectl.clusters.commands import waitForOperation
    from lumecode.actgraph.lumectl.clusters.operation_progress import OperationProgressView

    stream = sys.stderr if stderr is None else stderr
    jsonOutput = getattr(args, "output", "text") == "json"
    if not jsonOutput:
        stream.write(f"{header}\n")
        stream.flush()
    progress = OperationProgressView(stream=stream, animate=isTty(stream) and not jsonOutput, sleep=sleep)
    try:
        return waitForOperation(
            client=client,
            operationId=operationId,
            described=described,
            waitTimeout=waitTimeout,
            clock=clock,
            progress=progress,
            verb=verb,
            stateHint=f"`lumectl {LIST_COMMAND} {cluster.clusterName}` shows the cluster's attachments.",
        )
    finally:
        progress.close()


def _clusterData(cluster: ManagedCluster) -> dict[str, str]:
    return {"cluster_uuid": cluster.clusterUuid, "cluster_name": cluster.clusterName}


# -- parsers ----------------------------------------------------------------


def _addClusterArgument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "cluster",
        metavar=CLUSTER_ARGUMENT,
        help=f"{CLUSTER_ARGUMENT_HELP} A managed ({PROVIDER_LUMESOF}) cluster only.",
    )


def _addWaitArguments(parser: argparse.ArgumentParser, *, what: str) -> None:
    parser.add_argument(
        "--wait",
        dest="wait",
        action="store_true",
        help=f"Follow Cluster Manager's {what} operation until it ends; a failed one exits non-zero.",
    )
    parser.add_argument(
        WAIT_TIMEOUT_FLAG,
        dest="wait_timeout",
        type=float,
        default=None,
        metavar="<seconds>",
        help=(
            f"With --wait, how long to follow the {what}; default "
            f"{DEFAULT_PULL_CONNECTION_WAIT_TIMEOUT_SECONDS}. Cluster Manager goes on with it after."
        ),
    )


def addPullConnectionParsers(subparsers: argparse._SubParsersAction) -> None:
    attach = subparsers.add_parser(
        "attach-pull-connection",
        help=(
            "Attach a repository URL prefix to a managed cluster, so its operator images under "
            "that prefix are pulled through a Cloud Connection."
        ),
    )
    _addClusterArgument(attach)
    attach.add_argument(
        CONNECTION_FLAG,
        dest="connection",
        default=None,
        metavar="<uuid>",
        help="The Cloud Connection's UUID, as `lumectl connections list` shows it.",
    )
    attach.add_argument(
        REPOSITORY_PREFIX_FLAG,
        dest="repository_prefix",
        default=None,
        metavar="<prefix>",
        help=(
            "The registry host and optional repository path, without scheme or trailing slash: "
            "us-central1-docker.pkg.dev/<project>/<repository>."
        ),
    )
    _addWaitArguments(attach, what="attach")
    attach.set_defaults(runCommand=runClustersAttachPullConnection, commandPath=ATTACH_COMMAND)

    detach = subparsers.add_parser(
        "detach-pull-connection",
        help="Detach an image pull connection attachment from a managed cluster, by its id.",
    )
    _addClusterArgument(detach)
    detach.add_argument(
        "attachment_id",
        metavar="ATTACHMENT_ID",
        help=f"The attachment's id, as `lumectl {LIST_COMMAND}` shows it.",
    )
    _addWaitArguments(detach, what="detach")
    detach.set_defaults(runCommand=runClustersDetachPullConnection, commandPath=DETACH_COMMAND)

    listed = subparsers.add_parser(
        "list-pull-connections",
        help="List a managed cluster's image pull connection attachments.",
    )
    _addClusterArgument(listed)
    listed.set_defaults(runCommand=runClustersListPullConnections, commandPath=LIST_COMMAND)
