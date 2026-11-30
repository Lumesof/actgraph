"""`lumectl clusters list` and `clusters delete`: direct records and Cluster Manager's clusters.

The lumectl design's *Clusters* and *Local state*. `list` shows the direct
records of the local state database, never a token or an input, and, when the
current dev domain has a usable account, Cluster Manager's live list, fetched
on every run and never cached; an expired credential or an unavailable Cluster
Manager prints a yellow warning on stderr naming which, and no account a note.
`delete` finds the cluster its `CLUSTER` argument names through the one
resolution rule (`core/cluster_resolution.py`), has the user confirm `<provider>:<name>` --
typed on a TTY, or passed as `--yolo-confirm` without one -- and only then runs the
provider teardown from the record's `provision_inputs`, the record removed
after the teardown succeeds and kept when it fails; or, for a `lumesof`
cluster, asks Cluster Manager to delete it by its id.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import logging
import math
import os
import sys
import time
import uuid
from collections.abc import Iterator, Mapping
from typing import Any, Callable, TextIO

from lumecode.actgraph.cluster.cluster_command_library import (
    RETIRED_RECORDED_INPUT_FIELDS,
    ClusterCommandExecutor,
)
from lumecode.actgraph.cluster.models import ProvisionRequest
from lumecode.actgraph.local_state.local_state import (
    DATABASE_FILE_NAME,
    ClusterRow,
    LocalStateBusyError,
    LocalStateError,
    LocalStateStore,
    configDir,
)
from lumecode.actgraph.lumectl.clusters.kubeconfig_warning import (
    isTty,
    writeKubeconfigWarning,
    writeWarning,
)
from lumecode.actgraph.lumectl.core.cluster_manager_client import (
    ACCOUNT_CREDENTIAL_EXPIRED,
    ACCOUNT_NOT_SIGNED_IN,
    PROVIDER_LUMESOF,
    ClusterManagerAccess,
    ManagedCluster,
)
from lumecode.actgraph.lumectl.core.cluster_resolution import (
    CLUSTER_ARGUMENT,
    CLUSTER_ARGUMENT_HELP,
    RESOLVABLE_PROVIDERS,
    resolveCluster,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.google_access_token import gcloudAccessTokenForArgs
from lumecode.actgraph.lumectl.core.types import CommandResponse

logger = logging.getLogger(__name__)

ClusterCommandExecutorFactory = Callable[[], object]

CONFIRM_FLAG = "--yolo-confirm"
#: How `list` shows a record whose deploy never succeeded (`deployed_at` null).
NEVER_COMPLETED = "never completed"

#: `data.managedClusters` of `list`: whether Cluster Manager's clusters are in it, and if not, why.
MANAGED_LISTED = "listed"
MANAGED_NOT_SIGNED_IN = ACCOUNT_NOT_SIGNED_IN
MANAGED_CREDENTIAL_EXPIRED = ACCOUNT_CREDENTIAL_EXPIRED
MANAGED_UNAVAILABLE = "unavailable"

_PROVISION_REQUEST_FIELDS = {field.name: field for field in dataclasses.fields(ProvisionRequest)}


# -- list -------------------------------------------------------------------


def runClustersList(
    args: argparse.Namespace,
    *,
    cluster_manager: ClusterManagerAccess | None = None,
    stderr: TextIO | None = None,
    environ: Mapping[str, str] | None = None,
) -> CommandResponse:
    """Every direct record and, with a usable account, Cluster Manager's live list.

    Ordered by provider then name; no tokens, no inputs. An expired
    credential, a refused one, or a Cluster Manager that cannot answer lists
    the direct records and prints a yellow warning on stderr naming which; no
    account for the current dev domain lists them with a note.
    """
    stderr = sys.stderr if stderr is None else stderr
    environ = os.environ if environ is None else environ
    clusterManager = cluster_manager or ClusterManagerAccess.fromArgs(args, environ=environ)
    clusters = [_clusterPayload(row) for row in _readAllClusters()]
    managedStatus, note = _listManaged(clusterManager=clusterManager, clusters=clusters, stderr=stderr, environ=environ)
    clusters.sort(key=lambda cluster: (cluster["provider"], cluster["name"], cluster["clusterUuid"]))
    message = _listMessage(clusters)
    if note:
        message = f"{message}\n{note}"
    return CommandResponse(
        command="clusters list",
        success=True,
        message=message,
        data={"clusters": clusters, "managedClusters": managedStatus},
    )


def _listManaged(
    *,
    clusterManager: ClusterManagerAccess,
    clusters: list[dict[str, Any]],
    stderr: TextIO,
    environ: Mapping[str, str],
) -> tuple[str, str]:
    """Add Cluster Manager's clusters to `clusters`; their status and the note for the message."""
    state = clusterManager.accountState()
    if state.kind == ACCOUNT_NOT_SIGNED_IN:
        return MANAGED_NOT_SIGNED_IN, (
            f"Managed (lumesof) clusters are not listed: {state.reason}. "
            "Run `lumectl auth login --email <you>` to list them."
        )
    if state.kind == ACCOUNT_CREDENTIAL_EXPIRED:
        writeWarning(
            f"Managed (lumesof) clusters are not listed: {state.reason}.", stream=stderr, environ=environ
        )
        return MANAGED_CREDENTIAL_EXPIRED, ""
    try:
        managed = clusterManager.requireClient().listClusters()
    except LumeCliError as exc:
        # A refused credential (`15`, or `11` for a stored session that cannot
        # be used) is the credential's warning; anything else -- no answer, a
        # `5xx`, an answer lumectl cannot use -- is Cluster Manager's.
        if exc.exitCode in (ExitCode.preconditionError, ExitCode.configError):
            writeWarning(
                f"Managed (lumesof) clusters are not listed: the credential for {state.devDomain} "
                f"was refused. {exc.message}",
                stream=stderr,
                environ=environ,
            )
            return MANAGED_CREDENTIAL_EXPIRED, ""
        writeWarning(
            f"Managed (lumesof) clusters are not listed: Cluster Manager is unavailable. {exc.message}",
            stream=stderr,
            environ=environ,
        )
        return MANAGED_UNAVAILABLE, ""
    clusters.extend(_managedPayload(cluster) for cluster in managed)
    return MANAGED_LISTED, ""


def _readAllClusters() -> list[ClusterRow]:
    stateDir = configDir(os.environ)
    # A read never creates the database: a machine with none has no records.
    if not (stateDir / DATABASE_FILE_NAME).exists():
        return []
    with _storeErrors():
        with LocalStateStore.open(stateDir) as store:
            return store.listClusters()


def _clusterPayload(row: ClusterRow) -> dict[str, Any]:
    return {
        "name": row.clusterName,
        "provider": row.provider,
        "clusterUuid": row.clusterUuid,
        "kubeContext": row.kubeContext or "",
        "namespace": row.namespace or "",
        "clusterApiUrl": row.clusterApiUrl or "",
        "shapeName": row.shapeName or "",
        "deployedAt": row.deployedAt,
        "deployCompleted": row.deployedAt is not None,
    }


def _managedPayload(cluster: ManagedCluster) -> dict[str, Any]:
    return {
        "name": cluster.clusterName,
        "provider": PROVIDER_LUMESOF,
        "clusterUuid": cluster.clusterUuid,
        "clusterApiUrl": cluster.clusterApiUrl,
        "shapeName": cluster.shapeName,
        "state": cluster.state,
        # The Cloud Connection the cluster runs on: a teardown can see which clusters a connection still hosts.
        "cloudConnectionId": cluster.cloudConnectionId,
    }


def _listMessage(clusters: list[dict[str, Any]]) -> str:
    if not clusters:
        return "No clusters are recorded on this machine or listed by Cluster Manager."
    lines = [f"Listed {len(clusters)} clusters."]
    for cluster in clusters:
        if cluster["provider"] == PROVIDER_LUMESOF:
            lines.append(
                f"{PROVIDER_LUMESOF}:{cluster['name']} uuid={cluster['clusterUuid']} "
                f"cluster_api_url={cluster['clusterApiUrl'] or '-'} "
                f"shape={cluster['shapeName'] or '-'} state={cluster['state'] or '-'}"
            )
            continue
        deployed = (
            str(cluster["deployedAt"]) if cluster["deployCompleted"] else NEVER_COMPLETED
        )
        lines.append(
            f"{cluster['provider']}:{cluster['name']} uuid={cluster['clusterUuid']} "
            f"context={cluster['kubeContext'] or '-'} "
            f"cluster_api_url={cluster['clusterApiUrl'] or '-'} "
            f"shape={cluster['shapeName'] or '-'} deployed_at={deployed}"
        )
    return "\n".join(lines)


# -- delete -----------------------------------------------------------------


def runClustersDelete(
    args: argparse.Namespace,
    *,
    command_executor_factory: ClusterCommandExecutorFactory = ClusterCommandExecutor,
    stdin: TextIO | None = None,
    stderr: TextIO | None = None,
    environ: Mapping[str, str] | None = None,
    cluster_manager: ClusterManagerAccess | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
) -> CommandResponse:
    """Resolve, confirm `<provider>:<name>`, then delete.

    A direct cluster is torn down and its record removed; a teardown that
    fails keeps the record. A `lumesof` cluster is deleted by Cluster Manager,
    by the id the live list gave it: in the background, or, with `--wait`,
    followed until the operation ends as `clusters create` follows its own (a
    failed one exits `12`, one past `--wait-timeout` `13`; Cluster Manager
    goes on with it either way). Nothing is deleted unless the
    confirmation matches (exit `15` otherwise). A kubeconfig delete prints the
    dedicated-cluster warning on stderr before the confirmation, and asks
    nothing more for it.
    """
    stdin = sys.stdin if stdin is None else stdin
    stderr = sys.stderr if stderr is None else stderr
    environ = os.environ if environ is None else environ
    clusterManager = cluster_manager or ClusterManagerAccess.fromArgs(args, environ=environ)
    record = resolveCluster(
        selector=str(getattr(args, "cluster", "") or ""),
        provider=getattr(args, "provider", None),
        command="clusters delete",
        clusterManager=clusterManager,
        selectorName=CLUSTER_ARGUMENT,
    )
    expected = f"{record.provider}:{record.clusterName}"
    if isinstance(record, ManagedCluster):
        waitTimeout = _deleteWaitTimeout(args)
        _confirm(expected=expected, given=getattr(args, "yolo_confirm", None), stdin=stdin, stderr=stderr)
        return _deleteManaged(
            record,
            clusterManager=clusterManager,
            waitTimeout=waitTimeout if bool(getattr(args, "wait", False)) else None,
            jsonOutput=getattr(args, "output", "text") == "json",
            stderr=stderr,
            sleep=sleep,
            clock=clock,
        )
    writeKubeconfigWarning(provider=record.provider, stream=stderr, environ=environ)
    _confirm(
        expected=expected,
        given=getattr(args, "yolo_confirm", None),
        stdin=stdin,
        stderr=stderr,
    )
    request = _provisionRequestFromRecord(
        record,
        gcloudAccessToken=gcloudAccessTokenForArgs(
            args,
            provider=record.provider,
            purpose=f"lumectl clusters delete of {record.provider}:{record.clusterName}",
        ),
    )
    executor = command_executor_factory()
    try:
        result = executor.runCommand(command="delete", provision_request=request)
    except ValueError as exc:
        raise makeError(
            ErrorType.validation,
            f"The {expected} teardown was refused, so its record is kept: {exc}",
            details=_recordDetails(record),
        ) from exc
    except RuntimeError as exc:
        raise makeError(
            ErrorType.dependency,
            f"The {expected} teardown failed, so its record is kept: {exc}",
            details=_recordDetails(record),
        ) from exc
    with _storeErrors():
        with LocalStateStore.open(configDir(os.environ)) as store:
            store.deleteCluster(record.clusterUuid)
    logger.info(f"Deleted {expected} ({record.clusterUuid}) and removed its record")
    message = (result or "").rstrip("\n") or "Cluster delete completed."
    return CommandResponse(
        command="clusters delete",
        success=True,
        message=f"{message}\nRemoved the record of {expected} ({record.clusterUuid}).",
        data=_recordDetails(record),
    )


def _deleteWaitTimeout(args: argparse.Namespace) -> float:
    """`--wait-timeout`, refused (`10`) before any request when it is not a finite positive number."""
    from lumecode.actgraph.lumectl.clusters.commands import DEFAULT_LUMESOF_WAIT_TIMEOUT_SECONDS

    given = getattr(args, "wait_timeout", None)
    waitTimeout = float(DEFAULT_LUMESOF_WAIT_TIMEOUT_SECONDS if given is None else given)
    if not (math.isfinite(waitTimeout) and waitTimeout > 0):
        raise makeError(
            ErrorType.validation,
            f"--wait-timeout must be a finite positive number of seconds, got {waitTimeout:g}.",
            details={"flag": "--wait-timeout"},
        )
    return waitTimeout


def _deleteManaged(
    cluster: ManagedCluster,
    *,
    clusterManager: ClusterManagerAccess,
    waitTimeout: float | None = None,
    jsonOutput: bool = False,
    stderr: TextIO | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
) -> CommandResponse:
    """Cluster Manager's delete of `cluster`, by its id; with `waitTimeout`, followed to its end."""
    expected = f"{PROVIDER_LUMESOF}:{cluster.clusterName}"
    client = clusterManager.requireClient()
    operationId = client.deleteCluster(cluster.clusterUuid, idempotencyKey=str(uuid.uuid4()))
    logger.debug(f"Cluster Manager accepted the delete of {expected} ({cluster.clusterUuid}): operation {operationId}")
    if waitTimeout is not None:
        # Imported here: `clusters/commands.py` carries the create path's dependencies.
        from lumecode.actgraph.lumectl.clusters.commands import waitForOperation
        from lumecode.actgraph.lumectl.clusters.operation_progress import OperationProgressView, stepsData

        stream = sys.stderr if stderr is None else stderr
        if not jsonOutput:
            stream.write(f"Deleting ActGraph cluster {expected} ({cluster.clusterUuid})...\n")
            stream.flush()
        progress = OperationProgressView(stream=stream, animate=isTty(stream) and not jsonOutput, sleep=sleep)
        try:
            operation = waitForOperation(
                client=client,
                operationId=operationId,
                described=expected,
                waitTimeout=waitTimeout,
                clock=clock,
                progress=progress,
                verb="delete",
            )
        finally:
            progress.close()
        return CommandResponse(
            command="clusters delete",
            success=True,
            message=f"Deleted ActGraph cluster {expected} ({cluster.clusterUuid}).",
            data={
                "name": cluster.clusterName,
                "provider": PROVIDER_LUMESOF,
                "clusterUuid": cluster.clusterUuid,
                "operation_id": operationId,
                "operation_status": operation.status,
                "operation_steps": stepsData(operation),
            },
        )
    return CommandResponse(
        command="clusters delete",
        success=True,
        message=(
            f"Deleting ActGraph cluster {expected} ({cluster.clusterUuid}) in the background; it usually "
            f"takes a few minutes. Operation: {operationId}. `lumectl clusters list` shows its state."
        ),
        data={
            "name": cluster.clusterName,
            "provider": PROVIDER_LUMESOF,
            "clusterUuid": cluster.clusterUuid,
            "operationId": operationId,
        },
    )


def _confirm(*, expected: str, given: str | None, stdin: TextIO, stderr: TextIO) -> None:
    """Require `expected`: as `--yolo-confirm` when given, else typed on a TTY."""
    if given is not None:
        if given.strip() != expected:
            raise makeError(
                ErrorType.precondition,
                f"{CONFIRM_FLAG} {given!r} does not match {expected!r}; nothing was deleted.",
                details={"expected": expected, "confirm": given},
            )
        return
    if not _isTty(stdin):
        raise makeError(
            ErrorType.precondition,
            f"Deleting {expected} needs confirmation, and there is no terminal to type it "
            f"on: pass {CONFIRM_FLAG} {expected}. Nothing was deleted.",
            details={"expected": expected, "flag": CONFIRM_FLAG},
        )
    stderr.write(f"Type {expected} to delete this cluster: ")
    stderr.flush()
    typed = stdin.readline().strip()
    if typed != expected:
        raise makeError(
            ErrorType.precondition,
            f"{typed!r} does not match {expected!r}; nothing was deleted.",
            details={"expected": expected},
        )


def _isTty(stream: TextIO) -> bool:
    return isTty(stream)


def _provisionRequestFromRecord(record: ClusterRow, *, gcloudAccessToken: str) -> ProvisionRequest:
    """The provision request `create` recorded, with this call's credential.

    A record with no provision inputs (one a deploy wrote with no `create` before it, which
    provisioned nothing) is torn down from its provider, name, context and
    namespace.

    The provision inputs hold `--namespace` as typed, so a `create` that left
    it out recorded an empty one, which the provider resolves to its default
    today -- not necessarily the default it resolved when the cluster was
    created. The namespace the deploy actually rendered into is in the
    record's deploy inputs, and an empty recorded namespace is replaced by it,
    so the teardown deletes the namespace the cluster lives in.

    Raises:
        LumeCliError: (`config.error`) when the recorded inputs are not a
            provision request this lumectl can rebuild.
    """
    inputs: Mapping[str, Any] = record.provisionInputs or {
        "provider_id": record.provider,
        "cluster_name": record.clusterName,
        "kube_context": record.kubeContext or "",
        "namespace": record.namespace or "",
    }
    unknown = sorted(set(inputs) - set(_PROVISION_REQUEST_FIELDS) - RETIRED_RECORDED_INPUT_FIELDS)
    if unknown:
        raise makeError(
            ErrorType.config,
            f"The record of {record.provider}:{record.clusterName} holds provision inputs "
            f"this lumectl does not know ({', '.join(unknown)}); nothing was deleted.",
            details={**_recordDetails(record), "unknownInputs": unknown},
        )
    fields = {
        name: _fromJson(name, value)
        for name, value in inputs.items()
        if name not in RETIRED_RECORDED_INPUT_FIELDS
    }
    if fields.get("provider_id") != record.provider:
        raise makeError(
            ErrorType.config,
            f"The record of {record.provider}:{record.clusterName} holds provision inputs "
            f"for provider {fields.get('provider_id')!r}; nothing was deleted.",
            details=_recordDetails(record),
        )
    if not fields.get("namespace"):
        deployedNamespace = (record.deployInputs or {}).get("namespace")
        if isinstance(deployedNamespace, str) and deployedNamespace:
            fields["namespace"] = deployedNamespace
    fields["gcloud_access_token"] = gcloudAccessToken
    return ProvisionRequest(**fields)


def _fromJson(name: str, value: Any) -> Any:
    """A recorded value as its `ProvisionRequest` field holds it: JSON lists back to tuples."""
    if isinstance(value, list) and "tuple" in str(_PROVISION_REQUEST_FIELDS[name].type):
        return tuple(tuple(item) if isinstance(item, list) else item for item in value)
    return value


def _recordDetails(record: ClusterRow) -> dict[str, str]:
    return {
        "name": record.clusterName,
        "provider": record.provider,
        "clusterUuid": record.clusterUuid,
    }


@contextlib.contextmanager
def _storeErrors() -> Iterator[None]:
    """Map the local state's errors to lumectl's exit codes."""
    try:
        yield
    except LocalStateBusyError as exc:
        raise makeError(ErrorType.dependency, str(exc)) from exc
    except LocalStateError as exc:
        raise makeError(ErrorType.config, str(exc)) from exc


def addClustersListParser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser(
        "list",
        help=(
            "List the direct clusters recorded on this machine and, when signed in, "
            "Cluster Manager's (lumesof) clusters."
        ),
    )
    parser.set_defaults(runCommand=runClustersList, commandPath="clusters list")


def addClustersDeleteParser(
    subparsers: argparse._SubParsersAction,
    *,
    add_gcloud_access_token_flag: Callable[..., None],
) -> None:
    parser = subparsers.add_parser(
        "delete",
        help=(
            "Tear down a recorded direct cluster and remove its record, or have Cluster "
            "Manager delete a lumesof cluster, after confirming <provider>:<name>."
        ),
    )
    parser.add_argument("cluster", metavar=CLUSTER_ARGUMENT, help=CLUSTER_ARGUMENT_HELP)
    parser.add_argument(
        "--provider",
        dest="provider",
        default=None,
        help=f"Narrows {CLUSTER_ARGUMENT} to one provider's clusters: {', '.join(RESOLVABLE_PROVIDERS)}.",
    )
    parser.add_argument(
        CONFIRM_FLAG,
        dest="yolo_confirm",
        default=None,
        metavar="<provider>:<name>",
        help=(
            "Delete without the interactive prompt, for scripts and tests: the value must be "
            "<provider>:<name>. The name says it: not meant for production use."
        ),
    )
    parser.add_argument(
        "--wait",
        dest="wait",
        action="store_true",
        help=(
            "Follow Cluster Manager's delete operation until it ends, as `clusters create` does; "
            "a failed delete exits non-zero. --provider lumesof only: a direct cluster's "
            "teardown always runs to its end."
        ),
    )
    parser.add_argument(
        "--wait-timeout",
        dest="wait_timeout",
        type=float,
        default=None,
        metavar="<seconds>",
        help=(
            "With --wait, how long to follow the delete; default 3600. Cluster Manager goes on "
            "with it after."
        ),
    )
    add_gcloud_access_token_flag(parser=parser)
    parser.set_defaults(runCommand=runClustersDelete, commandPath="clusters delete")
