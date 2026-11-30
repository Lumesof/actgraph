from __future__ import annotations

import argparse
import dataclasses
from collections.abc import Mapping
import logging
import math
import os
from pathlib import Path
import sys
import time
from typing import Callable, TextIO
import uuid

from lumecode.iam.common.token_env import TokenEnv, readTokenEnv
from lumecode.actgraph.cluster.cluster_command_library import (
    CLUSTER_PROVIDERS,
    KUBERNETES_RENDER_CONFIG_KEYS,
    ClusterCommandExecutor,
    RecordedDeployInputsError,
    buildDeployRequest,
    buildProvisionRequest,
    buildRedeployRequest,
    provisionInputsFromRequest,
    resolveImageSelection,
)
from lumecode.actgraph.cluster.cluster_shape import (
    DEFAULT_SHAPE_NAME,
    ClusterShape,
    ShapeError,
    canonicalDocument,
    loadBuiltinShape,
    loadShapeDocument,
    shapeHash,
)
from lumecode.actgraph.cluster.deploy_orchestration import deployInputsFromRequest
from lumecode.actgraph.cluster.kubernetes_executor_provisioning import (
    EXECUTOR_TYPE_KUBERNETES,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    DEFAULT_SERVICE_IDENTITY_AUTHORITY,
    SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    validateImageOverrides,
)
from lumecode.actgraph.cluster.models import (
    CLUSTER_API_LOCAL_PORT,
    DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
    ClusterRuntimeContext,
    DeployRequest,
    ProvisionRequest,
)
from lumecode.actgraph.cluster.shape_adjustments import (
    SUPPRESS_COMPATIBILITY_WARNINGS_FLAG,
    ShapeAdjustment,
    adjustShapeForProvider,
    formatAdjustments,
)
from lumecode.actgraph.local_state.local_state import (
    ClusterNameConflictError,
    ClusterRow,
    LocalStateBusyError,
    LocalStateError,
    LocalStateStore,
    ShapeRow,
    canonicalClusterUuid,
    configDir,
)
from lumecode.actgraph.lumectl.clusters.kubeconfig_warning import (
    isTty,
    writeKubeconfigWarning,
)
from lumecode.actgraph.lumectl.clusters.operation_progress import OperationProgressView, stepsData
from lumecode.actgraph.lumectl.core.cluster_manager_client import (
    PROVIDER_LUMESOF,
    ClusterManagerAccess,
    ClusterManagerClient,
    Operation,
)
from lumecode.actgraph.lumectl.core.cluster_resolution import (
    CLUSTER_ARGUMENT,
    LIST_COMMAND,
    resolveDirectCluster,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.google_access_token import gcloudAccessTokenForArgs
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig

logger = logging.getLogger(__name__)

#: `clusters create --provider` choices: the direct providers and `lumesof`,
#: whose create is Cluster Manager's (`PROVIDER_LUMESOF`).
CREATE_PROVIDERS = (*CLUSTER_PROVIDERS, PROVIDER_LUMESOF)
#: The `create` flags, by argparse destination, `--provider lumesof` takes;
#: every other `create` flag is a direct provider's, refused beside it.
#: `region` is Cluster Manager's `cluster_spec.region`, which it requires.
LUMESOF_CREATE_DESTINATIONS = frozenset(
    {"provider", "connection", "cluster_name", "shape", "region", "no_wait", "wait_timeout"}
)
#: The `create` flags only `--provider lumesof` takes, refused beside a direct provider.
LUMESOF_ONLY_CREATE_DESTINATIONS = frozenset({"connection", "no_wait", "wait_timeout"})
#: Set on the `create` parser's defaults: each flag's option string, by
#: destination, and the destinations of the flags given on the command line
#: (`clusters/parsers.py`), so a flag given beside a provider that does not
#: take it is refused rather than ignored, even at its default value.
CREATE_FLAG_OPTIONS_KEY = "create_flag_options"
CREATE_FLAGS_GIVEN_KEY = "create_flags_given"
#: How long `create --provider lumesof` waits for Cluster Manager's operation
#: by default, and how often it asks: a GKE create and the ActGraph deploy
#: that follows it take tens of minutes.
DEFAULT_LUMESOF_WAIT_TIMEOUT_SECONDS = 3600
LUMESOF_POLL_INTERVAL_SECONDS = 10.0
# How long a lumesof create may take, as the user is told when it starts.
_CREATE_DURATION_HINT = "up to 30 minutes"
_OPERATION_SUCCEEDED = "SUCCEEDED"
_OPERATION_TERMINAL_FAILURES = frozenset({"FAILED", "CANCELLED"})
REDEPLOY_COMMAND = "lumectl clusters redeploy"
#: The metavar of `clusters create`'s optional name positional (`clusters/parsers.py`).
CREATE_NAME_ARGUMENT = "NAME"
DELETE_COMMAND = "lumectl clusters delete"

ClusterCommandExecutorFactory = Callable[[], object]


def securityControllerTokenEnv(
    args: argparse.Namespace, *, environ: Mapping[str, str]
) -> TokenEnv | None:
    """The token environment a `--service-identity-authority=lumesof` deploy
    renders for the Security Controller: SIM's and CTS's issuers and the
    ordinary, identity and `services` audiences, read from this process's
    environment by their unified design §4.5 names through `readTokenEnv`, each
    required (Security Controller design §8.6, "Token configuration"). None in
    `fake` mode, where the deploy renders the fake set. Raises `TokenEnvError`,
    a `ValueError`, naming every variable at fault."""
    authority = str(
        getattr(args, "service_identity_authority", DEFAULT_SERVICE_IDENTITY_AUTHORITY)
    ).strip()
    if authority != SERVICE_IDENTITY_AUTHORITY_LUMESOF:
        return None
    return readTokenEnv(
        environ,
        simIssuer=True,
        ctsIssuer=True,
        ordinary=True,
        identity=True,
        services=True,
    )


def deployRequestFromArgs(
    *,
    args: argparse.Namespace,
    shape: ClusterShape | None = None,
    runtime_context: ClusterRuntimeContext | None = None,
) -> DeployRequest:
    """The deploy request `create` runs, from its flags and the provider's runtime context.

    `shape` is the one `create` loaded from `--shape`; without one the
    `--shape` on `args` is loaded here.
    """
    if shape is None:
        shape = loadShapeFromArgs(args)
    deployConfig = {
        "project_id": str(getattr(args, "project_id", "")),
        "region": str(getattr(args, "region", "")),
        "network_name": str(getattr(args, "network_name", "")),
        "subnetwork_name": str(getattr(args, "subnetwork_name", "")),
    }
    # Kubernetes operator executor rendering options. They travel in `config`
    # because nothing between here and materialization interprets them.
    for configKey in KUBERNETES_RENDER_CONFIG_KEYS:
        deployConfig[configKey] = str(getattr(args, configKey, ""))
    return buildDeployRequest(
        provider_id=str(getattr(args, "provider", "")),
        kube_context=str(getattr(args, "context", "")),
        namespace=str(getattr(args, "namespace", "")),
        public_host=str(getattr(args, "public_host", "")),
        external_hosts=tuple(str(host) for host in getattr(args, "external_hosts", ()) or ()),
        internal_hosts=tuple(str(host) for host in getattr(args, "internal_hosts", ()) or ()),
        executor_type=EXECUTOR_TYPE_KUBERNETES,
        shape=shape,
        image_tag=str(getattr(args, "image_tag", "")),
        cluster_id=str(getattr(args, "cluster_id", "") or ""),
        cluster_name=str(getattr(args, "cluster_name", "")),
        # Not coerced to str: `None` means the flag was not given, and the
        # request builder resolves the provider's own default from that.
        oci_registry_type=getattr(args, "oci_registry_type", None),
        oci_registry_lore_host=str(getattr(args, "oci_registry_lore_host", "")),
        build=bool(getattr(args, "build", False)),
        release=str(getattr(args, "release", "")),
        image=list(getattr(args, "image", None) or []),
        no_pin=bool(getattr(args, "no_pin", False)),
        clean=bool(getattr(args, "clean", False)),
        max_parallelism=str(getattr(args, "max_parallelism", "4")),
        log_level=str(getattr(args, "log_level", "INFO")),
        substrate_disk_type=str(getattr(args, "substrate_disk_type", "balanced")),
        substrate_disk_size=str(getattr(args, "substrate_disk_size", "20Gi")),
        substrate_fsync=bool(getattr(args, "substrate_fsync", False)),
        substrate_max_delivery_attempts=int(
            getattr(
                args,
                "substrate_max_delivery_attempts",
                DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
            )
        ),
        storage_class=str(getattr(args, "storage_class", "")),
        pod_cidr=str(getattr(args, "pod_cidr", "")),
        service_cidr=str(getattr(args, "service_cidr", "")),
        ephemeral_substrate=bool(getattr(args, "ephemeral_substrate", False)),
        allow_no_egress=bool(getattr(args, "allow_no_egress", False)),
        topology_region=str(getattr(args, "topology_region", "")),
        require_tls=getattr(args, "require_tls", None),
        gcloud_access_token=gcloudAccessTokenForArgs(
            args,
            provider=str(getattr(args, "provider", "") or ""),
            purpose=f"lumectl {getattr(args, 'commandPath', 'clusters')} --provider=gke",
        ),
        security_controller_bootstrap_token_file=str(
            getattr(args, "security_controller_bootstrap_token_file", "")
        ),
        security_controller_cluster_secret_file=str(
            getattr(args, "security_controller_cluster_secret_file", "")
        ),
        sim_api_base_url=str(getattr(args, "sim_api_base_url", "")),
        # Read by `runClustersCreate` before anything is provisioned
        # (`securityControllerTokenEnv`); None in `fake` mode.
        token_env=getattr(args, "token_env", None),
        service_identity_authority=str(
            getattr(args, "service_identity_authority", DEFAULT_SERVICE_IDENTITY_AUTHORITY)
        ),
        organization_id=str(getattr(args, "organization_id", "")),
        cluster_default_workload_identity=str(
            getattr(args, "cluster_default_workload_identity", "")
        ),
        sim_anchors_file=str(getattr(args, "sim_anchors_file", "")),
        cts_base_url=str(getattr(args, "cts_base_url", "")),
        config=deployConfig,
        runtime_context=runtime_context,
    )


def provisionRequestFromArgs(
    *,
    args: argparse.Namespace,
    shape: ClusterShape | None = None,
) -> ProvisionRequest:
    """Build the provision request the cluster commands share.

    `shape` is the one `create` loaded from `--shape` and adjusted for the
    provider; without one the `--shape` on `args` (the default `test` on a
    command that has none) is loaded here.
    """
    if shape is None:
        shape = loadShapeFromArgs(args)
    request = buildProvisionRequest(
        kubernetes_render_options={
            configKey: str(getattr(args, configKey, ""))
            for configKey in KUBERNETES_RENDER_CONFIG_KEYS
        },
        provider_id=str(args.provider),
        cluster_name=str(getattr(args, "cluster_name", "")),
        namespace=str(getattr(args, "namespace", "")),
        kube_context=str(getattr(args, "context", "")),
        public_host=str(getattr(args, "public_host", "")),
        executor_type=EXECUTOR_TYPE_KUBERNETES,
        shape=shape,
        # See the deploy builder's copy: `None` means the flag was not given.
        oci_registry_type=getattr(args, "oci_registry_type", None),
        image_tag=str(getattr(args, "image_tag", "")),
        build=bool(getattr(args, "build", False)),
        release=str(getattr(args, "release", "")),
        image=list(getattr(args, "image", None) or []),
        no_pin=bool(getattr(args, "no_pin", False)),
        clean=bool(getattr(args, "clean", False)),
        storage_class=str(getattr(args, "storage_class", "")),
        pod_cidr=str(getattr(args, "pod_cidr", "")),
        service_cidr=str(getattr(args, "service_cidr", "")),
        ephemeral_substrate=bool(getattr(args, "ephemeral_substrate", False)),
        allow_no_egress=bool(getattr(args, "allow_no_egress", False)),
        insecure_registries=tuple(getattr(args, "insecure_registries", None) or ()),
        minikube_docker_network=str(getattr(args, "minikube_docker_network", "")),
        project_id=str(getattr(args, "project_id", "")),
        zone=str(getattr(args, "zone", "")),
        region=str(getattr(args, "region", "")),
        firewall_rule_name=str(getattr(args, "firewall_rule_name", "")),
        network_name=str(getattr(args, "network_name", "")),
        subnetwork_name=str(getattr(args, "subnetwork_name", "")),
        topology_region=str(getattr(args, "topology_region", "")),
    )
    # The token is looked up only after buildProvisionRequest has accepted the
    # flags, so a rejected flag never first asks gcloud for credentials.
    return dataclasses.replace(
        request,
        gcloud_access_token=gcloudAccessTokenForArgs(
            args,
            provider=str(getattr(args, "provider", "") or ""),
            purpose=f"lumectl {getattr(args, 'commandPath', 'clusters')} --provider=gke",
        ),
    )


def loadShapeFromArgs(args: argparse.Namespace) -> ClusterShape:
    """The built-in shape `--shape` names; `test` when it names none.

    Raises:
        ShapeError: (a `ValueError`, exit `10`) the name is not a built-in shape.
    """
    name = str(getattr(args, "shape", "") or "").strip() or DEFAULT_SHAPE_NAME
    return loadBuiltinShape(name)


def runClustersPrintLaunchCommand(
    args: argparse.Namespace,
    *,
    command_executor_factory: ClusterCommandExecutorFactory = ClusterCommandExecutor,
) -> CommandResponse:
    return _runProvisioningCommand(
        args=args,
        command="print-launch-command",
        command_executor_factory=command_executor_factory,
    )


def runClustersReconcileHostRouting(
    args: argparse.Namespace,
    *,
    command_executor_factory: ClusterCommandExecutorFactory = ClusterCommandExecutor,
) -> CommandResponse:
    return _runProvisioningCommand(
        args=args,
        command="reconcile-host-routing",
        command_executor_factory=command_executor_factory,
    )


def _runProvisioningCommand(
    *,
    args: argparse.Namespace,
    command: str,
    command_executor_factory: ClusterCommandExecutorFactory,
) -> CommandResponse:
    """`print-launch-command` and `reconcile-host-routing`: provider calls that record nothing."""
    with _CommandErrors():
        provisionRequest = provisionRequestFromArgs(args=args)
        result = command_executor_factory().runCommand(
            command=command, provision_request=provisionRequest
        )
    return CommandResponse(
        command=f"clusters {command}",
        success=True,
        message=_normalizeCommandMessage(command=command, result=result),
        data={"provider": getattr(args, "provider", "")},
    )


# -- create -----------------------------------------------------------------


def runClustersCreate(
    args: argparse.Namespace,
    *,
    command_executor_factory: ClusterCommandExecutorFactory = ClusterCommandExecutor,
    stdin: TextIO | None = None,
    stderr: TextIO | None = None,
    environ: Mapping[str, str] | None = None,
    cluster_manager: ClusterManagerAccess | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> CommandResponse:
    """Provision and deploy (local, gke) or deploy onto the target (kubeconfig), and record it.

    `--provider lumesof` is Cluster Manager's create instead (`_createLumesof`):
    nothing is provisioned or recorded here.

    A kubeconfig create prints the dedicated-cluster warning on stderr first.
    The shape is adjusted for the provider (CLUSTER_SHAPES_DESIGN.md section
    8.1) before anything is provisioned or recorded: the adjustments are
    listed on stderr and confirmed on a terminal, `--suppress-compatibility-
    warnings` skips only the confirmation, declining exits `15`, and with no
    terminal and no flag the create exits `15` naming the flag. The adjusted
    document is the one deployed and stored.

    The cluster's UUID is generated here (uuid4). Its name is the `NAME`
    argument, else `--context`, else the kube context the provider
    resolved; a name that parses as a UUID exits `10`, and a (name, provider)
    already recorded exits `15` naming `redeploy` and `delete` -- before
    anything is provisioned when the flags name it, and before the deploy
    starts when only the provider can (lumectl design, *Local state*,
    Cluster name). The row is inserted once the provider has answered, before
    the deploy's first kubectl call, so a create that fails partway stays
    visible in `clusters list` (Row before token).
    """
    stdin = sys.stdin if stdin is None else stdin
    stderr = sys.stderr if stderr is None else stderr
    environ = os.environ if environ is None else environ
    provider = str(getattr(args, "provider", "") or "")
    _refuseClusterIdFlag(args=args, command="create")
    if provider == PROVIDER_LUMESOF:
        return _createLumesof(
            args,
            clusterManager=cluster_manager or ClusterManagerAccess.fromArgs(args, environ=environ),
            sleep=sleep,
            clock=clock,
            stderr=stderr,
        )
    _refuseFlagsOutside(
        args=args,
        allowed=lambda destination: destination not in LUMESOF_ONLY_CREATE_DESTINATIONS,
        provider=provider,
    )
    writeKubeconfigWarning(provider=provider, stream=stderr, environ=environ)
    clusterUuid = str(uuid.uuid4())
    with _CommandErrors():
        # Before anything is provisioned: a `lumesof`-mode deploy missing a
        # token variable stops here, naming it.
        tokenEnv = securityControllerTokenEnv(args, environ=environ)
    args = argparse.Namespace(
        **{**vars(args), "cluster_id": clusterUuid, "token_env": tokenEnv}
    )
    flagName = _nameFromFlags(args)
    with _CommandErrors():
        stateDir = configDir(os.environ)
        if flagName:
            _refuseUuidName(flagName)
            _refuseRecordedName(stateDir=stateDir, name=flagName, provider=provider)
        # Loaded and adjusted for the provider before anything is provisioned
        # or recorded: an unknown name exits `10` (CLUSTER_SHAPES_DESIGN.md
        # section 4.4), and adjustments are confirmed (section 8.1).
        adjustment = adjustShapeForProvider(providerId=provider, shape=loadShapeFromArgs(args))
        _confirmAdjustments(
            adjustment=adjustment,
            suppress=bool(getattr(args, "suppress_compatibility_warnings", False)),
            stdin=stdin,
            stderr=stderr,
        )
        shape = adjustment.adjusted
        _validateCreateImages(args=args, provider=provider, shape=shape)
        provisionRequest = provisionRequestFromArgs(args=args, shape=shape)
        executor = command_executor_factory()
        executor.runCommand(
            command="create",
            provision_request=provisionRequest,
            runtime_context_deploy_request_factory=lambda runtimeContext: _recordCreatedCluster(
                deployRequest=deployRequestFromArgs(
                    args=args, shape=shape, runtime_context=runtimeContext
                ),
                provisionRequest=provisionRequest,
                name=flagName,
                stateDir=stateDir,
            ),
        )
    return CommandResponse(
        command="clusters create",
        success=True,
        message=f"Cluster create completed.\nCluster UUID: {clusterUuid}",
        # The UUID the jobs commands reach the cluster by, with its name
        # through `--cluster`.
        data={"provider": provider, "cluster_uuid": clusterUuid},
    )


def _validateCreateImages(*, args: argparse.Namespace, provider: str, shape: ClusterShape) -> None:
    """Refuse the create's image flags before anything is provisioned or recorded.

    The deploy refuses a malformed `--image` / `--executor-sidecar-image`
    value, or an override no role of the shape takes, but it runs only after
    provisioning, so a create would otherwise build a cluster it then cannot
    deploy. The selection is the deploy's own (`resolveImageSelection`), its
    tag warnings left to the deploy that prints them.
    """
    selection = resolveImageSelection(
        provider_id=provider,
        build=bool(getattr(args, "build", False)),
        image_tag=str(getattr(args, "image_tag", "")),
        release=str(getattr(args, "release", "")),
        image=list(getattr(args, "image", None) or []),
        no_pin=bool(getattr(args, "no_pin", False)),
        executor_sidecar_image=str(getattr(args, "executor_sidecar_image", "")),
        warn=lambda message: None,
    )
    validateImageOverrides(
        shape=shape,
        image_overrides=selection.image_overrides,
        executor_sidecar_image=str(getattr(args, "executor_sidecar_image", "")),
    )


def _createLumesof(
    args: argparse.Namespace,
    *,
    clusterManager: ClusterManagerAccess,
    sleep: Callable[[float], None],
    clock: Callable[[], float],
    stderr: TextIO,
) -> CommandResponse:
    """Cluster Manager's create on the Cloud Connection `--connection`, never recorded locally.

    Refused before any request (exit `10`): a direct provider's flag, no
    `--connection` or one that is not a UUID, no `NAME` argument or one that
    parses as a UUID. No usable account exits `15` with the sign-in
    instruction. `--shape` goes to `CreateCluster` as given (Cluster Manager
    owns the names and refuses an unknown one, exit `10`), and `--region` as
    its `cluster_spec.region`. Then, unless `--no-wait`, the operation is
    polled until it ends or `--wait-timeout` passes (exit `13`, the operation
    still Cluster Manager's to finish); a failed one exits `12`. Its steps are
    shown on stderr as they happen (`operation_progress`): a spinner on a
    terminal, one line per transition off one or with `--output json`, whose
    data then carries the final steps (`operation_steps`).
    """
    _refuseFlagsOutside(
        args=args,
        allowed=lambda destination: destination in LUMESOF_CREATE_DESTINATIONS,
        provider=PROVIDER_LUMESOF,
    )
    connectionId = _requireConnectionUuid(str(getattr(args, "connection", "") or ""))
    clusterName = str(getattr(args, "cluster_name", "") or "").strip()
    if not clusterName:
        raise makeError(
            ErrorType.validation,
            "clusters create --provider lumesof needs the cluster's name as its argument, "
            "`lumectl clusters create <name> --provider lumesof`: the name Cluster Manager "
            f"gives the cluster, which the other clusters commands' {CLUSTER_ARGUMENT} and the "
            "jobs commands' --cluster then reach it by.",
            details={"argument": CREATE_NAME_ARGUMENT},
        )
    _refuseUuidName(clusterName)
    shape = str(getattr(args, "shape", "") or "").strip() or DEFAULT_SHAPE_NAME
    region = str(getattr(args, "region", "") or "").strip()
    waitTimeout = float(getattr(args, "wait_timeout", DEFAULT_LUMESOF_WAIT_TIMEOUT_SECONDS))
    # NaN would never reach its deadline, and an infinite wait is not a timeout.
    if not (math.isfinite(waitTimeout) and waitTimeout > 0):
        raise makeError(
            ErrorType.validation,
            f"--wait-timeout must be a finite positive number of seconds, got {waitTimeout:g}.",
            details={"flag": "--wait-timeout"},
        )
    described = f"{PROVIDER_LUMESOF}:{clusterName}"
    client = clusterManager.requireClient()
    operationId = client.createCluster(
        connectionId=connectionId,
        clusterName=clusterName,
        region=region,
        shape=shape,
        idempotencyKey=str(uuid.uuid4()),
    )
    logger.debug(f"Cluster Manager accepted the create of {described}: operation {operationId}")
    data = {
        "provider": PROVIDER_LUMESOF,
        "cluster_name": clusterName,
        "cloud_connection_id": connectionId,
        "shape": shape,
        "operation_id": operationId,
    }
    if bool(getattr(args, "no_wait", False)):
        return CommandResponse(
            command="clusters create",
            success=True,
            message=(
                f"Creating ActGraph cluster {described} (shape {shape}) in the background; it may take "
                f"{_CREATE_DURATION_HINT}. Operation: {operationId}. `{LIST_COMMAND}` shows its state."
            ),
            data={**data, "operation_status": None},
        )
    jsonOutput = getattr(args, "output", "text") == "json"
    if not jsonOutput:
        # What the wait is for, before its steps: the JSON output's stderr carries the steps alone.
        stderr.write(
            f"Creating ActGraph cluster {described} (shape {shape}). This may take {_CREATE_DURATION_HINT}...\n"
        )
        stderr.flush()
    progress = OperationProgressView(
        stream=stderr,
        animate=isTty(stderr) and not jsonOutput,
        sleep=sleep,
    )
    try:
        operation = waitForOperation(
            client=client,
            operationId=operationId,
            described=described,
            waitTimeout=waitTimeout,
            clock=clock,
            progress=progress,
        )
    finally:
        progress.close()
    status = operation.status
    data = {**data, "operation_steps": stepsData(operation)}
    created = _findCreated(client=client, clusterName=clusterName, connectionId=connectionId)
    lines = [f"Created ActGraph cluster {described} (shape {shape})."]
    if created is not None:
        lines.append(f"Cluster UUID: {created.clusterUuid}")
        lines.append(f"Cluster API URL: {created.clusterApiUrl or 'none (the cluster is private or not reachable)'}")
        data = {**data, "cluster_uuid": created.clusterUuid, "cluster_api_url": created.clusterApiUrl}
    else:
        lines.append(
            f"The cluster's UUID could not be read back from Cluster Manager; `{LIST_COMMAND}` shows it."
        )
    return CommandResponse(
        command="clusters create",
        success=True,
        message="\n".join(lines),
        data={**data, "operation_status": status},
    )


def waitForOperation(
    *,
    client: ClusterManagerClient,
    operationId: str,
    described: str,
    waitTimeout: float,
    clock: Callable[[], float],
    progress: OperationProgressView,
    verb: str = "create",
    stateHint: str | None = None,
) -> Operation:
    """Poll the operation until it succeeds (the operation), fails (`12`) or `waitTimeout` passes (`13`).

    Each answer's steps go to `progress`, which also waits out the interval
    between polls. A failure's and a timeout's details carry the last steps
    read (`operation_steps`).

    A poll that fails as a dependency (`12`: a `5xx`, no answer, a body
    lumectl cannot use) is logged at debug and retried on the next poll: one rolling
    revision or cold start does not end an hour's wait. Past the deadline the
    wait exits `13` naming the last such error. Any other poll failure
    (`15`, `10`, `11`) exits at once.

    Every error after the `verb` (create, delete, attach, detach) was
    accepted names the operation, which Cluster Manager goes on running
    whatever lumectl does, and ends with `stateHint`: the command that shows
    its outcome, `lumectl clusters list` for a create or delete when not given.
    """
    stateHint = stateHint or f"`{LIST_COMMAND}` shows the cluster's state."
    details = {"provider": PROVIDER_LUMESOF, "operation_id": operationId}
    deadline = clock() + waitTimeout
    while True:
        try:
            operation = client.getOperation(operationId)
        except LumeCliError as exc:
            if exc.exitCode != ExitCode.dependencyError:
                raise _unfollowedError(
                    exc, described=described, operationId=operationId, details=details, verb=verb,
                    stateHint=stateHint,
                ) from None
            remaining = deadline - clock()
            if remaining <= 0:
                raise makeError(
                    ErrorType.timeout,
                    f"Cluster Manager's {verb} of {described} (operation {operationId}) could not be "
                    f"followed to its end within {waitTimeout:g} seconds; the last poll failed: "
                    f"{exc.message} Cluster Manager goes on with it; {stateHint}",
                    details={**(exc.details or {}), **details},
                ) from None
            # Debug, as the per-poll record below: lumectl logs INFO to the
            # stderr the progress view's spinner line holds open.
            logger.debug(
                f"Polling operation {operationId} for {described} failed; polling again "
                f"({remaining:g} seconds left): {exc.message}"
            )
            progress.wait(min(LUMESOF_POLL_INTERVAL_SECONDS, remaining))
            continue
        logger.debug(
            f"Operation {operationId} for {described}: {operation.status} at {operation.currentStep or 'no step'}"
        )
        progress.update(operation)
        if operation.status == _OPERATION_SUCCEEDED:
            return operation
        if operation.status in _OPERATION_TERMINAL_FAILURES:
            failure = f": {operation.errorText}" if operation.errorText else ""
            raise makeError(
                ErrorType.dependency,
                f"Cluster Manager's {verb} of {described} ended {operation.status} "
                f"(operation {operationId}){failure}.",
                details={**details, "operation_status": operation.status, "operation_steps": stepsData(operation)},
            )
        remaining = deadline - clock()
        if remaining <= 0:
            raise makeError(
                ErrorType.timeout,
                f"Cluster Manager's {verb} of {described} (operation {operationId}) is still "
                f"{operation.status} after {waitTimeout:g} seconds. Cluster Manager goes on with "
                f"it; {stateHint}",
                details={**details, "operation_status": operation.status, "operation_steps": stepsData(operation)},
            )
        progress.wait(min(LUMESOF_POLL_INTERVAL_SECONDS, remaining))


def _unfollowedError(
    exc: LumeCliError,
    *,
    described: str,
    operationId: str,
    details: Mapping[str, object],
    verb: str = "create",
    stateHint: str | None = None,
) -> LumeCliError:
    """`exc` with its exit, its message naming the accepted operation."""
    stateHint = stateHint or f"`{LIST_COMMAND}` shows the cluster's state."
    if verb in ("create", "delete"):
        doing = f"{'deleting' if verb == 'delete' else 'creating'} ActGraph cluster {described}"
    else:
        # An image pull connection's attach or detach (`clusters/pull_connections.py`).
        doing = f"running the {verb} of {described}"
    return LumeCliError(
        code=exc.code,
        exitCode=exc.exitCode,
        message=(
            f"Cluster Manager is {doing} (operation {operationId}), "
            f"but lumectl could not follow it: {exc.message} {stateHint}"
        ),
        details={**(exc.details or {}), **details},
    )


def _findCreated(*, client: ClusterManagerClient, clusterName: str, connectionId: str):
    """The created cluster in the live list (its name on its connection), or None when it cannot be read."""
    try:
        clusters = client.listClusters()
    except LumeCliError as exc:
        logger.info(f"The created cluster's id could not be read back: {exc.message}")
        return None
    for cluster in clusters:
        if cluster.clusterName == clusterName and cluster.cloudConnectionId == connectionId:
            return cluster
    return None


def _requireConnectionUuid(text: str) -> str:
    """`--connection` as a canonical UUID; exit `10` when absent or not a UUID."""
    text = text.strip()
    if not text:
        raise makeError(
            ErrorType.validation,
            "clusters create --provider lumesof needs --connection <uuid>: the Kubernetes-capable "
            "Cloud Connection Cluster Manager creates the cluster on. `lumectl connections list` "
            "shows each connection's id.",
            details={"flag": "--connection"},
        )
    try:
        return canonicalClusterUuid(text)
    except ValueError:
        pass
    raise makeError(
        ErrorType.validation,
        f"--connection takes the Cloud Connection's UUID, got {text!r}. "
        "`lumectl connections list` shows each connection's id.",
        details={"flag": "--connection", "value": text},
    )


def _refuseFlagsOutside(
    *, args: argparse.Namespace, allowed: Callable[[str], bool], provider: str
) -> None:
    """Exit `10` naming each `create` flag given that `--provider <provider>` does not take.

    A flag counts as given when it is on the command line, whatever its value
    (`CREATE_FLAGS_GIVEN_KEY`, recorded by the parser).
    """
    options: Mapping[str, str] = getattr(args, CREATE_FLAG_OPTIONS_KEY, None) or {}
    givenDestinations = getattr(args, CREATE_FLAGS_GIVEN_KEY, None) or frozenset()
    given = sorted(
        options.get(destination, destination)
        for destination in givenDestinations
        if not allowed(destination)
    )
    if given:
        raise makeError(
            ErrorType.validation,
            f"clusters create --provider {provider} does not take {', '.join(given)}"
            + (
                ": Cluster Manager provisions and deploys a lumesof cluster from its Cloud "
                "Connection, cluster name, region and shape."
                if provider == PROVIDER_LUMESOF
                else ": only --provider lumesof does."
            ),
            details={"provider": provider, "flags": given},
        )


def _confirmAdjustments(
    *, adjustment: ShapeAdjustment, suppress: bool, stdin: TextIO, stderr: TextIO
) -> None:
    """List the provider's shape adjustments, then confirm them (CLUSTER_SHAPES_DESIGN.md section 8.1).

    A shape the provider runs as written prints and asks nothing. Otherwise the
    listing is always printed; `suppress` skips only the confirmation. Without
    a terminal and without `suppress`, and on any answer but yes, exits `15`
    with nothing created or recorded.
    """
    if not adjustment.isAdjusted():
        return
    stderr.write(f"{formatAdjustments(adjustment)}\n")
    stderr.flush()
    if suppress:
        return
    shapeName = adjustment.requested.metadata.name
    details = {
        "shape": shapeName,
        "provider": adjustment.providerId,
        "adjustments": list(adjustment.adjustments),
        "flag": SUPPRESS_COMPATIBILITY_WARNINGS_FLAG,
    }
    if not isTty(stdin):
        raise makeError(
            ErrorType.precondition,
            f"--shape={shapeName} is adjusted for --provider={adjustment.providerId}, and there "
            f"is no terminal to confirm the adjustments on: pass "
            f"{SUPPRESS_COMPATIBILITY_WARNINGS_FLAG} to create with them. Nothing was created.",
            details=details,
        )
    stderr.write("Create the cluster with these adjustments? [y/N]: ")
    stderr.flush()
    answer = stdin.readline().strip().lower()
    if answer not in ("y", "yes"):
        raise makeError(
            ErrorType.precondition,
            "Aborted: the shape adjustments were not confirmed. Nothing was created.",
            details=details,
        )


def _nameFromFlags(args: argparse.Namespace) -> str:
    """The cluster name the arguments give: the `NAME` argument, else `--context`; "" when neither."""
    return (
        str(getattr(args, "cluster_name", "") or "").strip()
        or str(getattr(args, "context", "") or "").strip()
    )


def _refuseClusterIdFlag(*, args: argparse.Namespace, command: str) -> None:
    """Exit `10` for lumectl's global `--cluster-id` on a cluster command.

    `create` generates the UUID and `redeploy` reads it from the record, so
    a UUID given here would be ignored; it is refused instead.
    """
    given = str(getattr(args, "cluster_id", "") or "").strip()
    if given:
        raise makeError(
            ErrorType.validation,
            f"clusters {command} does not take --cluster-id: create generates the "
            f"cluster's UUID, and redeploy and delete find it by their {CLUSTER_ARGUMENT} "
            f"argument, its name or UUID.",
            details={"flag": "--cluster-id", "value": given},
        )


def _refuseUuidName(name: str) -> None:
    """Exit `10` for a cluster name that parses as a UUID.

    Neither a `clusters` command's `CLUSTER` argument nor a jobs command's
    `--cluster` would ever reach it by that name.
    """
    try:
        canonicalClusterUuid(name)
    except ValueError:
        return
    raise makeError(
        ErrorType.validation,
        f"Cluster name {name!r} parses as a UUID, and a cluster's {CLUSTER_ARGUMENT} (or "
        "--cluster) matches UUID text against UUIDs only. Give `clusters create` another "
        "name as its argument.",
        details={"name": name},
    )


def _alreadyRecordedError(*, name: str, provider: str, recordedUuid: str):
    return makeError(
        ErrorType.precondition,
        f"A {provider} cluster named {name!r} is already recorded as cluster "
        f"{recordedUuid}; nothing was created. Run `{REDEPLOY_COMMAND} {name} "
        f"--provider {provider}` to deploy it again, or `{DELETE_COMMAND} "
        f"{name} --provider {provider}` to remove it, or give `clusters create` another name "
        "as its argument.",
        details={"name": name, "provider": provider, "recordedClusterUuid": recordedUuid},
    )


def _refuseRecordedName(*, stateDir: Path, name: str, provider: str) -> None:
    """Exit `15` when (`name`, `provider`) is already recorded."""
    with LocalStateStore.open(stateDir) as store:
        for row in store.findClusters(nameOrUuid=name, provider=provider):
            if row.clusterName == name:
                raise _alreadyRecordedError(
                    name=name, provider=provider, recordedUuid=row.clusterUuid
                )


def _recordCreatedCluster(
    *,
    deployRequest: DeployRequest,
    provisionRequest: ProvisionRequest,
    name: str,
    stateDir: Path,
) -> DeployRequest:
    """Insert the created cluster's row, before its deploy starts.

    Under the generated UUID, named by the `NAME` argument, else `--context`, else
    the kube context the provider resolved; with the provision inputs and the
    deploy inputs, and `deployed_at` null. The deploy's first step then finds
    the row and keeps it (`local_state_recorder`).

    The shape is stored with it, once and in the row's own transaction: its
    canonical document in `tab_cluster_shapes` (inserted if absent, never
    updated), and its hash and the requested name on the row, frozen from here on
    (CLUSTER_SHAPES_DESIGN.md sections 4.4 and 4.5). `deployRequest.shape` is
    the document as the provider adjusted it (section 8.1); the adjustment
    keeps `metadata.name`, so the name recorded is the requested one.
    """
    resolvedName = name or deployRequest.kube_context.strip()
    _refuseUuidName(resolvedName)
    shape = deployRequest.shape
    try:
        with LocalStateStore.open(stateDir) as store:
            store.upsertClusterForDeploy(
                clusterUuid=deployRequest.cluster_id,
                clusterName=resolvedName,
                provider=deployRequest.provider_id,
                kubeContext=deployRequest.kube_context or None,
                namespace=deployRequest.namespace or None,
                clusterApiUrl=f"http://127.0.0.1:{CLUSTER_API_LOCAL_PORT}",
                serviceIdentityAuthority=deployRequest.service_identity_authority or None,
                provisionInputs=provisionInputsFromRequest(provisionRequest),
                deployInputs=deployInputsFromRequest(deployRequest),
                now=int(time.time()),
                # One transaction with the row: a create never leaves a record
                # with no shape hash, which `redeploy` would refuse.
                shape=ShapeRow(
                    shapeHash=shapeHash(shape),
                    name=shape.metadata.name,
                    canonicalDocument=canonicalDocument(shape),
                    createdAt=int(time.time()),
                ),
            )
    except ClusterNameConflictError as exc:
        raise _alreadyRecordedError(
            name=exc.name, provider=exc.provider, recordedUuid=exc.existingClusterUuid
        ) from exc
    logger.info(
        f"Recorded {deployRequest.provider_id}:{resolvedName} as {deployRequest.cluster_id}"
    )
    return deployRequest


# -- redeploy ---------------------------------------------------------------


def runClustersRedeploy(
    args: argparse.Namespace,
    *,
    command_executor_factory: ClusterCommandExecutorFactory = ClusterCommandExecutor,
    stderr: TextIO | None = None,
    environ: Mapping[str, str] | None = None,
) -> CommandResponse:
    """Redeploy a recorded direct cluster from its record's deploy inputs and stored shape.

    The `CLUSTER` argument resolves over direct records only; an untracked cluster
    exits `11` (resolution), and so does a record with no shape hash, which
    counts as untracked (lumectl design, *Local state*). The deploy renders
    the shape document the record's hash names in this machine's shapes table,
    never the built-in file of the same name (CLUSTER_SHAPES_DESIGN.md
    section 4.4). The request is the record's deploy inputs plus
    this call's credentials and overrides (`buildRedeployRequest`); nothing is
    provisioned. A successful redeploy records the inputs it ran with, the
    overrides among them; a failed one leaves the record's inputs as they were.
    A kubeconfig redeploy prints the dedicated-cluster warning on stderr first.
    """
    stderr = sys.stderr if stderr is None else stderr
    environ = os.environ if environ is None else environ
    _refuseClusterIdFlag(args=args, command="redeploy")
    record = resolveDirectCluster(
        selector=str(getattr(args, "cluster", "") or ""),
        provider=getattr(args, "provider", None),
        command="clusters redeploy",
        selectorName=CLUSTER_ARGUMENT,
    )
    described = f"{record.provider}:{record.clusterName}"
    if not record.shapeHash:
        raise makeError(
            ErrorType.config,
            f"No cluster {described} ({record.clusterUuid}) is tracked with a shape on this "
            f"machine: its record holds no shape hash, so it cannot be redeployed. Nothing was "
            f"deployed. Run `{LIST_COMMAND}` to see the clusters {CLUSTER_ARGUMENT} can name.",
            details=_recordDetails(record),
        )
    writeKubeconfigWarning(provider=record.provider, stream=stderr, environ=environ)
    with _CommandErrors():
        try:
            request = _redeployRequestFromRecord(
                record=record, args=args, shape=_storedShape(record)
            )
        except RecordedDeployInputsError as exc:
            raise makeError(
                ErrorType.config,
                f"The record of {described} cannot be redeployed: {exc}. Nothing was deployed.",
                details=_recordDetails(record),
            ) from exc
        command_executor_factory().runCommand(command="redeploy", deploy_request=request)
    return CommandResponse(
        command="clusters redeploy",
        success=True,
        message=f"Cluster redeploy completed.\nRedeployed {described} ({record.clusterUuid}).",
        data={**_recordDetails(record), "cluster_uuid": record.clusterUuid},
    )


def _storedShape(record: ClusterRow) -> ClusterShape:
    """The shape document `record`'s hash names in the shapes table, loaded.

    Raises:
        RecordedDeployInputsError: the document is missing, or it no longer
            loads (it is loaded against the schema of its own `apiVersion`).
    """
    with LocalStateStore.open(configDir(os.environ)) as store:
        stored = store.getShape(record.shapeHash)
    if stored is None:
        raise RecordedDeployInputsError(f"its shape {record.shapeHash} is not in the shapes table")
    try:
        return loadShapeDocument(
            stored.canonicalDocument, source=f"the stored shape {stored.shapeHash} ({stored.name})"
        )
    except ShapeError as exc:
        raise RecordedDeployInputsError(str(exc)) from exc


def _redeployRequestFromRecord(
    *, record: ClusterRow, args: argparse.Namespace, shape: ClusterShape
) -> DeployRequest:
    if not record.deployInputs:
        raise RecordedDeployInputsError("it holds no deploy inputs")
    return buildRedeployRequest(
        recorded_inputs=record.deployInputs,
        cluster_id=record.clusterUuid,
        shape=shape,
        gcloud_access_token=gcloudAccessTokenForArgs(
            args,
            provider=record.provider,
            purpose=f"lumectl clusters redeploy of {record.provider}:{record.clusterName}",
        ),
        security_controller_bootstrap_token_file=str(
            getattr(args, "security_controller_bootstrap_token_file", "") or ""
        ),
        security_controller_cluster_secret_file=str(
            getattr(args, "security_controller_cluster_secret_file", "") or ""
        ),
        image_tag=str(getattr(args, "image_tag", "") or ""),
        build=bool(getattr(args, "build", False)),
        release=str(getattr(args, "release", "") or ""),
        image=list(getattr(args, "image", None) or []),
        no_pin=bool(getattr(args, "no_pin", False)),
        clean=bool(getattr(args, "clean", False)),
        log_level=str(getattr(args, "log_level", "") or ""),
    )


def _recordDetails(record: ClusterRow) -> dict[str, str]:
    return {
        "name": record.clusterName,
        "provider": record.provider,
        "clusterUuid": record.clusterUuid,
    }


# -- podhealth ---------------------------------------------------------------


#: `clusters podhealth`'s table columns, in order.
PODHEALTH_COLUMNS = ("APP", "POD", "PHASE", "READY", "RESTARTS")


def runClustersPodHealth(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> CommandResponse:
    """`GET /v1/podhealth` on the cluster the `CLUSTER` argument names, through its cluster API.

    Text output is a table, one row per pod (`PODHEALTH_COLUMNS`), services
    sorted by `app` and pods by name as the cluster answers them; `data` is
    the route's body (`cluster_id`, `services[]`). A `lumesof` cluster's
    reusable capability (`cluster.read`) is minted on the way
    (`jobs/cluster_capability.py`).
    """
    # Imported here: the cluster API client loads the SDK, which no other
    # `clusters` command needs.
    from lumecode.actgraph.lumectl.core.cluster_api_client import runClusterApiCommand

    async def async_podHealth(client) -> CommandResponse:
        report = await client.async_getPodHealth()
        return _podHealthResponse(report, target=_podHealthTarget(runtimeConfig))

    return runClusterApiCommand(
        runtimeConfig,
        async_podHealth,
        timeoutSeconds=getattr(args, "request_timeout", None),
    )


def _podHealthTarget(runtimeConfig: RuntimeConfig) -> str:
    profile = runtimeConfig.profile
    if profile.clusterLabel:
        return profile.clusterLabel
    if str(profile.clusterId or "").strip():
        return f"cluster {profile.clusterId}"
    return profile.clusterApiUrl


def _podHealthResponse(report: dict, *, target: str) -> CommandResponse:
    """`report` is `Client.async_getPodHealth()`'s: the route's body (boundary design §9)."""
    services = [
        {
            "app": str(service["app"]),
            "pods": [
                {
                    "name": str(pod["name"]),
                    "phase": str(pod["phase"]),
                    "ready": bool(pod["ready"]),
                    "restart_count": int(pod["restart_count"]),
                }
                for pod in service["pods"]
            ],
        }
        for service in report["services"]
    ]
    rows = [
        (service["app"] or "-", pod["name"], pod["phase"], "yes" if pod["ready"] else "no", str(pod["restart_count"]))
        for service in services
        for pod in service["pods"]
    ]
    podCount = len(rows)
    lines = [f"Pod health of {target}: {len(services)} services, {podCount} pods."]
    if rows:
        widths = [
            max(len(column), *(len(row[index]) for row in rows))
            for index, column in enumerate(PODHEALTH_COLUMNS)
        ]
        for row in (PODHEALTH_COLUMNS, *rows):
            lines.append("  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip())
    return CommandResponse(
        command="clusters podhealth",
        success=True,
        message="\n".join(lines),
        data={"cluster_id": str(report["cluster_id"]), "services": services},
    )


# -- shared -----------------------------------------------------------------


class _CommandErrors:
    """Map the cluster library's and the local state's errors to lumectl's exit codes.

    A class rather than `contextlib.contextmanager`: a `LumeCliError` raised
    inside (a frozen dataclass) must pass through untouched, and the generator
    form re-raises it by assigning its `__traceback__`, which a frozen
    instance refuses.
    """

    def __enter__(self) -> None:
        return None

    def __exit__(self, excType, exc, traceback) -> bool:
        if isinstance(exc, LocalStateBusyError):
            raise makeError(ErrorType.dependency, str(exc)) from exc
        if isinstance(exc, LocalStateError):
            raise makeError(ErrorType.config, str(exc)) from exc
        if isinstance(exc, ValueError):
            raise makeError(ErrorType.validation, str(exc)) from exc
        if isinstance(exc, RuntimeError):
            raise makeError(ErrorType.dependency, str(exc)) from exc
        return False


def _normalizeCommandMessage(*, command: str, result: str | None) -> str:
    if result is not None:
        normalized = result.rstrip("\n")
        if normalized:
            return normalized

    fallback_messages = {
        "print-launch-command": "Launch command prepared.",
        "reconcile-host-routing": "Host routing reconciled.",
    }
    return fallback_messages[command]
