from __future__ import annotations

import argparse

from lumecode.actgraph.cluster.cluster_command_library import (
    CLUSTER_PROVIDERS,
    PROVIDER_KUBECONFIG,
)
from lumecode.actgraph.cluster.cluster_shape import BUILTIN_SHAPE_NAMES, DEFAULT_SHAPE_NAME
from lumecode.actgraph.cluster.gke_provisioner import (
    DEFAULT_GKE_PROJECT_ID,
    DEFAULT_GKE_REGION,
    DEFAULT_GKE_ZONE,
)
from lumecode.actgraph.cluster.local_provisioner import (
    DEFAULT_MINIKUBE_DOCKER_NETWORK,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    DEFAULT_SERVICE_IDENTITY_AUTHORITY,
    SERVICE_IDENTITY_AUTHORITIES,
)
from lumecode.actgraph.cluster.models import DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS
from lumecode.actgraph.cluster.shape_adjustments import SUPPRESS_COMPATIBILITY_WARNINGS_FLAG
from lumecode.actgraph.lumectl.clusters.commands import (
    CREATE_FLAG_OPTIONS_KEY,
    CREATE_FLAGS_GIVEN_KEY,
    CREATE_NAME_ARGUMENT,
    CREATE_PROVIDERS,
    DEFAULT_LUMESOF_WAIT_TIMEOUT_SECONDS,
    runClustersCreate,
    runClustersPodHealth,
    runClustersPrintLaunchCommand,
    runClustersReconcileHostRouting,
    runClustersRedeploy,
)
from lumecode.actgraph.lumectl.clusters.direct_clusters import (
    addClustersDeleteParser,
    addClustersListParser,
)
from lumecode.actgraph.lumectl.clusters.local import addClusterLocalParsers
from lumecode.actgraph.lumectl.clusters.pull_connections import addPullConnectionParsers
from lumecode.actgraph.lumectl.core.cluster_resolution import (
    CLUSTER_ARGUMENT,
    CLUSTER_ARGUMENT_HELP,
    CLUSTER_SELECTOR_KEY,
    PROVIDER_FLAG,
    RESOLVABLE_PROVIDERS,
    addClusterTargetArguments,
)
from lumecode.actgraph.lumectl.jobs.capability_token import addCtsApiUrlArgument
from lumecode.actgraph.lumectl.jobs.shared import addRequestTimeoutArgument


class ClustersArgumentParser(argparse.ArgumentParser):
    """Every `clusters` subcommand's parser: a flag is matched by its full name only.

    argparse's default abbreviation matching would read a removed flag as the
    prefix of a remaining one -- `clusters create --cluster dev` as
    `--cluster-default-workload-identity dev` -- instead of refusing it, so
    the `clusters` parsers turn it off, as the root parser does
    (`core/cli_root.py`). A parser of this class is the default class of the
    subparsers it adds, so `clusters local ...` gets it too.
    """

    def __init__(self, *args, **kwargs) -> None:
        kwargs["allow_abbrev"] = False
        super().__init__(*args, **kwargs)


def addClustersParsers(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    clustersParser = subparsers.add_parser(
        "clusters", help="Cluster provisioning and deployment commands", allow_abbrev=False
    )
    clusterCommands = clustersParser.add_subparsers(
        dest="clusters_command", required=True, parser_class=ClustersArgumentParser
    )

    _addCreateParser(subparsers=clusterCommands)
    addClustersDeleteParser(
        clusterCommands, add_gcloud_access_token_flag=_addGcloudAccessTokenFlag
    )
    addClustersListParser(clusterCommands)
    _addProvisioningParser(subparsers=clusterCommands, command="print-launch-command")
    _addProvisioningParser(subparsers=clusterCommands, command="reconcile-host-routing")
    _addRedeployParser(subparsers=clusterCommands)
    _addPodHealthParser(subparsers=clusterCommands)
    addPullConnectionParsers(clusterCommands)
    addClusterLocalParsers(subparsers=clusterCommands)


def _addPodHealthParser(*, subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`clusters podhealth`: the cluster's own services and pods.

    The cluster is the optional `CLUSTER` positional, its name or UUID resolved
    as a jobs command resolves `--cluster` and narrowed by `--provider`, or
    `--cluster-api-url`, `--cluster-id` and `--service-identity-authority`
    without it. The positional is optional for that reason; the jobs
    commands' own `--cluster` (`addClusterSelectionArguments`) is not taken.
    """
    parser = subparsers.add_parser(
        "podhealth",
        help=(
            "Show the cluster's own services: the pods of its control namespace, grouped by "
            "their app label, with phase, readiness and restart count."
        ),
    )
    parser.add_argument(
        "cluster",
        nargs="?",
        default=None,
        metavar=CLUSTER_ARGUMENT,
        help=(
            f"{CLUSTER_ARGUMENT_HELP} A direct record supplies the cluster API URL, cluster "
            "UUID, identity authority and fixed capability token; a lumesof cluster its "
            "cluster API URL and UUID, its capability minted for the signed-in user. "
            "--cluster-api-url still overrides the URL."
        ),
    )
    parser.add_argument(
        PROVIDER_FLAG,
        dest="provider",
        default=None,
        help=(
            f"Narrows {CLUSTER_ARGUMENT} to one provider's clusters: "
            f"{', '.join(RESOLVABLE_PROVIDERS)}."
        ),
    )
    addClusterTargetArguments(parser, selectorName=CLUSTER_ARGUMENT)
    addCtsApiUrlArgument(parser)
    addRequestTimeoutArgument(parser)
    # The authority is `--service-identity-authority`, else the cluster
    # record's, else `fake` (`core/profiles.py`).
    parser.set_defaults(
        runCommand=runClustersPodHealth,
        commandPath="clusters podhealth",
        **{CLUSTER_SELECTOR_KEY: CLUSTER_ARGUMENT},
    )


def _addCreateParser(*, subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`clusters create`: provision and deploy (local, gke), deploy onto the target (kubeconfig),
    or have Cluster Manager create the cluster (lumesof).

    Takes the cluster's name as the optional `NAME` positional, then the
    provisioning flags, the deploy flags and the `lumesof` flags. The name is
    optional because a direct provider falls back to `--context`, then to the
    kube context it resolves; `--provider lumesof` requires it
    (`commands._createLumesof`). No `create` flag takes a variable number of
    values (`--image`, `--external-host` and the like take one each, repeated),
    so a name after the flags is never read as a flag's value.
    The cluster's UUID is generated, never given: there is no `--cluster-id`.
    Each flag's option string (`CREATE_FLAG_OPTIONS_KEY`) and the flags given
    on the command line (`CREATE_FLAGS_GIVEN_KEY`) are kept on the parsed
    arguments, so a flag the provider does not take is refused rather than
    ignored, even when given at its default value.
    """
    parser = subparsers.add_parser(
        "create",
        help=(
            "Create a usable cluster: provision and deploy (local, gke), deploy "
            "onto an existing cluster (kubeconfig), and record it; or have Cluster "
            "Manager create one on a Cloud Connection (lumesof)."
        ),
    )
    parser.add_argument(
        "cluster_name",
        nargs="?",
        default="",
        metavar=CREATE_NAME_ARGUMENT,
        help=(
            "The cluster's name, by which `lumectl clusters list` shows it and the other "
            "clusters commands find it. Defaults to --context, else the kube context the "
            "provider resolves. Required with --provider lumesof."
        ),
    )
    _addProvisioningFlags(parser=parser, providers=CREATE_PROVIDERS)
    _addShapeFlag(parser=parser)
    _addSuppressCompatibilityWarningsFlag(parser=parser)
    _addInsecureRegistryFlag(parser=parser)
    _addSharedDeployFlags(parser=parser)
    _addDeployOnlyFlags(parser=parser)
    _addLumesofCreateFlags(parser=parser)
    # `--provider` itself is never refused.
    flagActions = [
        action
        for action in parser._actions
        if action.option_strings and action.dest not in ("help", "provider")
    ]
    for action in flagActions:
        _recordWhenGiven(action)
    parser.set_defaults(
        runCommand=runClustersCreate,
        commandPath="clusters create",
        **{
            CREATE_FLAG_OPTIONS_KEY: {action.dest: action.option_strings[0] for action in flagActions},
            CREATE_FLAGS_GIVEN_KEY: frozenset(),
        },
    )


#: One recording subclass per argparse action class, made once.
_RECORDING_ACTION_CLASSES: dict[type, type] = {}


def _recordWhenGiven(action: argparse.Action) -> None:
    """Make `action` add its destination to `CREATE_FLAGS_GIVEN_KEY` whenever argparse runs it.

    argparse runs an action only for a flag on the command line, so this is
    presence, not a value that differs from the default. The action keeps its
    class's behaviour (store, store_true, append, its `type`); only a
    subclass that records after it is swapped in, since argparse offers no
    other per-flag "was given" hook and the flags come from helpers other
    parsers share.
    """
    actionClass = type(action)
    recording = _RECORDING_ACTION_CLASSES.get(actionClass)
    if recording is None:

        def __call__(self, parser, namespace, values, option_string=None):
            actionClass.__call__(self, parser, namespace, values, option_string)
            given = getattr(namespace, CREATE_FLAGS_GIVEN_KEY, None) or frozenset()
            setattr(namespace, CREATE_FLAGS_GIVEN_KEY, frozenset(given) | {self.dest})

        recording = type(f"_Recording{actionClass.__name__}", (actionClass,), {"__call__": __call__})
        _RECORDING_ACTION_CLASSES[actionClass] = recording
    action.__class__ = recording


def _addLumesofCreateFlags(*, parser: argparse.ArgumentParser) -> None:
    """`--connection`, `--no-wait` and `--wait-timeout`: `create --provider lumesof` only."""
    parser.add_argument(
        "--connection",
        dest="connection",
        default="",
        metavar="<uuid>",
        help=(
            "The Kubernetes-capable Cloud Connection Cluster Manager creates the cluster "
            "on, by id (`lumectl connections list`). --provider lumesof only."
        ),
    )
    parser.add_argument(
        "--no-wait",
        dest="no_wait",
        action="store_true",
        help=(
            "Return as soon as Cluster Manager starts the create, without waiting for it. "
            "--provider lumesof only."
        ),
    )
    parser.add_argument(
        "--wait-timeout",
        dest="wait_timeout",
        type=float,
        default=float(DEFAULT_LUMESOF_WAIT_TIMEOUT_SECONDS),
        metavar="<seconds>",
        help=(
            "How long to wait for Cluster Manager's create operation; default "
            f"{DEFAULT_LUMESOF_WAIT_TIMEOUT_SECONDS}. Cluster Manager goes on with it "
            "after. --provider lumesof only."
        ),
    )


def _addRedeployParser(*, subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`clusters redeploy`: refresh a recorded direct cluster from its record.

    Takes the cluster, the credentials (never stored) and the deploy-time
    overrides that are not shape values; everything else comes from the
    record's deploy inputs.
    """
    parser = subparsers.add_parser(
        "redeploy",
        help="Redeploy ActGraph onto a direct cluster recorded on this machine, from its record.",
    )
    parser.add_argument("cluster", metavar=CLUSTER_ARGUMENT, help=CLUSTER_ARGUMENT_HELP)
    parser.add_argument(
        "--provider",
        dest="provider",
        default=None,
        help=f"Narrows {CLUSTER_ARGUMENT} to one provider's clusters: local, gke or kubeconfig.",
    )
    _addGcloudAccessTokenFlag(parser=parser)
    _addSecurityControllerTokenFileFlags(parser=parser)
    parser.add_argument(
        "--image-tag",
        default="",
        help="Image tag for runtime services; replaces the recorded image source.",
    )
    parser.add_argument(
        "--build",
        action="store_true",
        help="Build and publish runtime images for this redeploy. Never recorded.",
    )
    parser.add_argument(
        "--release",
        default="",
        metavar="TAG",
        help="Release tag applied to every image; replaces the recorded image source.",
    )
    parser.add_argument(
        "--image",
        action="append",
        default=[],
        metavar="KEY=REF",
        help=(
            "Use REF for one image. Repeatable; replaces the recorded --image overrides. "
            "REF is [registry/]repo followed by a tag (:tag), a sha256 digest "
            "(@sha256:<64 hex>), or a tag followed by a digest. For a rendered image it overrides that image's $$LUMESOF_* "
            "provider variable, and is refused when no role of the shape names it."
        ),
    )
    parser.add_argument(
        "--no-pin",
        dest="no_pin",
        action="store_true",
        help="Render tags instead of resolving them to digests (release mode).",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Delete the namespaces first, for this redeploy only. Never recorded.",
    )
    parser.add_argument(
        "--log-level",
        dest="log_level",
        default="",
        choices=("", "DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"),
        help="Root log level for runtime services; replaces the recorded one.",
    )
    parser.set_defaults(runCommand=runClustersRedeploy, commandPath="clusters redeploy")


def _addSecurityControllerTokenFileFlags(*, parser: argparse.ArgumentParser) -> None:
    # File paths, never inline values: an inline secret would land in the
    # operator's shell history and in this process's own argument list.
    parser.add_argument(
        "--security-controller-bootstrap-token-file",
        default="",
        help="Path to a file holding the Security Controller bootstrap token.",
    )
    parser.add_argument(
        "--security-controller-cluster-secret-file",
        default="",
        help=(
            "Path to a file holding the base64 per-cluster secret that wraps the "
            "Security Controller's operational key."
        ),
    )


def _addDeployOnlyFlags(*, parser: argparse.ArgumentParser) -> None:
    """The deploy flags `create` takes beyond the provisioning and shared deploy flags."""
    parser.add_argument(
        "--external-host",
        dest="external_hosts",
        action="append",
        default=[],
        help="Additional externally reachable host or IP to encode into deployment identity.",
    )
    parser.add_argument(
        "--internal-host",
        dest="internal_hosts",
        action="append",
        default=[],
        help="Additional internally reachable host or IP to encode into deployment identity.",
    )
    _addSecurityControllerTokenFileFlags(parser=parser)
    parser.add_argument(
        "--service-identity-authority",
        default=DEFAULT_SERVICE_IDENTITY_AUTHORITY,
        choices=SERVICE_IDENTITY_AUTHORITIES,
        help=(
            "Which identity authority this cluster uses, fixed at cluster "
            "creation. 'fake' -- the default -- deploys a fake identity "
            "authority into the control namespace and points the Security "
            "Controller at it; 'lumesof' uses the managed Service Identity "
            "Manager and requires --sim-api-base-url, --cts-base-url and "
            "the token environment LUMESOF_SIM_ISSUER, LUMESOF_CTS_ISSUER, "
            "LUMESOF_ORDINARY_AUDIENCE, LUMESOF_IDENTITY_AUDIENCE and "
            "LUMESOF_SERVICES_AUDIENCE, which the Security Controller is "
            "rendered with; 'fake' renders the fake set."
        ),
    )
    parser.add_argument(
        "--sim-api-base-url",
        default="",
        help=(
            "Base URL of the Service Identity Manager API frontend. Required "
            "with --service-identity-authority=lumesof; in 'fake' mode the "
            "deploy fills it in with the fake authority's in-cluster Service "
            "and refuses a different value."
        ),
    )
    parser.add_argument(
        "--organization-id",
        default="",
        help=(
            "UUID of the organization this cluster belongs to. Only used with "
            "--service-identity-authority=fake, where the fake authority "
            "registers the cluster under it; when omitted the deploy derives a "
            "stable one from the cluster id. Unused in 'lumesof' mode, where "
            "Service Identity Manager already holds the mapping."
        ),
    )
    parser.add_argument(
        "--cluster-default-workload-identity",
        default="",
        help=(
            "Workload identity an operator runs as when neither it nor its "
            "graph names one. Required with --sim-api-base-url and fixed for "
            "the life of the cluster."
        ),
    )
    # Public material, so unlike the two above this is a readable file rather
    # than a secret -- but still a path, because a PEM bundle does not belong on
    # a command line.
    parser.add_argument(
        "--sim-anchors-file",
        default="",
        help=(
            "Path to the PEM bundle of Service Identity Manager issuer public "
            "keys. Required with --sim-api-base-url."
        ),
    )
    parser.add_argument(
        "--cts-base-url",
        default="",
        help=(
            "Base URL of the Capability Token Service API frontend (cts.api). "
            "Required with --service-identity-authority=lumesof; refused in "
            "'fake' mode, which has no Capability Token Service."
        ),
    )
    parser.add_argument(
        "--oci-registry-lore-host",
        default="",
        help=(
            "LORe registry host (host[:port], no scheme or path), rendered "
            "as the Security Controller's --lore-registry-host; empty omits "
            "the flag. No image-pull-connections ConfigMap is rendered."
        ),
    )


def _addProvisioningParser(
    *,
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    command: str,
) -> None:
    helpText = {
        "print-launch-command": (
            "Print the `clusters create` command and the smoke command for the selected provider."
        ),
        "reconcile-host-routing": "Reconcile local host routing for the minikube bridge.",
    }[command]
    parser = subparsers.add_parser(command, help=helpText)
    _addProvisioningFlags(parser=parser)
    # The provider's cluster name, as a flag here: `print-launch-command`
    # prints it as the name argument of the `clusters create` it prints.
    parser.add_argument("--cluster-name", default="", help="Provider cluster display name.")
    if command == "print-launch-command":
        # The create command it prints names the shape.
        _addShapeFlag(parser=parser)
    handler = {
        "print-launch-command": runClustersPrintLaunchCommand,
        "reconcile-host-routing": runClustersReconcileHostRouting,
    }[command]
    parser.set_defaults(runCommand=handler, commandPath=f"clusters {command}")


def _addProvisioningFlags(
    *,
    parser: argparse.ArgumentParser,
    providers: tuple[str, ...] = CLUSTER_PROVIDERS,
) -> None:
    parser.add_argument(
        "--provider", required=True, choices=providers, help="Provisioning provider."
    )
    parser.add_argument("--context", default="", help="Kubectl context name.")
    parser.add_argument(
        "--namespace",
        default="",
        help=(
            "The cluster's control namespace (default: actgraph). Keep the default: "
            "the SDK's workload-connection credentials reach the Security Controller "
            "only in actgraph, and in any other namespace they fail with "
            "'Name or service not known'."
        ),
    )
    parser.add_argument(
        "--public-host",
        default="",
        help=(
            "The cluster node's address, recorded by the deploy. Required "
            f"with --provider={PROVIDER_KUBECONFIG}, which has no cloud metadata "
            "to read one from."
        ),
    )
    parser.add_argument(
        "--oci-registry-type",
        # No argparse default: the default is per provider, and the request
        # builder is where that is decided.
        default=None,
        choices=("none", "gcr"),
        help=(
            "OCI registry mode for rendered launch commands. Defaults to gcr, "
            f"and to none with --provider={PROVIDER_KUBECONFIG}."
        ),
    )
    parser.add_argument("--image-tag", default="", help="Image tag for runtime services.")
    _addGcloudAccessTokenFlag(parser=parser)
    _addExecutorFlags(parser=parser)

    parser.add_argument("--minikube-docker-network", default=DEFAULT_MINIKUBE_DOCKER_NETWORK)
    parser.add_argument("--project-id", default=DEFAULT_GKE_PROJECT_ID)
    parser.add_argument("--zone", default=DEFAULT_GKE_ZONE)
    parser.add_argument(
        "--region",
        default=DEFAULT_GKE_REGION,
        help=(
            "GCP region. With --provider lumesof, the region Cluster Manager creates "
            "the cluster in (its cluster_spec.region)."
        ),
    )
    parser.add_argument("--firewall-rule-name", default="")
    parser.add_argument("--network-name", default="")
    parser.add_argument("--subnetwork-name", default="")
    _addKubeconfigProviderFlags(parser=parser)
    _addTopologyFlags(parser=parser)


def _addShapeFlag(*, parser: argparse.ArgumentParser) -> None:
    """`--shape`, on `create` and the create command `print-launch-command` prints.

    No argparse `choices`: an unknown name is the shape loader's validation
    error (exit `10`), as the design names it. `redeploy` takes no `--shape`:
    the shape is frozen at creation (CLUSTER_SHAPES_DESIGN.md section 4.4).
    """
    parser.add_argument(
        "--shape",
        dest="shape",
        default=DEFAULT_SHAPE_NAME,
        help=(
            f"The cluster shape: {', '.join(BUILTIN_SHAPE_NAMES)}. Default "
            f"{DEFAULT_SHAPE_NAME}. It sizes the control pool, every control-plane "
            "component, the OpNet quorum, the Flow DB profile and the operators' "
            "resources, and is fixed for the life of the cluster. local and "
            f"{PROVIDER_KUBECONFIG} adjust a shape they cannot run as written, list the "
            "adjustments and ask before creating anything."
        ),
    )


def _addSuppressCompatibilityWarningsFlag(*, parser: argparse.ArgumentParser) -> None:
    """`--suppress-compatibility-warnings`, on `create` only (CLUSTER_SHAPES_DESIGN.md section 8.1).

    Skips only the confirmation: the adjustments are always listed.
    """
    parser.add_argument(
        SUPPRESS_COMPATIBILITY_WARNINGS_FLAG,
        dest="suppress_compatibility_warnings",
        action="store_true",
        help=(
            "Create without asking to confirm the provider's shape adjustments; they "
            "are still listed. Required without a terminal when --shape is adjusted."
        ),
    )


def _addKubeconfigProviderFlags(*, parser: argparse.ArgumentParser) -> None:
    """The kubeconfig provider's own flags.

    They describe a cluster ActGraph did not create, so every other provider
    refuses them: the request builder names the offending flag rather than
    dropping the value.
    """
    parser.add_argument(
        "--storage-class",
        dest="storage_class",
        default="",
        help=(
            "StorageClass stateful claims bind to. Defaults to the cluster's "
            f"single default class. --provider={PROVIDER_KUBECONFIG} only."
        ),
    )
    parser.add_argument(
        "--pod-cidr",
        dest="pod_cidr",
        default="",
        help=(
            "Pod address range, used to corroborate the range read from the "
            f"cluster. --provider={PROVIDER_KUBECONFIG} only."
        ),
    )
    parser.add_argument(
        "--service-cidr",
        dest="service_cidr",
        default="",
        help=(
            "Service address range, used to corroborate the range read from "
            f"the cluster. --provider={PROVIDER_KUBECONFIG} only."
        ),
    )
    parser.add_argument(
        "--ephemeral-substrate",
        dest="ephemeral_substrate",
        action="store_true",
        help=(
            "Back the OpNet substrate's raft volume with an emptyDir instead of "
            "a claim, for a cluster whose StorageClass cannot run the fsGroup "
            f"pass. The substrate loses its data on restart. "
            f"--provider={PROVIDER_KUBECONFIG} only."
        ),
    )
    parser.add_argument(
        "--allow-no-egress",
        dest="allow_no_egress",
        action="store_true",
        help=(
            "Skip the preflight's egress probe and proceed without the check. "
            f"--provider={PROVIDER_KUBECONFIG} only."
        ),
    )


def _addInsecureRegistryFlag(*, parser: argparse.ArgumentParser) -> None:
    """`--insecure-registry` on the command that can create a minikube profile.

    `redeploy` never creates the profile, so it does not take the flag.
    """
    parser.add_argument(
        "--insecure-registry",
        dest="insecure_registries",
        action="append",
        default=[],
        metavar="HOST:PORT_OR_CIDR",
        help=(
            "A plain-HTTP registry the nodes may pull from, such as "
            "172.17.0.1:5000. Repeatable. Passed to minikube start when "
            "the profile is created; an existing profile keeps its setting. "
            "--provider=local only."
        ),
    )


def _addTopologyFlags(*, parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--topology-region",
        default="",
        help="Optional region override used when resolving provider zones (defaults to provider region/location).",
    )


def _addSharedDeployFlags(*, parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--build", action="store_true", help="Build and publish runtime images.")
    # Image source flags (RELEASE_DESIGN.md §4). On `create`; `redeploy` has its own.
    parser.add_argument(
        "--release",
        default="",
        metavar="TAG",
        help=(
            "Tag applied to every image in the cluster. Default stable. Refused "
            "with --build, --image-tag, or --provider=gke."
        ),
    )
    parser.add_argument(
        "--image",
        action="append",
        default=[],
        metavar="KEY=REF",
        help=(
            "Use REF for one image. Repeatable. KEY is a key from the image table. "
            "REF is [registry/]repo followed by a tag (:tag), a sha256 digest "
            "(@sha256:<64 hex>), or a tag followed by a digest. For a rendered image it overrides that image's $$LUMESOF_* "
            "provider variable, and is refused when no role of the shape names it."
        ),
    )
    parser.add_argument(
        "--no-pin",
        dest="no_pin",
        action="store_true",
        help="Render tags instead of resolving them to digests.",
    )
    parser.add_argument("--clean", action="store_true", help="Delete namespace first.")
    parser.add_argument("--max_parallelism", default="4", help="Maximum deployment plan parallelism.")
    parser.add_argument("--max-parallelism", dest="max_parallelism", help=argparse.SUPPRESS)
    parser.add_argument(
        "--log-level",
        dest="log_level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"),
        help="Root log level for runtime services (published as LUMESOF_LOG_LEVEL).",
    )
    parser.add_argument(
        "--substrate-disk-type",
        dest="substrate_disk_type",
        default="balanced",
        choices=("balanced", "ssd"),
        help="OpNet substrate raft disk tier (provider-neutral).",
    )
    parser.add_argument(
        "--substrate-disk-size",
        dest="substrate_disk_size",
        default="20Gi",
        help="OpNet substrate raft disk size per replica.",
    )
    parser.add_argument(
        "--substrate-fsync",
        dest="substrate_fsync",
        action="store_true",
        help="fsync the raft log on every append (durable tier; slower per hop).",
    )
    parser.add_argument(
        "--substrate-max-delivery-attempts",
        dest="substrate_max_delivery_attempts",
        type=int,
        default=DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
        help=(
            "Maximum deliveries of one OpNet message before the queue drops it "
            f"(default {DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS}; 0 means no cap)."
        ),
    )
    parser.add_argument(
        "--require-tls",
        dest="require_tls",
        action="store_true",
        help="Require service TLS regardless of provider default.",
    )
    parser.add_argument(
        "--no-require-tls",
        dest="require_tls",
        action="store_false",
        help="Disable service TLS regardless of provider default.",
    )
    parser.set_defaults(require_tls=None)


def _addGcloudAccessTokenFlag(*, parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--gcloud-access-token",
        default="",
        help=(
            "Google access token for a gke cluster. Default: `gcloud auth print-access-token` "
            "when gcloud is installed, else Application Default Credentials."
        ),
    )


def _addExecutorFlags(*, parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--executor-sidecar-image",
        default="",
        help=(
            "Digest-pinned braft OpNet sidecar image for operator Pods. Same as "
            "--image braft_opnet_sidecar=REF."
        ),
    )
    parser.add_argument(
        "--executor-runtime-class",
        default="",
        help=(
            "Runtime class for operator Pods. Defaults per provider: gvisor on gke, "
            "none on local."
        ),
    )
    parser.add_argument(
        "--executor-sidecar-cpu-request",
        default="",
        help="Optional sidecar CPU request override. Unset uses the executor default.",
    )
    parser.add_argument(
        "--executor-sidecar-memory-request",
        default="",
        help="Optional sidecar memory request override. Unset uses the executor default.",
    )
    parser.add_argument(
        "--executor-sidecar-cpu-limit",
        default="",
        help="Optional sidecar CPU limit override. Unset uses the executor default.",
    )
    parser.add_argument(
        "--executor-sidecar-memory-limit",
        default="",
        help="Optional sidecar memory limit override. Unset uses the executor default.",
    )
    parser.add_argument(
        "--executor-sidecar-vlog-level",
        default="",
        help=(
            "Optional sidecar ABSL verbosity level. Unset or 0 leaves the -v flag "
            "off entirely; a positive value turns on the sidecar's VLOG tracing, "
            "which no log-severity setting can reach."
        ),
    )
