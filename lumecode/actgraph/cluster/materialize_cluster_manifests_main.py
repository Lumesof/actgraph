from __future__ import annotations

from collections.abc import Mapping
import argparse
import ipaddress
import logging
import os
from pathlib import Path
import uuid

from lumecode.iam.common.token_env import readTokenEnv

from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    DEFAULT_CLUSTER_ID,
    DEFAULT_CLUSTER_NAME,
    DEFAULT_EXECUTOR_TYPE,
    DEFAULT_IMAGE_TAG,
    DEFAULT_NAMESPACE,
    DEFAULT_PUBLIC_HOST,
    DEFAULT_SERVICE_IDENTITY_AUTHORITY,
    SERVICE_IDENTITY_AUTHORITIES,
    SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    materializeClusterManifests,
    validateImageOverrides,
)
from lumecode.actgraph.cluster.cluster_shape import (
    BUILTIN_SHAPE_NAMES,
    DEFAULT_SHAPE_NAME,
    loadBuiltinShape,
)
from lumecode.actgraph.cluster.oci_registry import resolveClusterOciRegistryBase
from lumecode.actgraph.cluster.models import (
    DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
    KubeApiEndpoint,
    MaterializeClusterManifestsRequest,
    SecurityControllerTrust,
)


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Materialize Lumeflow cluster manifests.")
    parser.add_argument(
        "--profile",
        choices=("local", "gke", "kubeconfig"),
        required=True,
        help="Provider profile to materialize.",
    )
    parser.add_argument(
        "--stateful-storage-class",
        default="",
        help=(
            "StorageClass backing stateful claims. Read only by the kubeconfig "
            "profile, whose usable class the preflight resolves from the "
            "cluster; empty leaves claims on the cluster default."
        ),
    )
    parser.add_argument(
        "--ephemeral-substrate",
        dest="ephemeral_substrate",
        action="store_true",
        help=(
            "Render the OpNet substrate's raft volume as an emptyDir instead of "
            "a claim. Read only by the kubeconfig profile, for a cluster whose "
            "only usable StorageClass cannot run the kubelet's fsGroup pass."
        ),
    )
    parser.add_argument("--output-dir", required=True, help="Output directory for generated manifests.")
    parser.add_argument("--cluster-id", default=DEFAULT_CLUSTER_ID, help="Cluster UUID.")
    parser.add_argument("--cluster-name", default=DEFAULT_CLUSTER_NAME, help="Cluster display name.")
    parser.add_argument("--namespace", default=DEFAULT_NAMESPACE, help="Kubernetes namespace.")
    parser.add_argument("--image-tag", default=DEFAULT_IMAGE_TAG, help="Image tag for runtime services.")
    parser.add_argument("--public-host", default=DEFAULT_PUBLIC_HOST, help="Public host used for exported targets.")
    parser.add_argument(
        "--external-host",
        dest="external_hosts",
        action="append",
        default=[],
        help="Additional externally reachable host or IP to include in cluster endpoint identity.",
    )
    parser.add_argument(
        "--internal-host",
        dest="internal_hosts",
        action="append",
        default=[],
        help="Additional internally reachable host or IP to include in cluster endpoint identity.",
    )
    parser.add_argument(
        "--oci-registry-type",
        default="none",
        choices=("none", "gcr"),
        help="OCI registry mode exported in config-query bundle.",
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
    parser.add_argument(
        "--executor-sidecar-image",
        default="",
        help=(
            "Digest-pinned braft OpNet sidecar image for operator Pods. Defaults to "
            "the discovered sidecar image at --image-tag."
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
    parser.add_argument(
        "--executor-operator-pod-range-name",
        default="",
        help="Dedicated operator Pod secondary range this cluster was provisioned with.",
    )
    parser.add_argument(
        "--emit-merged-bundle",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Whether to emit manifests/all-resources.yaml.",
    )
    parser.add_argument(
        "--shape",
        default=DEFAULT_SHAPE_NAME,
        choices=BUILTIN_SHAPE_NAMES,
        help=(
            "The built-in cluster shape to render: per-component resources, the "
            "OpNet quorum, the Flow DB profile and the default operator resources "
            f"(CLUSTER_SHAPES_DESIGN.md section 5). Default {DEFAULT_SHAPE_NAME}."
        ),
    )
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
        "--service-identity-authority",
        default=DEFAULT_SERVICE_IDENTITY_AUTHORITY,
        choices=SERVICE_IDENTITY_AUTHORITIES,
        help=(
            "Which identity authority this cluster uses. 'fake' renders a fake "
            "identity authority in the control namespace and points the "
            "Security Controller at it; 'lumesof' uses the managed backends and "
            "requires --sim-api-base-url, --cts-base-url and the token "
            "environment LUMESOF_SIM_ISSUER, LUMESOF_CTS_ISSUER, "
            "LUMESOF_ORDINARY_AUDIENCE, LUMESOF_IDENTITY_AUDIENCE and "
            "LUMESOF_SERVICES_AUDIENCE, rendered as the Security Controller's "
            "environment; 'fake' renders the fake set."
        ),
    )
    parser.add_argument(
        "--organization-id",
        default="",
        help=(
            "UUID of the organization that owns this cluster, rendered onto the "
            "fake identity authority's argv. A deploy through the orchestrator "
            "requires it in 'fake' mode; a dry render falls back to a "
            "placeholder UUID."
        ),
    )
    parser.add_argument(
        "--sim-api-base-url",
        default="",
        help=(
            "Base URL of the Service Identity Manager API frontend. Required "
            "with --service-identity-authority=lumesof; in 'fake' mode the "
            "renderer fills it in with the fake authority's in-cluster Service "
            "and rejects a different value."
        ),
    )
    parser.add_argument(
        "--cluster-default-workload-identity",
        default="",
        help=(
            "Workload identity an operator runs as when neither it nor its "
            "graph names one. A deploy through the orchestrator requires it "
            "whenever --sim-api-base-url is set; this binary renders whatever "
            "it is given, so a dry render can leave it unset."
        ),
    )
    parser.add_argument(
        "--sim-anchors-file",
        default="",
        help=(
            "Path to the PEM bundle of Service Identity Manager issuer public "
            "keys, rendered into the security-controller-trust ConfigMap."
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
        "--deploy-revision",
        default=None,
        help=(
            "Value stamped on every mutable-tag pod template as "
            "lumesof.dev/deploy-revision, so that applying the render rolls "
            "those workloads. Defaults to a fresh random value per run, as a "
            "deploy through the orchestrator does; pass "
            "--deploy-revision=render-only for byte-identical output across "
            "runs (an apply of that output then rolls nothing whose template "
            "is otherwise unchanged)."
        ),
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
        "--kube-api-endpoint",
        dest="kube_api_endpoints",
        action="append",
        default=[],
        metavar="IP:PORT",
        help=(
            "An address and port of the target cluster's `default/kubernetes` "
            "Endpoints (`kubectl get endpoints kubernetes -n default`); repeat "
            "per address. The gateway's egress admits exactly these, for "
            "`GET /v1/podhealth`. None renders no API-server egress."
        ),
    )
    return parser


def _parseKubeApiEndpoint(value: str) -> KubeApiEndpoint:
    """`IPv4:PORT`, or `[IPv6]:PORT`, the port 1-65535. An unbracketed IPv6
    address is refused: `2001:db8::1:2` reads as either an address or an
    address and a port."""
    text = str(value).strip()
    refusal = ValueError(
        f"--kube-api-endpoint must be IPv4:PORT or [IPv6]:PORT with a port 1-65535, got {value!r}"
    )
    if text.startswith("["):
        host, closed, rest = text[1:].partition("]")
        if not closed or not rest.startswith(":"):
            raise refusal
        port = rest[1:]
        version = 6
    else:
        host, separator, port = text.rpartition(":")
        if not separator or ":" in host:
            raise refusal
        version = 4
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        raise refusal from None
    if address.version != version or not port.isascii() or not port.isdigit():
        raise refusal
    if not 1 <= int(port) <= 65535:
        raise refusal
    return KubeApiEndpoint(ip=str(address), port=int(port))


def requestFromArgs(
    *, args: argparse.Namespace, environ: Mapping[str, str] | None = None
) -> MaterializeClusterManifestsRequest:
    """The request the flags name. With `--service-identity-authority=lumesof`
    the Security Controller's token environment is read from `environ`
    (`os.environ` unless given) through `readTokenEnv`, each of its five
    variables required (unified design §4.5); `fake` renders the fake set.
    Raises `ValueError` -- `TokenEnvError` among them -- naming what is wrong."""
    environ = os.environ if environ is None else environ
    if not 0 <= int(args.substrate_max_delivery_attempts) <= 2147483647:
        raise ValueError("--substrate-max-delivery-attempts must be between 0 and 2147483647.")
    return MaterializeClusterManifestsRequest(
        profile=str(args.profile),
        output_dir=str(args.output_dir),
        stateful_storage_class=str(args.stateful_storage_class),
        ephemeral_substrate=bool(args.ephemeral_substrate),
        cluster_id=str(args.cluster_id),
        cluster_name=str(args.cluster_name),
        namespace=str(args.namespace),
        image_tag=str(args.image_tag),
        public_host=str(args.public_host),
        external_hosts=tuple(str(host) for host in args.external_hosts),
        internal_hosts=tuple(str(host) for host in args.internal_hosts),
        oci_registry_type=str(args.oci_registry_type),
        oci_registry_lore_host=str(args.oci_registry_lore_host),
        registry_base=resolveClusterOciRegistryBase(build=False),
        executor_type=DEFAULT_EXECUTOR_TYPE,
        emit_merged_bundle=bool(args.emit_merged_bundle),
        log_level=str(args.log_level),
        substrate_disk_type=str(args.substrate_disk_type),
        substrate_disk_size=str(args.substrate_disk_size),
        substrate_fsync=bool(args.substrate_fsync),
        substrate_max_delivery_attempts=int(args.substrate_max_delivery_attempts),
        executor_sidecar_image=str(args.executor_sidecar_image),
        executor_runtime_class=str(args.executor_runtime_class),
        executor_sidecar_cpu_request=str(args.executor_sidecar_cpu_request),
        executor_sidecar_memory_request=str(args.executor_sidecar_memory_request),
        executor_sidecar_cpu_limit=str(args.executor_sidecar_cpu_limit),
        executor_sidecar_memory_limit=str(args.executor_sidecar_memory_limit),
        executor_sidecar_vlog_level=str(args.executor_sidecar_vlog_level),
        executor_operator_pod_range_name=str(args.executor_operator_pod_range_name),
        sim_api_base_url=str(args.sim_api_base_url),
        token_env=(
            readTokenEnv(
                environ,
                simIssuer=True,
                ctsIssuer=True,
                ordinary=True,
                identity=True,
                services=True,
            )
            if str(args.service_identity_authority).strip()
            == SERVICE_IDENTITY_AUTHORITY_LUMESOF
            else None
        ),
        service_identity_authority=str(args.service_identity_authority),
        organization_id=str(args.organization_id),
        cluster_default_workload_identity=str(args.cluster_default_workload_identity),
        cts_base_url=str(args.cts_base_url),
        cluster_api_kube_api_endpoints=tuple(
            _parseKubeApiEndpoint(value) for value in args.kube_api_endpoints
        ),
        shape=loadBuiltinShape(str(args.shape)),
        # Verbatim: the Security Controller parses the anchors byte for byte.
        security_controller_trust=SecurityControllerTrust(
            sim_anchors_pem=_readTrustFile(path=str(args.sim_anchors_file)),
        ),
        # Fresh per run unless given: this binary's output is applied as-is by
        # `apply_deployment_plan_main`, and a fixed value would make that apply
        # leave every mutable-tag pod running its old image.
        deploy_revision=(
            str(args.deploy_revision)
            if args.deploy_revision is not None
            else str(uuid.uuid4())
        ),
    )


def _readTrustFile(*, path: str) -> str:
    if not path.strip():
        return ""
    return Path(path).read_text(encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    # Materialization logs the decisions that are invisible in the output tree
    # -- a component that was deliberately not rendered, above all. Without a
    # handler those records are dropped and a missing Deployment looks like a
    # bug rather than a choice.
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    parser = buildParser()
    args = parser.parse_args(argv)
    request = requestFromArgs(args=args)
    # The image overrides first, as a deploy checks them: one no role of the
    # shape takes, or a malformed value, is refused before anything is written.
    # Not inside `buildCluster`, which Cluster Manager's renders go through.
    validateImageOverrides(
        shape=request.shape,
        image_overrides=tuple(request.image_overrides),
        executor_sidecar_image=str(request.executor_sidecar_image),
    )
    materializeClusterManifests(request=request)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
