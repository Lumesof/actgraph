#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"

PROJECT_ID="${PROJECT_ID:?set PROJECT_ID to the GCP project for the cluster}"
ZONE="${ZONE:-us-central1-f}"
REGION="${REGION:-${ZONE%-*}}"
CLUSTER_NAME="${CLUSTER_NAME:-lumesof-dev-cluster}"
NAMESPACE="${NAMESPACE:-actgraph}"
NETWORK_NAME="${NETWORK_NAME:-}"
SUBNETWORK_NAME="${SUBNETWORK_NAME:-}"
TOPOLOGY_REGION="${TOPOLOGY_REGION:-${REGION}}"
# The cluster shape (test, small or standard); empty forwards nothing, and
# lumectl creates the default, test.
SHAPE="${SHAPE:-}"
# Kubernetes operator executor rendering options. Empty means "not forwarded",
# so an unset variable leaves the command exactly as it was before this wrapper
# learned about them.
EXECUTOR_SIDECAR_IMAGE="${EXECUTOR_SIDECAR_IMAGE:-}"
EXECUTOR_RUNTIME_CLASS="${EXECUTOR_RUNTIME_CLASS:-}"
EXECUTOR_SIDECAR_CPU_REQUEST="${EXECUTOR_SIDECAR_CPU_REQUEST:-}"
EXECUTOR_SIDECAR_MEMORY_REQUEST="${EXECUTOR_SIDECAR_MEMORY_REQUEST:-}"
EXECUTOR_SIDECAR_CPU_LIMIT="${EXECUTOR_SIDECAR_CPU_LIMIT:-}"
EXECUTOR_SIDECAR_MEMORY_LIMIT="${EXECUTOR_SIDECAR_MEMORY_LIMIT:-}"
EXECUTOR_SIDECAR_VLOG_LEVEL="${EXECUTOR_SIDECAR_VLOG_LEVEL:-}"

function _appendKubernetesExecutorArgs() {
  local -n target_args="$1"
  local pair
  for pair in \
    "--executor-sidecar-image=${EXECUTOR_SIDECAR_IMAGE}" \
    "--executor-runtime-class=${EXECUTOR_RUNTIME_CLASS}" \
    "--executor-sidecar-cpu-request=${EXECUTOR_SIDECAR_CPU_REQUEST}" \
    "--executor-sidecar-memory-request=${EXECUTOR_SIDECAR_MEMORY_REQUEST}" \
    "--executor-sidecar-cpu-limit=${EXECUTOR_SIDECAR_CPU_LIMIT}" \
    "--executor-sidecar-memory-limit=${EXECUTOR_SIDECAR_MEMORY_LIMIT}" \
    "--executor-sidecar-vlog-level=${EXECUTOR_SIDECAR_VLOG_LEVEL}"; do
    if [[ "${pair}" != *= ]]; then
      target_args+=("${pair}")
    fi
  done
}

function _defaultSubnetworkName() {
  local raw_user="${USER:-$(whoami)}"
  local sanitized_user
  sanitized_user="$(tr '[:upper:]' '[:lower:]' <<<"${raw_user}" | sed -E 's/[^a-z0-9-]+/-/g; s/-+/-/g; s/^-+//; s/-+$//')"
  if [[ -z "${sanitized_user}" ]]; then
    echo "ERROR: failed to derive a default subnetwork name from USER=${raw_user}" >&2
    exit 1
  fi
  if [[ ! "${sanitized_user}" =~ ^[a-z] ]]; then
    sanitized_user="u-${sanitized_user}"
  fi
  sanitized_user="${sanitized_user:0:51}"
  sanitized_user="$(sed -E 's/-+$//' <<<"${sanitized_user}")"
  if [[ -z "${sanitized_user}" ]]; then
    echo "ERROR: failed to derive a default subnetwork name from USER=${raw_user}" >&2
    exit 1
  fi
  echo "${sanitized_user}-k8s-subnet"
}

if [[ -z "${SUBNETWORK_NAME}" ]]; then
  SUBNETWORK_NAME="$(_defaultSubnetworkName)"
fi

function _usage() {
  cat <<EOF
Usage:
  ./lumecode/actgraph/runtime/v1/demo/manage_gke_cluster.sh create
  ./lumecode/actgraph/runtime/v1/demo/manage_gke_cluster.sh redeploy
  ./lumecode/actgraph/runtime/v1/demo/manage_gke_cluster.sh delete
  ./lumecode/actgraph/runtime/v1/demo/manage_gke_cluster.sh print-launch-command

Defaults:
  PROJECT_ID=${PROJECT_ID}
  ZONE=${ZONE}
  REGION=${REGION}
  CLUSTER_NAME=${CLUSTER_NAME}
  NAMESPACE=${NAMESPACE}
  TOPOLOGY_REGION=${TOPOLOGY_REGION}
  SHAPE=${SHAPE:-<lumectl default, test>}
  NETWORK_NAME=${NETWORK_NAME:-<auto-detect>}
  SUBNETWORK_NAME=${SUBNETWORK_NAME}

Kubernetes operator executor options, forwarded only when set:
  EXECUTOR_SIDECAR_IMAGE, EXECUTOR_RUNTIME_CLASS,
  EXECUTOR_SIDECAR_{CPU,MEMORY}_{REQUEST,LIMIT}, EXECUTOR_SIDECAR_VLOG_LEVEL

create provisions the cluster and deploys ActGraph onto it, and records it as
CLUSTER_NAME; redeploy and delete find it by that name (delete needs
--yolo-confirm=gke:<name> without a terminal).

Override any of the defaults by exporting environment variables before running.
A GKE cluster is sized by its cluster shape (SHAPE), not by a machine type or
node count: the shape sets its control pool, zones, quorum and operator resources.
EOF
}

if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
  CLUSTER_COMMAND=("${LUMEFLOW_LUMECTL_BIN}" clusters)
else
  CLUSTER_COMMAND=(bazel run //lumecode/actgraph/lumectl:lumectl -- clusters)
fi

ACTION="${1:-}"
case "${ACTION}" in
  create|redeploy|delete|print-launch-command)
    ;;
  -h|--help|"")
    _usage
    exit 0
    ;;
  *)
    _usage
    exit 1
    ;;
esac

if ! command -v gcloud >/dev/null 2>&1; then
  echo "ERROR: gcloud is required to obtain a Google access token. Run 'gcloud auth login' after installing gcloud." >&2
  exit 1
fi
if ! GCLOUD_ACCESS_TOKEN="$(gcloud auth print-access-token 2>/dev/null)"; then
  echo "ERROR: unable to obtain a Google access token. Run 'gcloud auth login' and retry." >&2
  exit 1
fi
if [[ -z "${GCLOUD_ACCESS_TOKEN//[[:space:]]/}" ]]; then
  echo "ERROR: gcloud returned an empty access token. Run 'gcloud auth login' and retry." >&2
  exit 1
fi

# `redeploy` and `delete` find the recorded cluster by its name and take only
# the credential; `delete` also needs `--yolo-confirm=gke:<name>` when no terminal is
# attached, forwarded from the caller's arguments.
if [[ "${ACTION}" == "redeploy" || "${ACTION}" == "delete" ]]; then
  cd "${REPO_ROOT}"
  "${CLUSTER_COMMAND[@]}" \
    "${ACTION}" \
    "${CLUSTER_NAME}" \
    --provider=gke \
    "--gcloud-access-token=${GCLOUD_ACCESS_TOKEN}" \
    "${@:2}"
  exit $?
fi

# `create` takes the cluster's name as its argument; `print-launch-command`, which
# prints that create, as --cluster-name.
if [[ "${ACTION}" == "create" ]]; then
  CLI_ARGS=("${ACTION}" "${CLUSTER_NAME}")
else
  CLI_ARGS=("${ACTION}" "--cluster-name=${CLUSTER_NAME}")
fi
CLI_ARGS+=(
  --provider=gke
  "--project-id=${PROJECT_ID}"
  "--zone=${ZONE}"
  "--region=${REGION}"
  "--namespace=${NAMESPACE}"
  "--topology-region=${TOPOLOGY_REGION}"
  --oci-registry-type=gcr
  "--gcloud-access-token=${GCLOUD_ACCESS_TOKEN}"
)
if [[ -n "${NETWORK_NAME}" ]]; then
  CLI_ARGS+=("--network-name=${NETWORK_NAME}")
fi
CLI_ARGS+=("--subnetwork-name=${SUBNETWORK_NAME}")
if [[ -n "${SHAPE}" ]]; then
  CLI_ARGS+=("--shape=${SHAPE}")
fi
_appendKubernetesExecutorArgs CLI_ARGS

cd "${REPO_ROOT}"
"${CLUSTER_COMMAND[@]}" "${CLI_ARGS[@]}" "${@:2}"
